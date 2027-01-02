"""Copy finished executions, jobs (with their steps) and child-run requests from Postgres
to ClickHouse (``ANALYTICS_ENABLED``), so history outlives the Postgres purge.

One manager copies at a time, by a lease row in ``analytics_sync_state`` (not an advisory
lock: a killed pod's session lock outlives it). Each stream is read in ``(time, id)``
order past its watermark, every ``ANALYTICS_SYNC_INTERVAL_SECONDS`` and at once when an
execution ends (:func:`nudge`); a full batch is followed by the next one.

**Exactly once.** The batch's ids and the key it ends at are saved before the insert,
and the insert carries a token made from them. After a crash or a timeout the same ids
are sent again with the same token, and ClickHouse drops the second copy (the tables
keep the last 1000 tokens, ``schema.DEDUP_WINDOW``). Only then does the watermark move.

**Late commits.** Every time column is the database's clock, so no row is stamped
behind the watermark by a slow process clock. A transaction that commits after a later
one can still land just behind it: each read also looks
``ANALYTICS_SYNC_OVERLAP_SECONDS`` back and sends the rows ClickHouse does not have.

A failure is logged at most once a minute (``analytics_sync_failed``, its type only) and
retried after 5 s, doubling to 60 s. Postgres keeps the rows meanwhile: the purge waits
for them (:func:`unsynced_execution`), up to ``ANALYTICS_MAX_HOLD_HOURS``. An address seen
to reach more than one shard (``analytics/one_shard.py``) is such a failure too.
"""

import hashlib
import logging
import socket
import threading
import time
import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from sqlalchemy import Text, and_, case, cast, exists, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import QueryableAttribute, Session, defer, undefer
from sqlalchemy.sql.elements import ColumnElement, SQLColumnExpression

from reflowfy.analytics import facts, one_shard, schema
from reflowfy.analytics.client import HistoryClient, connect
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.analytics.times import at, maybe_iso, to_ms
from reflowfy.observability import metrics
from reflowfy.reflow_manager.database import SessionLocal
from reflowfy.reflow_manager.execution import add_terminal_listener, remove_terminal_listener
from reflowfy.reflow_manager.job_manager import retried_jobs
from reflowfy.reflow_manager.periodic import PeriodicTask, running
from reflowfy.reflow_manager.redaction import public_row, redact_row
from reflowfy.store.db_clock import database_now, utc_now
from reflowfy.store.json_sql import json_list_length
from reflowfy.store.models import AnalyticsSyncState, Execution, Job, PipelineStart
from reflowfy.store.states import ExecutionState, JobState

logger = logging.getLogger(__name__)

LEASE = "lease"
EXECUTIONS = "executions"
JOBS = "jobs"
STARTS = "pipeline_starts"
STREAMS: Tuple[str, ...] = (EXECUTIONS, JOBS, STARTS)

FAILURE_LOG_SECONDS = 60.0
BACKOFF_FIRST_SECONDS = 5.0
BACKOFF_MAX_SECONDS = 60.0

Key = Tuple[datetime, str]


@dataclass
class _Read:
    """One row of a stream as read from Postgres: its key and the history rows it makes
    (by ClickHouse table)."""

    key: Key
    tables: Dict[str, List[facts.Row]]


def after_key(
    ts_column: SQLColumnExpression[Any], id_column: QueryableAttribute[Any], key: Optional[Key]
) -> ColumnElement[bool]:
    """Rows past ``key`` in ``(time, id)`` order (every row when there is none)."""
    if key is None:
        return ts_column.is_not(None)
    return or_(ts_column > key[0], and_(ts_column == key[0], id_column > key[1]))


def _at_or_before(
    ts_column: SQLColumnExpression[Any], id_column: QueryableAttribute[Any], key: Key
) -> ColumnElement[bool]:
    return or_(ts_column < key[0], and_(ts_column == key[0], id_column <= key[1]))


class _Stream:
    """How one stream is read from Postgres and found in ClickHouse: its ``(time, id)``
    key columns, and the ClickHouse table (and columns) its keys are looked up in."""

    name: str
    key_table: str
    key_columns: Tuple[str, str]

    def __init__(self, ts: SQLColumnExpression[Any], id_: QueryableAttribute[Any]) -> None:
        self.ts = ts
        self.id = id_
        #: The time ClickHouse holds beside the id, where it is not the one in the key.
        self.copied_ts: SQLColumnExpression[Any] = ts

    def keys(self, db: Session, where: ColumnElement[bool]) -> List[Tuple[Key, datetime]]:
        """The keys alone of the rows :meth:`read` would answer (no row is loaded), each
        with the time it has in ClickHouse."""
        query = select(self.ts, self.id, self.copied_ts).where(where)
        return [((ts, id_), copied) for ts, id_, copied in db.execute(query)]

    def finished(self) -> ColumnElement[bool]:
        raise NotImplementedError

    def past(self, mark: Optional[Key]) -> ColumnElement[bool]:
        """The finished rows not copied yet: past the watermark ``mark``."""
        return and_(self.finished(), after_key(self.ts, self.id, mark))

    def read(self, db: Session, where: ColumnElement[bool], limit: Optional[int]) -> List[_Read]:
        raise NotImplementedError


class _Executions(_Stream):
    name = EXECUTIONS
    key_table = "executions"
    key_columns = ("execution_id", "completed_at")

    def __init__(self) -> None:
        # A failed end-of-run hook moves its run past the watermark again: the run was copied
        # when it ended, before the hook's error was known. (No index holds
        # this time: a scan of the runs kept.)
        super().__init__(
            case(
                (
                    and_(
                        Execution.hook_error.is_not(None),
                        Execution.hooks_finished_at > Execution.completed_at,
                    ),
                    Execution.hooks_finished_at,
                ),
                else_=Execution.completed_at,
            ),
            Execution.execution_id,
        )
        self.copied_ts = Execution.completed_at

    def finished(self) -> ColumnElement[bool]:
        return and_(Execution.state.in_(ExecutionState.TERMINAL), self.ts.is_not(None))

    def read(self, db: Session, where: ColumnElement[bool], limit: Optional[int]) -> List[_Read]:
        query = (
            select(Execution, self.ts)
            .options(undefer(Execution.runtime_params))
            .where(self.finished(), where)
            .order_by(self.ts, self.id)
        )
        rows = [(r, ts) for r, ts in db.execute(query.limit(limit) if limit else query)]
        counts = _outcome_counts(db, [r.execution_id for r, _ in rows])
        return [
            _Read(
                (ts, r.execution_id),
                {
                    "executions": [
                        facts.execution_row(public_row(r), counts.get(r.execution_id, {}))
                    ]
                },
            )
            for r, ts in rows
        ]


#: How a run ends while it still has jobs running.
_ENDED_BY_HAND = (ExecutionState.CANCELLED, ExecutionState.FAILED)


class _Jobs(_Stream):
    name = JOBS
    key_table = "job_outcomes"
    key_columns = ("job_id", "completed_at")

    def __init__(self, traceback_max_chars: int, overlap_seconds: int = 0) -> None:
        super().__init__(Job.completed_at, Job.job_id)
        self.traceback_max_chars = traceback_max_chars
        self.overlap = timedelta(seconds=overlap_seconds)
        self.executions = _Executions()

    def finished(self) -> ColumnElement[bool]:
        return and_(Job.state.in_(JobState.ENDED), self.ts.is_not(None))

    def read(self, db: Session, where: ColumnElement[bool], limit: Optional[int]) -> List[_Read]:
        # The payload stays in Postgres (a push job's holds its records): never loaded.
        query = (
            select(
                Job,
                Execution.pipeline_name,
                Execution.depth,
                # Cancelled or failed by hand, a run ends before its jobs in hand do.
                case(
                    (Execution.state.in_(_ENDED_BY_HAND), Execution.completed_at),
                ).label("ended_at"),
            )
            .join(Execution, Job.execution_id == Execution.execution_id)
            .options(defer(Job.job_payload))
            .where(self.finished(), where)
            .order_by(self.ts, self.id)
        )
        reads: List[_Read] = []
        outlasted: Dict[str, _Read] = {}  # execution id -> its last job in this batch
        for job, pipeline_name, depth, ended_at in db.execute(
            query.limit(limit) if limit else query
        ):
            public = redact_row(job.summary_dict())
            reads.append(
                _Read(
                    (_required(job.completed_at), job.job_id),
                    {
                        "job_outcomes": [
                            facts.job_outcome_row(
                                public, pipeline_name, depth or 0, self.traceback_max_chars
                            )
                        ],
                        "job_steps": facts.job_step_rows(public, pipeline_name),
                    },
                )
            )
            # Within the overlap too: its transaction may have committed after the run's end
            if ended_at is not None and job.completed_at >= ended_at - self.overlap:
                outlasted[job.execution_id] = reads[-1]
        if outlasted:
            # The run was copied when it ended, and its counts moved since: its row goes
            # again with the jobs, and the newest copy is the one read.
            again = self.executions.read(db, Execution.execution_id.in_(outlasted), None)
            for execution in again:
                outlasted[execution.key[1]].tables.update(execution.tables)
        return reads


class _Starts(_Stream):
    name = STARTS
    key_table = "pipeline_starts"
    key_columns = ("child_execution_id", "updated_at")

    def __init__(self) -> None:
        super().__init__(PipelineStart.updated_at, PipelineStart.execution_id)

    def finished(self) -> ColumnElement[bool]:
        # Every status: a pending request is copied, and again when it is started or
        # failed (updated_at moves; the newest version wins in ClickHouse).
        return self.ts.is_not(None)

    def read(self, db: Session, where: ColumnElement[bool], limit: Optional[int]) -> List[_Read]:
        # A push target's records (up to 10 000 a row) stay in Postgres: counted there, and
        # gone (records_count is left) once the child's jobs are saved.
        count = func.coalesce(PipelineStart.records_count, json_list_length(PipelineStart.records))
        query = (
            select(PipelineStart, count)
            .options(defer(PipelineStart.records))
            .where(self.finished(), where)
            .order_by(self.ts, self.id)
        )
        return [
            _Read(
                (r.updated_at, r.execution_id),
                {"pipeline_starts": [facts.pipeline_start_row(redact_row(r.summary_dict(n)))]},
            )
            for r, n in db.execute(query.limit(limit) if limit else query)
        ]


def _required(moment: Optional[datetime]) -> datetime:
    if moment is None:  # finished() selects only rows that have it
        raise ValueError("a finished row has no completion time")
    return moment


def _outcome_counts(db: Session, execution_ids: Sequence[str]) -> Dict[str, Dict[str, int]]:
    """Each execution's jobs by history outcome (``facts.outcome_of``)."""
    if not execution_ids:
        return {}
    # The stats as text: Postgres reads no key of a JSON value that holds half a surrogate
    # pair (in any string of it), and the text is as json.dumps wrote it.
    stats = func.coalesce(cast(Job.stats, Text), "")
    skipped = and_(
        stats.contains('"skip_reason": "', autoescape=True),
        stats.not_like('%"skip/_reason": ""%', escape="/"),
    )
    rows = db.execute(
        select(Job.execution_id, Job.state, skipped, func.count())
        .where(Job.execution_id.in_(execution_ids))
        .group_by(Job.execution_id, Job.state, skipped)
    ).all()
    counts: Dict[str, Dict[str, int]] = {}
    for execution_id, state, was_skipped, count in rows:
        outcome = facts.outcome_of(state, {"skip_reason": True} if was_skipped else {})
        bucket = counts.setdefault(execution_id, {})
        bucket[outcome] = bucket.get(outcome, 0) + int(count)
    return counts


def ensure_state_rows(db: Session) -> None:
    """The lease row and one row per stream, added if missing (any manager may be first;
    a row another one adds at the same moment is left as it is)."""
    wanted = (LEASE, *STREAMS)
    have = set(
        db.execute(
            select(AnalyticsSyncState.stream).where(AnalyticsSyncState.stream.in_(wanted))
        ).scalars()
    )
    missing = [name for name in wanted if name not in have]
    if not missing:
        return
    db.add_all(AnalyticsSyncState(stream=name) for name in missing)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()


class SchemaNotReady(RuntimeError):
    """ClickHouse lacks the history tables (or they would keep a retried batch twice):
    the manager never creates them, ``reflowfy analytics init`` (or a DBA) does."""


class HistorySplit(RuntimeError):
    """``CLICKHOUSE_URL`` reaches servers that do not hold the same rows (``one_shard``):
    copying on would spread the history over them, and nothing puts it together again."""


class _LeaseLost(Exception):
    """Another manager took the lease while this one was copying."""


SCHEMA = "schema"  # the label of a sync stopped by a schema not ready
SPLIT = "split"  # ... and of one stopped because its address is split
#: How often a sync that copies looks again whether its address is split.
SPLIT_LOOK_SECONDS = 300.0
#: How long looks must have been unable to finish before an address once seen split is copied
#: to again: long against a restart of ClickHouse, short against ``ANALYTICS_MAX_HOLD_HOURS``.
#: Timed, not counted: each run that ends wakes the sync for another look.
UNFINISHED_LOOK_SECONDS = 1800.0


class AnalyticsSync(PeriodicTask):
    """The manager's history sync (see the module docstring)."""

    label = "Analytics Sync"
    error_event = "analytics_sync_error"

    def __init__(
        self,
        settings: AnalyticsSettings,
        client_factory: Optional[Callable[[AnalyticsSettings], HistoryClient]] = None,
        session_factory: Optional[Callable[[], Session]] = None,
        owner: Optional[str] = None,
    ) -> None:
        super().__init__()
        self.settings = settings
        self.client_factory = client_factory or connect
        self._session_factory = session_factory or SessionLocal
        self.owner = owner or f"{socket.gethostname()}:{uuid.uuid4().hex[:8]}"
        self._client: Optional[HistoryClient] = None
        self._streams: Dict[str, _Stream] = {
            EXECUTIONS: _Executions(),
            JOBS: _Jobs(settings.traceback_max_chars, settings.sync_overlap_seconds),
            STARTS: _Starts(),
        }
        self._failures = 0
        # -inf, not 0.0: time.monotonic() counts from boot, so in the first minute of a new
        # machine 0.0 held back the first failure.
        self._last_failure_log = float("-inf")
        self._holding: Optional[bool] = None  # unknown until the first tick says
        self._schema_ready = False
        self._split = ""  # what the last look that found the address split said
        # Since when every look ended in an error; None: the last one finished
        self._unfinished_since: Optional[float] = None
        self._looked_at = float("-inf")
        self._host_leases_freed = False
        # The last late row this tick sent of the stream in hand: the next batch starts there
        self._late_sent: Optional[Key] = None
        # Ticks started / finished, for catch_up: a caller waits for a tick that began
        # after it asked (one already running may have read before its jobs ended).
        self._ticks = threading.Condition()
        self._started = 0
        self._finished = 0

    @property
    def interval_seconds(self) -> float:
        if self._failures:
            backoff: float = BACKOFF_FIRST_SECONDS * 2.0 ** (self._failures - 1)
            return min(backoff, BACKOFF_MAX_SECONDS)
        return float(self.settings.sync_interval_seconds)

    def _log_started(self) -> None:
        logger.info(
            "Analytics sync started (every %ss, batches of %d, to %s)",
            self.settings.sync_interval_seconds,
            self.settings.sync_batch,
            self.settings.database,
            extra={
                "event": "analytics_sync_start",
                "interval_s": self.settings.sync_interval_seconds,
                "batch": self.settings.sync_batch,
            },
        )

    def start(self) -> None:
        add_terminal_listener(self.nudge)
        super().start()

    def stop(self) -> None:
        remove_terminal_listener(self.nudge)
        super().stop()
        self.release()

    def nudge(self, bind: Any, execution_id: str, state: str) -> None:
        """A terminal listener: an execution ended, so copy it now rather than next tick."""
        self.wake()

    # ----- one tick -----------------------------------------------------------------

    def catch_up(self, timeout: float) -> bool:
        """Run a tick now on the sync's thread and wait for it, at most ``timeout``
        seconds; False when none finished in time (or the thread is not running)."""
        if not self._running:
            return False
        with self._ticks:
            wanted = self._started + 1
            self.wake()
            return self._ticks.wait_for(lambda: self._finished >= wanted, timeout=timeout)

    def tick(self) -> None:
        with self._ticks:
            self._started += 1
            number = self._started
        try:
            self._tick()
        finally:
            with self._ticks:
                self._finished = number
                self._ticks.notify_all()

    def _tick(self) -> None:
        db = self._session_factory()
        try:
            if not self._host_leases_freed:
                self._free_host_lease(db)
                self._host_leases_freed = True
            if not self._take_lease(db):
                self._stand_by()
                return
            if not self._schema_ready:
                try:
                    self._check_address()
                    self._check_schema()
                except Exception as exc:
                    self._failed(db, SCHEMA, exc)
                    self._report_lag(db)
                    return
            for name in STREAMS:
                self._late_sent = None
                try:
                    while self._sync_once(db, self._streams[name]):
                        pass
                except _LeaseLost:
                    db.rollback()
                    self._note_lease(False)
                    self._stand_by()
                    return
                except Exception as exc:
                    db.rollback()
                    # Checked again next tick: a table dropped since is then named, with
                    # what to run, instead of failing every insert by type alone
                    self._schema_ready = False
                    self._failed(db, name, exc)
                    self._report_lag(db)
                    return
            self._failures = 0
            self._clear_error(db)
        finally:
            db.close()

    @staticmethod
    def _stand_by() -> None:
        """Another manager holds the lease: it reports the lag, and a gauge left here would
        show this manager's last value while nothing is copied by it."""
        metrics.analytics_sync_lag_seconds.clear()

    def _report_lag(self, db: Session) -> None:
        """Every stream's lag, read from Postgres, after a tick that stopped short (the
        schema not ready, a stream failing): nothing more is copied, so the oldest row
        past each watermark keeps ageing, and the gauge must say so for an alert to fire
        (it used to keep the last value a copy set, 0 once caught up)."""
        for name, lag in stream_lags(db).items():
            metrics.analytics_sync_lag_seconds.labels(stream=name).set(lag)
        db.commit()

    def _connected(self) -> HistoryClient:
        if self._client is None:
            self._client = self.client_factory(self.settings)
        return self._client

    def _check_address(self) -> None:
        """Refuse an address seen to be split. Only what was seen counts: a look that could
        not finish stops nothing, and ends a refusal only once none has finished for
        ``UNFINISHED_LOOK_SECONDS``: a look that can never finish must not hold the history
        back until the purge drops it. ClickHouse being down is not such a time. One that
        finishes ends it with more connections than the first had, as a miss would spread
        more rows."""
        connections = one_shard.CONNECTIONS_TO_CLEAR if self._split else one_shard.CONNECTIONS
        unfinished_since, self._unfinished_since = self._unfinished_since, None
        found = one_shard.look(self._connected(), self.settings, connections)  # may not connect
        now = time.monotonic()
        if found.error:
            self._unfinished_since = now if unfinished_since is None else unfinished_since
        unfinished_for = now - (self._unfinished_since or now)
        if found.split_over:
            self._split = found.problem()
            raise HistorySplit(self._split)
        if self._split and found.error and unfinished_for < UNFINISHED_LOOK_SECONDS:
            raise HistorySplit(f"{self._split}; a look since could not finish ({found.error})")
        was_split, self._split = bool(self._split), ""
        self._looked_at = now
        if found.error:
            logger.log(
                logging.WARNING if was_split else logging.INFO,
                "Could not check that CLICKHOUSE_URL reaches one shard (%s)%s",
                found.error,
                (
                    f": seen split, but no look finished for {unfinished_for / 60:.0f} minutes, "
                    "so copying again"
                    if was_split
                    else ""
                ),
                extra={"event": "analytics_split_unchecked", "error_type": found.error},
            )

    def _check_schema(self) -> None:
        found = schema.status(self._connected(), self.settings)
        if not found.ready:
            raise SchemaNotReady(
                f"{self.settings.database} is not ready ({', '.join(found.problems())}): "
                "run `reflowfy analytics init`"
            )
        self._schema_ready = True

    def _failed(self, db: Session, stream: str, exc: BaseException) -> None:
        if isinstance(exc, HistorySplit):
            stream = SPLIT
        self._failures += 1
        self._record_error(db, stream, exc)
        metrics.analytics_sync_errors_total.labels(stream=stream).inc()
        if self._client is not None:
            self._client.close()
            self._client = None
        now = time.monotonic()
        if now - self._last_failure_log >= FAILURE_LOG_SECONDS:
            self._last_failure_log = now
            # These two are ours to describe; any other message may hold row values.
            ours = isinstance(exc, (SchemaNotReady, HistorySplit))
            reason = str(exc) if ours else type(exc).__name__
            logger.warning(
                "Analytics sync%s failed (%s); retrying in %.0fs, Postgres keeps the rows",
                f" of {stream}" if stream in STREAMS else "",
                reason,
                self.interval_seconds,
                extra={
                    "event": "analytics_sync_failed",
                    "stream": stream,
                    "error_type": type(exc).__name__,
                    "retry_in_seconds": self.interval_seconds,
                },
            )

    def _record_error(self, db: Session, stream: str, exc: BaseException) -> None:
        """Keep the failure on the lease row for ``/analytics/status``, which any manager
        answers (this one's memory is its own). Its type only: a message may hold row
        values. Postgres may be what failed: then nothing is kept, and the log says so."""
        try:
            db.execute(
                update(AnalyticsSyncState)
                .where(AnalyticsSyncState.stream == LEASE, AnalyticsSyncState.owner == self.owner)
                .values(
                    last_error_type=type(exc).__name__,
                    last_error_stream=stream,
                    last_error_at=utc_now(),
                )
            )
            db.commit()
        except Exception as write_error:
            db.rollback()
            logger.debug(
                "Analytics sync failure not recorded (%s)",
                type(write_error).__name__,
                extra={
                    "event": "analytics_error_not_recorded",
                    "error_type": type(write_error).__name__,
                },
            )

    def _clear_error(self, db: Session) -> None:
        """A tick copied every stream: the last failure is over. Only while this manager
        holds the lease: one that lost it during its last batch must not clear the new
        holder's failure."""
        db.execute(
            update(AnalyticsSyncState)
            .where(
                AnalyticsSyncState.stream == LEASE,
                AnalyticsSyncState.owner == self.owner,
                AnalyticsSyncState.last_error_type.is_not(None),
            )
            .values(last_error_type=None, last_error_stream=None, last_error_at=None)
        )
        db.commit()

    def _state(self, db: Session, stream: str) -> AnalyticsSyncState:
        return db.execute(
            select(AnalyticsSyncState).where(AnalyticsSyncState.stream == stream)
        ).scalar_one()

    def _take_lease(self, db: Session) -> bool:
        """Hold the lease (or take it once its holder's heartbeat is older than
        ``ANALYTICS_SYNC_LEASE_SECONDS``); whether this manager copies."""
        ensure_state_rows(db)
        now = database_now(db)
        stale = now - timedelta(seconds=self.settings.lease_seconds)
        won = db.execute(
            update(AnalyticsSyncState)
            .where(
                AnalyticsSyncState.stream == LEASE,
                or_(
                    AnalyticsSyncState.owner.is_(None),
                    AnalyticsSyncState.owner == self.owner,
                    AnalyticsSyncState.heartbeat_at < stale,
                ),
            )
            .values(owner=self.owner, heartbeat_at=utc_now())
        )
        db.commit()
        holding = bool(getattr(won, "rowcount", 0))
        self._note_lease(holding)
        return holding

    def _renew_lease(self, db: Session) -> None:
        """Before each batch goes, in the transaction that saves it as pending: a long copy
        keeps the lease fresh, and a manager that stalled past it sends nothing more. The
        next holder waits for this commit, so it finds the batch and resends it with its
        token instead of making another of the same rows. The address is looked at again
        first when that is due: here, so that an idle sync leaves ClickHouse alone."""
        if time.monotonic() - self._looked_at >= SPLIT_LOOK_SECONDS:
            self._check_address()
        kept = db.execute(
            update(AnalyticsSyncState)
            .where(AnalyticsSyncState.stream == LEASE, AnalyticsSyncState.owner == self.owner)
            .values(heartbeat_at=utc_now())
        )
        if not getattr(kept, "rowcount", 0):
            raise _LeaseLost

    def _note_lease(self, holding: bool) -> None:
        if holding != self._holding:
            self._holding = holding
            logger.info(
                "Analytics sync %s",
                "copies on this manager" if holding else "is another manager's: standing by",
                extra={"event": "analytics_sync_lease", "holding": holding, "owner": self.owner},
            )

    def _free_host_lease(self, db: Session) -> None:
        """Free a lease an earlier process on this host left (a container restart keeps
        the hostname): it died with that process, and standing by until it went stale
        made a restarted manager copy nothing for ``ANALYTICS_SYNC_LEASE_SECONDS``, so
        a ``/retry-failed`` right after the restart answered 409. Once, at the first
        tick, as the dispatch loop's leases are freed at startup."""
        host = self.owner.rpartition(":")[0]
        freed = db.execute(
            update(AnalyticsSyncState)
            .where(
                AnalyticsSyncState.stream == LEASE,
                AnalyticsSyncState.owner.startswith(f"{host}:", autoescape=True),
                AnalyticsSyncState.owner != self.owner,
            )
            .values(owner=None, heartbeat_at=None)
        )
        db.commit()
        if getattr(freed, "rowcount", 0):
            logger.info(
                "Analytics sync freed the lease a previous process on this host held",
                extra={"event": "analytics_lease_freed", "owner": self.owner},
            )

    def release(self) -> None:
        """Give the lease up (a stopping manager), so another takes over at once."""
        db = self._session_factory()
        try:
            db.execute(
                update(AnalyticsSyncState)
                .where(AnalyticsSyncState.stream == LEASE, AnalyticsSyncState.owner == self.owner)
                .values(owner=None, heartbeat_at=None)
            )
            db.commit()
        finally:
            db.close()

    def _sync_once(self, db: Session, stream: _Stream) -> bool:
        """Send one batch of ``stream``; whether a full one went (read on at once)."""
        state = self._state(db, stream.name)
        if state.pending_ids is not None:
            return self._resend(db, stream, state)
        watermark: Optional[Key] = (
            (state.watermark_ts, state.watermark_id or "")
            if state.watermark_ts is not None
            else None
        )
        batch = self.settings.sync_batch
        late = self._late(db, stream, watermark, batch) if watermark is not None else []
        room = batch - len(late)
        new = stream.read(db, stream.past(watermark), room) if room else []
        if new:
            end = new[-1].key
        elif late and watermark is not None:
            end = watermark
        else:
            metrics.analytics_sync_lag_seconds.labels(stream=stream.name).set(0)
            db.commit()
            return False
        reads = late + new
        now = database_now(db)
        oldest = min(r.key[0] for r in reads)
        metrics.analytics_sync_lag_seconds.labels(stream=stream.name).set(
            max((now - oldest).total_seconds(), 0.0)
        )
        ids = sorted({r.key[1] for r in reads})
        token = (
            f"{stream.name}:"
            + hashlib.sha256("\n".join([*ids, end[0].isoformat(), end[1]]).encode()).hexdigest()[
                :48
            ]
        )
        self._renew_lease(db)
        # Saved before the insert: a crash from here on resends these ids with this token.
        state.pending_ids = ids
        state.pending_to_ts, state.pending_to_id = end
        state.pending_token = token
        db.commit()
        self._insert(stream, reads, token)
        self._advance(db, stream, token, end, now, len(ids))
        if len(reads) >= batch:
            metrics.analytics_sync_lag_seconds.labels(stream=stream.name).set(
                max((now - end[0]).total_seconds(), 0.0)
            )
            return True
        metrics.analytics_sync_lag_seconds.labels(stream=stream.name).set(0)
        return False

    def _late(self, db: Session, stream: _Stream, watermark: Key, limit: int) -> List[_Read]:
        """Rows behind the watermark (within the overlap) that ClickHouse does not have:
        transactions that committed after a later one was copied. Told by their keys: this
        looks at every row of the overlap each round, and nearly all are there already.
        The first ``limit`` of them, or of those after the last ones this tick sent."""
        if self.settings.sync_overlap_seconds <= 0:
            return []
        low = watermark[0] - timedelta(seconds=self.settings.sync_overlap_seconds)
        overlap = and_(stream.ts >= low, _at_or_before(stream.ts, stream.id, watermark))
        if self._late_sent is not None:
            low = max(low, self._late_sent[0])
            overlap = and_(overlap, after_key(stream.ts, stream.id, self._late_sent))
        keys = stream.keys(db, and_(stream.finished(), overlap))
        if not keys:
            return []
        present = self._present(stream, min(copied for _, copied in keys), watermark[0])
        missing = sorted(key for key, copied in keys if (key[1], to_ms(copied)) not in present)[
            :limit
        ]
        if not missing:
            return []
        self._late_sent = missing[-1]
        return stream.read(db, and_(stream.id.in_([id_ for _, id_ in missing]), overlap), None)

    def _present(self, stream: _Stream, low: datetime, high: datetime) -> Set[Tuple[str, datetime]]:
        _, ts_column = stream.key_columns
        return _held(
            self._connected(),
            self.settings,
            stream,
            f"{ts_column} >= {{low:DateTime64(3, 'UTC')}} "
            f"AND {ts_column} <= {{high:DateTime64(3, 'UTC')}}",
            # As text: a driver before 1.4 sent a datetime to the second, so the rows of the
            # watermark's own second read as missing and were copied (and counted) again.
            {"low": at(low), "high": at(high + timedelta(milliseconds=1))},
        )

    def _resend(self, db: Session, stream: _Stream, state: AnalyticsSyncState) -> bool:
        """The batch a crash or timeout left unconfirmed: the same ids, the same token."""
        ids, token = list(state.pending_ids or []), state.pending_token
        end: Key = (_required(state.pending_to_ts), state.pending_to_id or "")
        reads = stream.read(
            db, and_(stream.id.in_(ids), _at_or_before(stream.ts, stream.id, end)), None
        )
        self._renew_lease(db)
        db.commit()
        self._insert(stream, reads, token or "")
        logger.info(
            "Analytics sync resent an unconfirmed batch of %s (%d rows, same token)",
            stream.name,
            len(reads),
            extra={"event": "analytics_batch_resent", "stream": stream.name, "rows": len(reads)},
        )
        self._advance(db, stream, token, end, database_now(db), len(ids))
        return True

    def _insert(self, stream: _Stream, reads: List[_Read], token: str) -> None:
        client = self._connected()
        by_table: Dict[str, List[facts.Row]] = {}
        for read in reads:
            for table, rows in read.tables.items():
                by_table.setdefault(table, []).extend(rows)
        # The key table last: the late-row check looks a row up there, so it must show
        # the row only once every other table has it too.
        for table in sorted(by_table, key=lambda t: t == stream.key_table):
            values, changed = facts.fitted(table, by_table[table])
            if not values:
                continue
            if changed:
                self._log_changed(table, changed)
            client.insert(
                f"{self.settings.database}.{table}",
                values,
                schema.filled_columns(table),
                f"{token}:{table}",
            )
            metrics.analytics_rows_synced_total.labels(
                stream=stream.name if table == stream.key_table else table
            ).inc(len(values))

    @staticmethod
    def _log_changed(table: str, changed: Dict[str, int]) -> None:
        """By column and count: the values are the run's data."""
        columns = ", ".join(f"{column} x{count}" for column, count in sorted(changed.items()))
        logger.warning(
            "Analytics sync changed values %s could not hold (%s)",
            table,
            columns,
            extra={
                "event": "analytics_values_changed",
                "table": table,
                "columns": columns,
                "values_changed": sum(changed.values()),
            },
        )

    def _advance(
        self, db: Session, stream: _Stream, token: Optional[str], end: Key, now: datetime, rows: int
    ) -> None:
        """The batch of ``token`` is in ClickHouse: move the watermark past it. Only while
        it is still the pending one: a manager that took over meanwhile has sent it again
        and gone on, and its own batch must stay pending."""
        state = self._state(db, stream.name)
        if state.watermark_ts is not None:
            # A late batch, or one resent: the watermark never goes back
            end = max(end, (state.watermark_ts, state.watermark_id or ""))
        advanced = db.execute(
            update(AnalyticsSyncState)
            .where(
                AnalyticsSyncState.stream == stream.name,
                AnalyticsSyncState.pending_token == token,
            )
            .values(
                watermark_ts=end[0],
                watermark_id=end[1],
                pending_ids=None,
                pending_to_ts=None,
                pending_to_id=None,
                pending_token=None,
                synced_at=utc_now(),
            )
        )
        db.commit()
        if not getattr(advanced, "rowcount", 0):
            raise _LeaseLost
        logger.info(
            "Analytics sync copied %d %s (by id, with every table's rows) to ClickHouse",
            rows,
            stream.name,
            extra={
                "event": "analytics_synced",
                "stream": stream.name,
                "rows": rows,
                "lag_s": round(max((now - end[0]).total_seconds(), 0.0), 3),
            },
        )


# ----- what the rest of the manager asks -----------------------------------------------


def watermarks(db: Session) -> Dict[str, Optional[Key]]:
    """Each stream's watermark (None: nothing copied yet)."""
    found: Dict[str, Optional[Key]] = {name: None for name in STREAMS}
    for state in db.execute(
        select(AnalyticsSyncState).where(AnalyticsSyncState.stream.in_(STREAMS))
    ).scalars():
        if state.watermark_ts is not None:
            found[state.stream] = (state.watermark_ts, state.watermark_id or "")
    return found


#: Each stream, for what is asked of its rows in Postgres (no row is read with these).
_ASKED: Dict[str, _Stream] = {
    EXECUTIONS: _Executions(),
    JOBS: _Jobs(traceback_max_chars=0),
    STARTS: _Starts(),
}


def stream_lags(db: Session) -> Dict[str, float]:
    """Seconds since the oldest finished row past each stream's watermark ended (0 when
    caught up), by the database's clock: the sync's lag gauge and ``/analytics/status``."""
    now = database_now(db)
    marks = watermarks(db)
    lags: Dict[str, float] = {}
    for name in STREAMS:
        stream = _ASKED[name]
        oldest = db.execute(select(func.min(stream.ts)).where(stream.past(marks[name]))).scalar()
        lags[name] = max((now - oldest).total_seconds(), 0.0) if oldest is not None else 0.0
    return lags


def address_split(db: Session) -> bool:
    """Whether the sync stopped because its address is split: waiting for it is no use."""
    found = db.execute(
        select(AnalyticsSyncState.last_error_type).where(AnalyticsSyncState.stream == LEASE)
    ).scalar()
    return found == HistorySplit.__name__


def not_copied(db: Session) -> ColumnElement[bool]:
    """The runs history does not hold as they are now: open ones, and ended ones past the
    executions stream's watermark."""
    return or_(
        Execution.state.in_(ExecutionState.ACTIVE),
        _ASKED[EXECUTIONS].past(watermarks(db)[EXECUTIONS]),
    )


def unsynced_execution(db: Session) -> ColumnElement[bool]:
    """True for an execution part of whose history is past its stream's watermark (not
    copied yet): itself, one of its jobs, or a child-run request it made. The retention
    sweep keeps such an execution (``content_dedup_scheduler``). A row committed late,
    behind the watermark, is not looked for here: the overlap pass copies it within a
    tick or two, long before an execution is old enough to purge, and holding the whole
    overlap window would keep a quiet deployment's last runs forever."""
    marks = watermarks(db)
    job_after = exists().where(
        Job.execution_id == Execution.execution_id,
        _ASKED[JOBS].past(marks[JOBS]),
    )
    start_after = exists().where(
        PipelineStart.parent_execution_id == Execution.execution_id,
        _ASKED[STARTS].past(marks[STARTS]),
    )
    return or_(_ASKED[EXECUTIONS].past(marks[EXECUTIONS]), job_after, start_after)


def unsynced_failed_jobs(
    db: Session,
    execution_id: str,
    client: Optional[HistoryClient],
    settings: AnalyticsSettings,
    error_contains: Optional[str] = None,
    error_type: Optional[str] = None,
) -> int:
    """How many of the failed jobs ``/retry-failed`` would requeue (``error_contains``
    as there) ClickHouse does not have yet: past the jobs watermark, or within the
    overlap behind it and not found there. ``client`` None (unreachable) counts every
    one within the overlap."""
    mark = watermarks(db)[JOBS]
    failed = retried_jobs(execution_id, error_contains, error_type)
    if mark is None:
        return int(db.execute(select(func.count()).where(*failed)).scalar_one())
    jobs = _ASKED[JOBS]
    after = int(db.execute(select(func.count()).where(*failed, jobs.past(mark))).scalar_one())
    low = mark[0] - timedelta(seconds=settings.sync_overlap_seconds)
    near = jobs.keys(db, and_(*failed, jobs.ts >= low, _at_or_before(jobs.ts, jobs.id, mark)))
    if not near:
        return after
    present = _jobs_in_history(client, execution_id, settings)
    if present is None:
        return after + len(near)
    return after + sum(1 for (_, job_id), ended in near if (job_id, to_ms(ended)) not in present)


def _held(
    client: HistoryClient,
    settings: AnalyticsSettings,
    stream: _Stream,
    where: str,
    parameters: Dict[str, Any],
) -> Set[Tuple[str, datetime]]:
    """The keys (id, time) of the stream's rows ClickHouse holds."""
    id_column, ts_column = stream.key_columns
    rows = client.query_rows(
        f"SELECT {id_column}, {ts_column} FROM {settings.database}.{stream.key_table} "
        f"WHERE {where}",
        parameters,
    )
    return {(str(id_), to_ms(ts)) for id_, ts in rows}


def _jobs_in_history(
    client: Optional[HistoryClient], execution_id: str, settings: AnalyticsSettings
) -> Optional[Set[Tuple[str, datetime]]]:
    """The (job_id, completed_at) rows ClickHouse holds for the execution; None when
    it cannot say: not connected, or the query failed (a timeout, a missing table)."""
    if client is None:
        return None
    try:
        return _held(
            client,
            settings,
            _ASKED[JOBS],
            "execution_id = {execution:String}",
            {"execution": execution_id},
        )
    except Exception as exc:
        logger.warning(
            "ClickHouse failed while checking a retry (%s)",
            type(exc).__name__,
            extra={"event": "analytics_unreachable", "error_type": type(exc).__name__},
        )
        return None


#: The retry's history check answers within this (the public API forwards with
#: ``contracts.requests.SHORT_FORWARD_TIMEOUT_SECONDS``, 10): each ClickHouse request gets
#: ``RETRY_REQUEST_SECONDS`` and the catch-up what is left. Out of time, the jobs still
#: count as waiting: a 409 that says to try again, not a 502 while the retry goes ahead.
RETRY_CHECK_SECONDS = 7.0
RETRY_REQUEST_SECONDS = 2.0


def failed_jobs_waiting(
    db: Session,
    execution_id: str,
    error_contains: Optional[str] = None,
    error_type: Optional[str] = None,
) -> int:
    """How many of the failed jobs ``/retry-failed`` would requeue (``error_contains`` as
    there) it would take out of history before the sync copied them: 0 with analytics off.
    Asks ClickHouse on a client of its own (the sync's is the sync thread's: one session runs
    one query at a time); an unreachable ClickHouse counts the jobs it could not check."""
    sync = running(AnalyticsSync)
    if sync is None:
        return 0
    deadline = time.monotonic() + RETRY_CHECK_SECONDS
    settings = replace(sync.settings, request_timeout=RETRY_REQUEST_SECONDS)
    client: Optional[HistoryClient] = None
    try:
        client = sync.client_factory(settings)
    except Exception as exc:
        logger.warning(
            "ClickHouse unreachable while checking a retry (%s)",
            type(exc).__name__,
            extra={"event": "analytics_unreachable", "error_type": type(exc).__name__},
        )
    try:
        waiting = unsynced_failed_jobs(
            db, execution_id, client, settings, error_contains, error_type
        )
        # The catch-up leaves time for the second check's request
        left = deadline - time.monotonic() - RETRY_REQUEST_SECONDS
        if waiting and left > 0 and sync.catch_up(left):
            # The run just ended and the sync had not been round yet: it has now
            db.rollback()  # read the watermark the sync just wrote, not this snapshot's
            waiting = unsynced_failed_jobs(
                db, execution_id, client, settings, error_contains, error_type
            )
    finally:
        if client is not None:
            client.close()
    return waiting


def sync_from_env() -> Optional[AnalyticsSync]:
    """The sync the environment asks for; None without ``ANALYTICS_ENABLED``."""
    settings = AnalyticsSettings.from_env()
    if settings.enabled:
        return AnalyticsSync(settings)
    logger.info(
        "Analytics off: history stays in Postgres until its purge (ANALYTICS_ENABLED)",
        extra={"event": "analytics_disabled"},
    )
    return None


def sync_status(db: Session, settings: AnalyticsSettings) -> Dict[str, Any]:
    """``GET /analytics/status``: each stream's watermark, when it last moved, its lag and
    the batch being sent, who copies and the last failure, all from Postgres (any manager
    answers it, and it answers while ClickHouse is down)."""
    ensure_state_rows(db)
    states = {state.stream: state for state in db.execute(select(AnalyticsSyncState)).scalars()}
    lags = stream_lags(db)
    db.commit()
    lease = states[LEASE]
    return {
        "enabled": True,
        "database": settings.database,
        "retention_days": settings.retention_days,
        "max_range_days": settings.range_days,
        "telemetry": settings.telemetry,
        "sync_owner": lease.owner,
        "sync_heartbeat_at": maybe_iso(lease.heartbeat_at),
        "last_error_type": lease.last_error_type,
        "last_error_stream": lease.last_error_stream,
        "last_error_at": maybe_iso(lease.last_error_at),
        "streams": [
            {
                "stream": name,
                "synced_until": maybe_iso(states[name].watermark_ts),
                "last_copied_at": maybe_iso(states[name].synced_at),
                "lag_seconds": round(lags[name], 3),
                "pending_rows": len(states[name].pending_ids or []),
            }
            for name in STREAMS
        ],
    }
