"""The worker's writes to its job row, and its content-dedup claims.

The claim (``pending|dispatched → running`` with a fresh token in ``claimed_by``) fences
every later write: the heartbeat, the outcome and a ``job_retry`` reschedule all match
``state = 'running' AND claimed_by = <token>`` (see CLAUDE.md "The claim fences the
worker's writes"). ``WorkerExecutor`` (``executor``) runs the job on top of this.
"""

import asyncio
import json
import random
import time
import uuid
from datetime import datetime
from enum import Enum, auto
from typing import (
    Any,
    Awaitable,
    Callable,
    Collection,
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypeVar,
    cast,
)

from sqlalchemy.exc import DBAPIError, TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from reflowfy.core.async_utils import run_in_thread
from reflowfy.core.exceptions import failure_type
from reflowfy.core.secrets import mask_error_text
from reflowfy.core.job_retry import ERROR_HISTORY_MAX, JobRetryConfig, describe_error
from reflowfy.core.pipeline_starts import child_execution_id
from reflowfy.execution.content_dedup import (
    RecordsInFlight,
    any_sent_by_job,
    claim_record_hashes,
    compute_record_hash,
    destination_identity,
    with_place,
    keep_sent_hashes,
    mark_record_hashes_sent,
    record_identity,
    release_record_hashes,
)
from reflowfy.destinations.record import RecordDestination
from reflowfy.observability.logging import get_logger
from reflowfy.observability.tracing import inject_trace_context
from reflowfy.store.db_clock import utc_in, utc_now
from reflowfy.store.db_settings import async_connect_args
from reflowfy.store.db_settings import database_url as env_database_url
from reflowfy.store.pool_settings import pool_settings
from reflowfy.store.rate_budget import version
from reflowfy.store.models import Execution, Job, JobRecordChunk, PipelineStart
from reflowfy.store.leases import JobLeases
from reflowfy.store.states import JobState, ExecutionState, PipelineStartStatus
from reflowfy.store.storable import storable

from reflowfy.worker.job_stats import JobStats, merge_parked_stats
from reflowfy.worker.job_timeout import not_counted

logger = get_logger("worker.executor")

# What _claim_job returns for a job of a paused execution (it is no job state).
PAUSED_EXECUTION = "execution_paused"

# The longest wait between two looks at another job's records (_wait_for_other_job).
DEDUP_WAIT_MAX_SECONDS = 30.0

DEADLOCK = "40P01"  # PostgreSQL's deadlock_detected


# Job states that end a parked job's plan (failed and pending ones send on from it).
_PLAN_DONE = (JobState.COMPLETED, JobState.DEDUPLICATED, JobState.CANCELLED)


T = TypeVar("T")


class JobWrite(Enum):
    SAVED = auto()
    SUPERSEDED = auto()
    EXECUTION_ENDED = auto()
    UNSAVED = auto()


def _connection_error(error: Exception) -> bool:
    """Disconnect, pool timeout or PostgreSQL refusing connections during restart."""
    # asyncio.TimeoutError: the driver's connect timeout (an OSError only since Python 3.11).
    if isinstance(error, (OSError, asyncio.TimeoutError, PoolTimeout)):
        return True
    driver = getattr(error, "orig", error)
    code = getattr(driver, "sqlstate", None) or getattr(driver, "pgcode", "") or ""
    return (
        isinstance(error, DBAPIError)
        and error.connection_invalidated
        or code.startswith("08")
        or code in {"53300", "57P01", "57P02", "57P03"}
    )


#: The content-dedup hashes a job claimed: by destination, then by record (``id()`` of each).
ClaimedFor = Dict[int, Dict[int, bytes]]


# A JSON column longer than this is read as text (EncodedJson): only a saved plan is.
LARGE_JSON_CHARS = 4 * 1024 * 1024


class EncodedJson(str):
    """The text of a JSON column, for a thread to encode and decode (:func:`encode_json`,
    :func:`decode_json`) and not the database driver, which does it on the event loop."""


def _write_json(value: Any) -> str:
    return value if isinstance(value, EncodedJson) else json.dumps(value)


def _read_json(text: str) -> Any:
    return EncodedJson(text) if len(text) > LARGE_JSON_CHARS else json.loads(text)


def encode_json(value: Dict[str, Any]) -> Tuple[EncodedJson, Dict[str, Any]]:
    """``value`` as JSON text and as that text reads back (a tuple comes back a list).

    For a thread. Lists are encoded an item at a time: one ``json`` call holds the GIL until
    it returns, so for hundreds of MB of records the event loop would stand still anyway.
    """
    write = json.JSONEncoder(allow_nan=False).encode
    fields: List[str] = []
    back: Dict[str, Any] = {}
    for key, item in value.items():
        if isinstance(item, list):
            texts = [write(i) for i in cast(List[Any], item)]
            back[key] = [json.loads(text) for text in texts]
            fields.append(f"{json.dumps(key)}: [{', '.join(texts)}]")
        else:
            text = write(item)
            back[key] = json.loads(text)
            fields.append(f"{json.dumps(key)}: {text}")
    return EncodedJson(f"{{{', '.join(fields)}}}"), back


def decode_json(text: str) -> Dict[str, Any]:
    """What :func:`encode_json` (or ``json.dumps``) wrote, an item at a time like it."""
    read = json.JSONDecoder().raw_decode
    value: Dict[str, Any] = {}
    at = 1
    while text[at] != "}":
        key, at = read(text, at + 2 * (text[at] == ","))
        at += 2  # ": "
        if text[at] != "[":
            value[key], at = read(text, at)
            continue
        items: List[Any] = []
        at += 1
        while text[at] != "]":
            item, at = read(text, at + 2 * (text[at] == ","))
            items.append(item)
        value[key], at = items, at + 1
    return value


class ClaimAbandoned(Exception):
    """The worker is stopping and could not claim the job: it did not run, and its message
    must not be committed, so another worker takes it."""


class JobStore:
    """A worker's database session factory and every write it makes about a job."""

    #: Waits between attempts at saving a job's outcome. A brief Postgres outage
    #: (restart, failover) should not make a finished job run again.
    _save_retry_delays: Tuple[float, ...] = (1.0, 2.0, 4.0)
    #: How long a worker asked to stop still waits for PostgreSQL to come back.
    _stop_db_wait_seconds = 10.0
    #: Set by the consumer when the worker is asked to stop (a drain).
    stopping = False

    def __init__(self, database_url: Optional[str] = None):
        """
        Initialize worker executor.

        Args:
            database_url: PostgreSQL connection URL
        """
        sync_url = database_url or env_database_url()

        # Convert sync URL to async (postgresql:// -> postgresql+asyncpg://)
        if sync_url.startswith("postgresql://"):
            self.database_url = sync_url.replace("postgresql://", "postgresql+asyncpg://", 1)
        else:
            self.database_url = sync_url

        # Create async database engine and session factory
        self._engine = create_async_engine(
            self.database_url,
            poolclass=AsyncAdaptedQueuePool,
            **pool_settings(2, 1),
            pool_pre_ping=True,
            echo=False,
            hide_parameters=True,
            json_serializer=_write_json,
            json_deserializer=_read_json,
            connect_args=async_connect_args(self.database_url),
        )
        self._async_session = async_sessionmaker(
            self._engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )

    @property
    def sessions(self) -> async_sessionmaker[AsyncSession]:
        """The worker's session factory (its presence row is written through it too)."""
        return self._async_session

    async def _retry_db_operation(self, operation: Callable[[], Awaitable[T]], name: str) -> T:
        """Repeat only a fenced or read-only DB operation, with a fresh session per attempt.

        For as long as PostgreSQL is away: without it no job can be claimed or recorded, so
        there is nothing better to do. Past ``KAFKA_MAX_POLL_INTERVAL_MS`` the broker hands
        the message to another worker, which the claim makes harmless. A worker asked to
        stop gives up after ``_stop_db_wait_seconds`` and raises the error.
        """
        attempt = 0
        backoff = 1.0
        started = time.monotonic()
        stop_seen: Optional[float] = None
        while True:
            try:
                with not_counted():
                    value = await operation()
            except Exception as error:
                if not _connection_error(error):
                    raise
                attempt += 1
                delay = random.uniform(backoff / 2, backoff)
                logger.warning(
                    "Cannot %s until PostgreSQL is available; retrying in %.1fs",
                    name,
                    delay,
                    extra={"event": "worker_db_wait", "operation": name, "attempt": attempt},
                )
                retry_at = time.monotonic() + delay
                while (now := time.monotonic()) < retry_at:
                    if self.stopping:
                        stop_seen = stop_seen or now
                        if now - stop_seen >= self._stop_db_wait_seconds:
                            raise
                    with not_counted():
                        await asyncio.sleep(min(retry_at - now, 0.5))
                backoff = min(backoff * 2, 30.0)
            else:
                if attempt:
                    logger.info(
                        "PostgreSQL available after %.1fs",
                        time.monotonic() - started,
                        extra={
                            "event": "worker_db_recovered",
                            "operation": name,
                            "attempts": attempt,
                        },
                    )
                return value

    async def close(self) -> None:
        """Close database connections."""
        if self._engine:
            await self._engine.dispose()

    async def load_payload(self, execution_id: str, job_id: str) -> Optional[Dict[str, Any]]:
        """The job's saved message (its Kafka one only refers to it), or None with no row.

        Waits while PostgreSQL is unreachable, like :meth:`_claim_job`, and like it raises
        :class:`ClaimAbandoned` when the worker is asked to stop meanwhile.
        """
        from sqlalchemy import select

        async def read() -> Any:
            async with self._async_session() as db:
                return (
                    await db.execute(
                        select(Job.job_payload).where(
                            Job.job_id == job_id, Job.execution_id == execution_id
                        )
                    )
                ).scalar_one_or_none()

        try:
            payload = await self._retry_db_operation(read, "load_job_payload")
        except Exception as error:
            if _connection_error(error):
                raise ClaimAbandoned("PostgreSQL is unreachable and the worker is stopping") from (
                    error
                )
            raise
        if isinstance(payload, EncodedJson):  # large: decoded off the event loop
            payload = await asyncio.to_thread(json.loads, payload)
        return cast(Optional[Dict[str, Any]], payload)

    async def _claim_job(self, job_id: str, stats: Optional["JobStats"] = None) -> Optional[str]:
        """Claim a job for this delivery: pending/dispatched -> running, attempts + 1,
        and a fresh ``claimed_by`` token (kept on ``stats.claim_token``) that fences this
        delivery's later writes.

        Returns None when this delivery should run the job — it claimed it, or the
        job has no row (an untracked message). Otherwise returns the state that
        blocks it (running elsewhere, or already finished), or ``PAUSED_EXECUTION``
        when its execution is paused: the job was put back to ``pending`` unstarted.

        Waits while PostgreSQL is unreachable. It used to run the job unclaimed: sent, its
        outcome was then refused (the row was not ``running``) and it was sent again when
        the dispatch lease expired. Raises :class:`ClaimAbandoned` when the worker is asked
        to stop meanwhile. Any other database error still runs the job unclaimed, unless
        its run has a record rate limit.
        """
        token = uuid.uuid4().hex
        try:
            return await self._retry_db_operation(
                lambda: self._claim_job_once(job_id, stats, token), "claim_job"
            )
        except Exception as error:
            if _connection_error(error):
                raise ClaimAbandoned("PostgreSQL is unreachable and the worker is stopping") from (
                    error
                )
            raise

    async def _claim_job_once(
        self, job_id: str, stats: Optional["JobStats"], token: str
    ) -> Optional[str]:
        from sqlalchemy import exists, or_, select, update

        now = utc_now()
        paused = exists().where(
            Execution.execution_id == Job.execution_id,
            Execution.state == ExecutionState.PAUSED,
        )
        due = or_(Job.next_attempt_at.is_(None), Job.next_attempt_at <= now)
        try:
            async with self._async_session() as db:
                if stats is not None and stats.scheduler_url:
                    # Read the reservation under the same lock as the claim. The
                    # subsequent UPDATE consumes it even on a stale Kafka delivery.
                    snapshot = (
                        await db.execute(
                            select(
                                Job.claimed_by,
                                Execution.record_rate_limit,
                                Execution.rate_limit_changed_at,
                            )
                            .join(Execution, Job.execution_id == Execution.execution_id)
                            .where(Job.job_id == job_id, Job.execution_id == stats.run_id)
                            .with_for_update(of=Job)
                        )
                    ).first()
                    if snapshot is None:
                        raise RuntimeError("Scheduled job has no matching execution")
                    # On reconnect the first attempt may already have consumed it.
                    if snapshot[0] != token:
                        stats.saved_reservation = snapshot[0]
                    stats.scheduled_rate = snapshot[1] or 0.0
                    stats.revision = version(snapshot[2])
                # A pending job whose job_retry backoff has not passed is not claimed: an
                # old message delivered again must not cut the backoff short. Nor is a
                # job of a paused execution (below).
                result = await db.execute(
                    update(Job)
                    .where(
                        Job.job_id == job_id,
                        Job.state.in_(JobState.UNSTARTED),
                        due,
                        ~paused,
                    )
                    .values(
                        state=JobState.RUNNING,
                        attempts=Job.attempts + 1,
                        updated_at=now,
                        next_attempt_at=None,
                        claimed_by=token,
                    )
                    # A job parked by its record rate limit resumes where it stopped.
                    .returning(Job.parked_sent)
                )
                claimed = result.first()
                if claimed is not None:
                    await db.commit()
                    if stats is not None:
                        stats.claim_token = token
                        stats.parked_sent = claimed[0]
                    return None
                # Paused: the whole backlog may already be in Kafka (up to
                # MAX_IN_FLIGHT_JOBS), so a pause that only stopped the manager's sends
                # let the workers carry on. The job goes back to pending, unstarted;
                # /resume's loop sends it again. next_attempt_at = now: the loop marks
                # its sends dispatched in groups, after the send, and leaves a pending job
                # whose next_attempt_at is after the sends began (as for a job_retry
                # retry); marked dispatched, it waited out the hour-long dispatch lease.
                # A due job still unstarted was refused for the pause, whatever the
                # execution's state is by now: asking only "is it paused?" again missed a
                # /resume that landed in between, and nothing sent the job again.
                handed_back = await db.execute(
                    update(Job)
                    .where(
                        Job.job_id == job_id, Job.state.in_(JobState.UNSTARTED), or_(due, paused)
                    )
                    .values(state=JobState.PENDING, updated_at=now, next_attempt_at=now)
                )
                if (getattr(handed_back, "rowcount", 0) or 0) == 1:
                    state: Optional[str] = PAUSED_EXECUTION
                else:
                    current = (
                        await db.execute(
                            select(Job.state, Job.claimed_by, Job.parked_sent).where(
                                Job.job_id == job_id
                            )
                        )
                    ).first()
                    state = current[0] if current is not None else None
                    if current is not None and state == JobState.RUNNING and current[1] == token:
                        # The claim committed before the disconnect. This invocation
                        # still owns it, including the saved position and reservation.
                        if stats is not None:
                            stats.claim_token = token
                            stats.parked_sent = current[2]
                        state = None
                await db.commit()
                return state
        except Exception as error:
            if _connection_error(error):
                raise
            if stats is not None and (stats.scheduler_url or stats.record_rate_limit):
                raise
            logger.warning(
                "Could not claim job (database error); running it anyway",
                exc_info=True,
                extra={"event": "job_claim_error"},
            )
            return None

    async def _heartbeat_job(self, job_id: str, claim_token: Optional[str] = None) -> None:
        """Refresh the running job's ``updated_at`` every ``JobLeases.heartbeat_seconds``.

        The manager requeues a ``running`` job whose ``updated_at`` is older than its
        running lease; this keeps a live job from looking dead. A failed beat is
        logged and retried — never raised into the job. Only this delivery's claim
        (``claim_token``) is refreshed: a stalled worker must not keep alive the lease of
        the delivery that took its job over.
        """
        from sqlalchemy import update

        interval = JobLeases.from_env().heartbeat_seconds
        while True:
            await asyncio.sleep(interval)
            try:
                async with self._async_session() as db:
                    await db.execute(
                        update(Job)
                        .where(*self._owned(job_id, claim_token))
                        .values(updated_at=utc_now())
                    )
                    await db.commit()
            except Exception:
                logger.warning(
                    "Heartbeat failed; will retry",
                    exc_info=True,
                    extra={"event": "heartbeat_error"},
                )

    @staticmethod
    def _owned(job_id: str, claim_token: Optional[str]) -> Tuple[Any, ...]:
        """WHERE clauses matching the job only while this delivery owns it."""
        clauses: Tuple[Any, ...] = (Job.job_id == job_id, Job.state == JobState.RUNNING)
        if claim_token is not None:
            clauses += (Job.claimed_by == claim_token,)
        return clauses

    async def _still_owns(self, job_id: str, stats: "JobStats") -> bool:
        """Whether this delivery still owns the job; marks ``stats.claim_lost`` if not.

        Rate-limited deliveries wait for proof of ownership on reconnect.
        Legacy untracked jobs retain their existing best-effort check.
        """
        if stats.claim_token is None:
            return True
        if stats.scheduler_url or stats.record_rate_limit or stats.parked_sent is not None:
            return await self._retry_db_operation(
                lambda: self._check_claim(job_id, stats), "check_claim"
            )
        return await self._check_claim(job_id, stats)

    async def _check_claim(self, job_id: str, stats: JobStats) -> bool:
        from sqlalchemy import select

        try:
            async with self._async_session() as db:
                owned = (
                    await db.execute(
                        select(Job.job_id).where(*self._owned(job_id, stats.claim_token))
                    )
                ).first()
                state = None
                if owned is None:
                    state = (
                        await db.execute(select(Job.state).where(Job.job_id == job_id))
                    ).scalar_one_or_none()
        except Exception:
            if stats.scheduler_url or stats.record_rate_limit or stats.parked_sent is not None:
                raise
            logger.warning(
                "Could not check the job's claim (database error); going ahead",
                exc_info=True,
                extra={"event": "job_claim_check_error"},
            )
            return True
        if owned is None:
            self._claim_lost(stats, state)
            return False
        return True

    @staticmethod
    def _claim_lost(stats: "JobStats", state: Optional[str]) -> None:
        stats.claim_lost = True
        logger.warning(
            "Job was taken from this worker (now %s) before it finished — its lease "
            "expired; the outcome is left to the delivery that owns it",
            state,
            extra={"event": "job_claim_lost", "state": state},
        )

    async def _update_job_in_db(
        self, execution_id: str, job_id: str, stats: JobStats, retry_in: Optional[float] = None
    ) -> bool:
        return await self._persist_job(execution_id, job_id, stats, retry_in) is JobWrite.SAVED

    async def _persist_job(
        self,
        execution_id: str,
        job_id: str,
        stats: JobStats,
        retry_in: Optional[float] = None,
        *,
        require_ended: bool = False,
    ) -> JobWrite:
        """
        Update job status directly in PostgreSQL asynchronously.

        Note: Only updates the jobs table. The reflow manager syncs
        execution counts from the jobs table via _sync_counts_from_db().

        Args:
            execution_id: Execution ID
            job_id: Job ID
            stats: Job statistics
            retry_in: Schedule a job_retry retry this many seconds from now: the job goes
                back to ``pending`` with ``next_attempt_at`` set, ``attempts`` reset (each
                retry gets the full JOB_MAX_ATTEMPTS lease budget), and the error kept.
                Only while the execution has not ended; otherwise nothing is written.

        Returns:
            The durable outcome of the fenced write.
        """
        if stats.claim_lost:
            return JobWrite.SUPERSEDED
        if stats.job_retry_enabled and stats.retry_count is None:
            # Not a failure (those set it): keep what earlier runs of this job recorded.
            previous = await self._previous_retries(job_id)
            if previous is not None and previous.retries:
                stats.retry_count, stats.error_history = previous.retries, previous.history

        async def write() -> JobWrite:
            if require_ended:
                return await self._write_job_row(
                    execution_id, job_id, stats, retry_in, require_ended=True
                )
            return await self._write_job_row(execution_id, job_id, stats, retry_in)

        for attempt, delay in enumerate((*self._save_retry_delays, None), start=1):
            try:
                written = await self._retry_db_operation(write, "save_job_outcome")
                stats.outcome_saved = written is JobWrite.SAVED
                return written
            except Exception as e:
                if delay is None or _connection_error(e):  # given up on: the worker stops
                    # Left `running`: once its heartbeat stops, the lease sweep puts it
                    # back to pending after JOB_RUNNING_LEASE_SECONDS and it runs again.
                    logger.error(
                        "Job outcome not saved after %d attempts: %s",
                        attempt,
                        e,
                        exc_info=True,
                        extra={"event": "job_outcome_not_saved", "attempts": attempt},
                    )
                    if stats.success and not (stats.parked or _connection_error(e)):
                        return await self._save_refused_outcome(execution_id, job_id, stats, e)
                    return JobWrite.UNSAVED
                logger.warning(
                    "Failed to update database (attempt %d), retrying in %.0fs: %s",
                    attempt,
                    delay,
                    e,
                    extra={"event": "db_update_error", "attempt": attempt},
                )
                await asyncio.sleep(delay)
        return JobWrite.UNSAVED  # unreachable: the last attempt returns or logs and returns

    async def _save_refused_outcome(
        self, execution_id: str, job_id: str, stats: JobStats, error: Exception
    ) -> JobWrite:
        """Fail a job whose success PostgreSQL would not store, saying why.

        Left ``running``, it was taken for a dead worker's: sent again JOB_MAX_ATTEMPTS
        times, then failed as "Worker lost". Not retried: what was refused is refused again.
        """
        cause = getattr(error, "orig", None) or error
        did = "had nothing new to send" if stats.deduplicated else "sent its records"
        stats.success = stats.deduplicated = False
        stats.pipeline_starts, stats.started_pipelines = [], {}
        stats.error_type = failure_type(error)
        stats.error = mask_error_text(
            f"The job ran and {did}, but its outcome could not be saved: {cause}"
        )
        if stats.delivered_hashes:
            # As for any failure after the send: when the job runs again it does not send
            # them again. (The rest, a child run's records, went nowhere: the job's own
            # claims win them back.)
            await self._release_claims(
                stats.delivered_hashes,
                job_id,
                stats.delivered_hashes,
                claim_token=stats.claim_token,
            )
        try:
            written = await self._write_job_row(execution_id, job_id, stats, None)
        except Exception:
            logger.error(
                "Job not marked failed either",
                exc_info=True,
                extra={"event": "job_outcome_not_saved"},
            )
            return JobWrite.UNSAVED
        stats.outcome_saved = written is JobWrite.SAVED
        return written

    async def _write_job_row(
        self,
        execution_id: str,
        job_id: str,
        stats: JobStats,
        retry_in: Optional[float],
        *,
        require_ended: bool = False,
    ) -> JobWrite:
        """Write with the delivery claim. A lost commit response is safe to retry."""
        async with self._async_session() as db:
            try:
                from sqlalchemy import delete, null, select, update

                state = stats.stored_state
                now = utc_now()

                # Update job state
                stats.decide_trace()
                stats_dict = stats.to_dict()
                if stats.parked_sent is not None:
                    # A parked job: its row's stats are all its deliveries' so far.
                    stats_dict = merge_parked_stats(stats.previous_stats, stats_dict)
                update_data: Dict[str, Any] = {
                    "state": state,
                    "updated_at": now,
                    "completed_at": now,
                    "processed_records": stats_dict.get("records_output", stats.records_output),
                    "stats": storable(stats_dict),
                }
                if stats.parked:
                    # Back in the queue with the position it reached; the next delivery
                    # gets the full JOB_MAX_ATTEMPTS lease budget, like a retry.
                    update_data.update(
                        completed_at=None,
                        attempts=0,
                        parked_sent=stats.parked_sent,
                        next_attempt_at=utc_in(stats.resume_in_seconds),
                    )
                    if stats.parked_plan is not None:
                        update_data["parked_records"], _ = await asyncio.to_thread(
                            encode_json, stats.parked_plan
                        )
                elif stats.parked_sent is not None and state in _PLAN_DONE:
                    # Done with its saved records. A failed one keeps them, and so does one
                    # job_retry sends again (pending): run again, it sends on from its position.
                    update_data.update(parked_records=null(), parked_sent=None)
                if retry_in is not None:
                    update_data.update(
                        completed_at=None,
                        attempts=0,
                        next_attempt_at=utc_in(retry_in),
                    )

                # None too: a job that succeeded after a retry kept the error of the try before
                # (stats.error_history has it).
                update_data["error_message"] = stats.error
                update_data["error_traceback"] = stats.error_traceback

                # Only while this delivery owns the job (see _claim_job): it used to be
                # by job_id alone, so a worker whose lease expired overwrote a job that
                # was cancelled, failed by the sweep, or running on another worker.
                stmt = update(Job).where(*self._owned(job_id, stats.claim_token))
                if retry_in is not None or stats.parked or require_ended:
                    # A job of an execution that was cancelled or force-failed meanwhile
                    # is not put back in the queue (nothing would ever take it).
                    stmt = stmt.where(
                        Job.execution_id.in_(
                            select(Execution.execution_id).where(
                                Execution.execution_id == execution_id,
                                Execution.state.in_(
                                    ExecutionState.TERMINAL
                                    if require_ended
                                    else ExecutionState.ACTIVE
                                ),
                            )
                        )
                    )
                result = await db.execute(stmt.values(**update_data))

                rowcount = getattr(result, "rowcount", None)
                if rowcount == 0:
                    await db.rollback()
                    current: Any = (
                        await db.execute(
                            select(Job.state, Job.claimed_by, Job.parked_sent, Execution.state)
                            .join(Execution, Execution.execution_id == Job.execution_id)
                            .where(Job.job_id == job_id, Job.execution_id == execution_id)
                        )
                    ).first()
                    if current is None:
                        logger.warning(
                            "Job not found in database", extra={"event": "job_row_missing"}
                        )
                        self._claim_lost(stats, None)
                        return JobWrite.SUPERSEDED
                    if (
                        stats.parked
                        and stats.claim_token is not None
                        and current[1] == stats.claim_token
                        and current[2] == stats.parked_sent
                        and current[0] in JobState.UNSTARTED
                    ):
                        # COMMIT succeeded before the connection failed. Its cursor
                        # and claim identify this exact checkpoint.
                        return JobWrite.SAVED
                    if (
                        stats.claim_token is not None
                        and current[1] == stats.claim_token
                        and current[0] == state
                        and state not in JobState.UNSTARTED
                    ):
                        return JobWrite.SAVED  # by the attempt whose answer was lost
                    if current[0] != JobState.RUNNING or (
                        stats.claim_token is not None and current[1] != stats.claim_token
                    ):
                        self._claim_lost(stats, current[0])
                        return JobWrite.SUPERSEDED
                    if current[3] in ExecutionState.TERMINAL:
                        return JobWrite.EXECUTION_ENDED
                    return JobWrite.UNSAVED

                if "parked_records" in update_data and not stats.parked:
                    await db.execute(delete(JobRecordChunk).where(JobRecordChunk.job_id == job_id))

                if retry_in is None and state in (JobState.COMPLETED, JobState.DEDUPLICATED):
                    await self._add_record_counts(db, execution_id, stats_dict)

                if stats.sent_hashes:
                    # Sent for good, whatever becomes of the rest of the job.
                    await mark_record_hashes_sent(db, stats.sent_hashes)

                if stats.pipeline_starts and retry_in is None and stats.success:
                    # The child runs the job asked for, in the transaction that marks it
                    # completed: a job either finished and asked, or did neither.
                    await self._insert_pipeline_starts(db, execution_id, job_id, stats)

                await db.commit()
                logger.debug("Status updated in database", extra={"event": "job_status_saved"})
                return JobWrite.SAVED

            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def _add_record_counts(
        db: AsyncSession, execution_id: str, stats: Dict[str, Any]
    ) -> None:
        """Add a finished job's records to its execution's totals, in the transaction that
        finishes the job: the update above matches only a ``running`` job (and, with a claim
        token, only this delivery's claim), so one delivery of a job gets here and each job
        counts once, a delivery whose claim failed open included: once any delivery marks
        the job finished, the others match nothing. A failed job is not counted:
        /retry-failed runs it again and its records would count twice. Nor is a job stored
        ``cancelled`` after it began sending (``RecordRateStopped``): the totals are those of
        the jobs that finished, so records_out can be below what reached the destination
        then. A job dropped by ``SkipJob`` is ``completed``: its records in, none out.
        ``stats`` is what the row stores (a parked job's: every delivery's, summed).
        Totals still NULL (an execution from before the columns) stay NULL rather than show
        a fraction of the run."""
        from sqlalchemy import update

        await db.execute(
            update(Execution)
            .where(Execution.execution_id == execution_id)
            .values(
                records_in=Execution.records_in + (stats.get("records_input") or 0),
                records_out=Execution.records_out + (stats.get("records_output") or 0),
                records_skipped=Execution.records_skipped + (stats.get("records_skipped") or 0),
                records_deduplicated=Execution.records_deduplicated
                + (stats.get("records_deduplicated") or 0),
            )
        )

    @staticmethod
    async def _insert_pipeline_starts(
        db: AsyncSession, execution_id: str, job_id: str, stats: JobStats
    ) -> None:
        """Add the job's start requests as ``pipeline_starts`` rows (in ``db``'s transaction).

        Each row's key is the child's execution id, derived from this job and the request,
        so a job that runs again and asks again inserts nothing.
        """
        from sqlalchemy.dialects.postgresql import insert as pg_insert

        # The job's span: the child run's plan links back to it.
        context: Dict[str, Any] = {}
        inject_trace_context(context)
        carrier = {k: v for k, v in context.items() if k == "traceparent"}
        rows = [
            {
                "execution_id": child_execution_id(job_id, request),
                "parent_execution_id": execution_id,
                "parent_job_id": job_id,
                "pipeline_name": request.pipeline,
                "params": request.params,
                "records": request.records,
                "rate_limit": request.rate_limit,
                "depth": stats.start_depth + 1,
                "status": PipelineStartStatus.PENDING,
                "created_at": utc_now(),
                # Named only when there is one: an untraced worker's insert must not need
                # a column that the manager adds, which may start after it.
                **carrier,
            }
            for request in stats.pipeline_starts
        ]
        await db.execute(
            pg_insert(PipelineStart)
            .values(rows)
            .on_conflict_do_nothing(index_elements=["execution_id"])
        )

    async def _previous_retries(self, job_id: str) -> Optional["PreviousRetries"]:
        """The retry count and error history earlier runs of this job left in its stats,
        and the database's time, read in the same statement, for a new history entry.

        ``None`` when they cannot be read: the caller must not guess. Counting from
        zero made every failure look like the first, so ``max_retries`` was never
        reached while the read kept failing.
        """
        from sqlalchemy import select

        async def read() -> Tuple[datetime, Any]:
            async with self._async_session() as db:
                now, saved = (
                    await db.execute(
                        select(
                            utc_now(),
                            select(Job.stats).where(Job.job_id == job_id).scalar_subquery(),
                        )
                    )
                ).one()
                return now, saved

        try:
            read_at, previous = await self._retry_db_operation(read, "read_job_retries")
        except Exception:
            logger.warning(
                "Could not read the job's earlier retries",
                exc_info=True,
                extra={"event": "job_retry_read_error"},
            )
            return None
        at = read_at.isoformat()
        if not isinstance(previous, dict):
            return PreviousRetries(0, [], at)
        stats_dict = cast(Dict[str, Any], previous)
        count: Any = stats_dict.get("retry_count")
        history: Any = stats_dict.get("error_history")
        return PreviousRetries(
            count if isinstance(count, int) and not isinstance(count, bool) else 0,
            (
                [cast(Dict[str, str], h) for h in cast(List[Any], history) if isinstance(h, dict)]
                if isinstance(history, list)
                else []
            ),
            at,
        )

    async def _finish_failed_job(
        self,
        job_payload: Dict[str, Any],
        execution_id: str,
        job_id: str,
        stats: JobStats,
        error: BaseException,
    ) -> None:
        """Record a failed job: ``failed``, or ``pending`` again when ``job_retry`` says so.

        Retried when the job message carries a ``job_retry`` config, the error matches it
        and retries are left: the job goes back to ``pending`` with ``next_attempt_at`` set
        after the backoff, and the drive loop sends it again then. The content-dedup
        claims were released before this, so the retry re-claims its records.
        """
        try:
            retry = JobRetryConfig.from_payload(job_payload)
        except Exception:
            logger.warning(
                "Ignoring an unreadable job_retry config",
                exc_info=True,
                extra={"event": "job_retry_config_error"},
            )
            retry = None
        if retry is None:
            await self._update_job_in_db(execution_id, job_id, stats)
            return

        previous = await self._previous_retries(job_id)
        if previous is None:
            logger.warning(
                "Job failed (%s), not retried: its earlier retries could not be read",
                failure_type(error),
                extra={"event": "job_retry_exhausted", "error_type": failure_type(error)},
            )
            stats.error_history = [_history_entry(error, None, stats)]  # no database time
            await self._update_job_in_db(execution_id, job_id, stats)
            return
        previous_count, history = previous.retries, previous.history
        stats.retry_count = previous_count
        stats.error_history = (history + [_history_entry(error, previous.at, stats)])[
            -ERROR_HISTORY_MAX:
        ]
        error_type = failure_type(error)
        if retry.should_retry(error) and previous_count < retry.max_retries:
            retry_number = previous_count + 1
            delay = retry.delay_for(retry_number, error)
            stats.retry_count = retry_number
            stats.retry_scheduled = True
            stats.retry_in_seconds = round(delay, 3)
            if await self._update_job_in_db(execution_id, job_id, stats, retry_in=delay):
                logger.info(
                    "Job failed (%s), retry %d/%d in %.0fs",
                    error_type,
                    retry_number,
                    retry.max_retries,
                    delay,
                    extra={
                        "event": "job_retry_scheduled",
                        "error_type": error_type,
                        "retry": retry_number,
                        "max_retries": retry.max_retries,
                        "retry_in_s": round(delay, 3),
                    },
                )
                return
            # The execution ended meanwhile (cancelled, force-failed): no retry.
            stats.retry_count = previous_count
            stats.retry_scheduled = False
            stats.retry_in_seconds = None
            if stats.claim_lost:
                return  # not ours to write any more (logged by _write_job_row)
        else:
            reason = (
                f"{previous_count} retr{'y' if previous_count == 1 else 'ies'} used"
                if retry.should_retry(error)
                else retry.why_not_retried(error)
            )
            logger.info(
                "Job failed (%s), not retried: %s",
                error_type,
                reason,
                extra={
                    "event": "job_retry_exhausted",
                    "error_type": error_type,
                    "retry_count": previous_count,
                },
            )
        await self._update_job_in_db(execution_id, job_id, stats)

    async def _claim_records(
        self,
        pipeline: Any,
        pipeline_name: str,
        job_id: str,
        transformed_records: List[Any],
        job_params: Optional[Dict[str, Any]],
        destination: Any,
        runtime_params: Any,
        claimed_for: Optional["ClaimedFor"] = None,
    ) -> Tuple[List[Any], List[bytes], bool]:
        """Claim a hash per (record, destination) about to be sent.

        ``claimed_for``, when given, is filled with the hashes won per destination
        (``id()`` of what ``destinations_for`` returned) and record, so the claims of one
        that then fails can be given back alone, less those of the records it wrote.

        Returns (records to send, claimed, whether an earlier run of this very job sent
        some of what is left out). A pair whose hash another job holds was
        already written there and is dropped, as is a second record with the same
        identity within this job. A record destination (``@destination(per_record=True)``,
        ``fan_out``) writes each record somewhere of its own, maybe several places:
        each is hashed, so the same record sent to two topics is two writes, and a
        record already in one is still sent to the other (``keep_only``). A record
        left with nowhere to go is dropped.
        """
        dedup_key = getattr(pipeline, "dedup_key", None)
        identities: Dict[int, Dict[str, Any]] = {}

        def identity_of(target: Any) -> Dict[str, Any]:
            if id(target) not in identities:
                identities[id(target)] = destination_identity(target)
            return identities[id(target)]

        def targets_of(record: Any) -> List[Any]:
            if isinstance(destination, RecordDestination):
                return list(destination.destinations_for(record))
            return [destination]

        def hash_of(record: Any) -> List[Tuple[Any, bytes]]:
            identity = record_identity(record, dedup_key, runtime_params)
            return [
                (
                    target,
                    compute_record_hash(
                        pipeline_name,
                        identity,
                        with_place(identity_of(target), target, record),
                        job_params,
                    ),
                )
                for target in targets_of(record)
            ]

        # Off the loop: large records take seconds, and the Kafka heartbeat runs on it.
        hashed = await run_in_thread(lambda: [(r, hash_of(r)) for r in transformed_records])
        hashes = [h for _, pairs in hashed for _, h in pairs]
        # PostgreSQL away: waited out, as at the job's own claim. Asked again, a claim this job
        # already holds counts as won.
        won = await self._retry_db_operation(
            lambda: claim_record_hashes(self._async_session, hashes, job_id), "claim_records"
        )
        if claimed_for is not None:
            for record, pairs in hashed:
                for target, h in pairs:
                    if h in won:
                        claimed_for.setdefault(id(target), {})[id(record)] = h
        kept: List[Any] = []
        seen: Set[bytes] = set()
        for record, pairs in hashed:
            new_targets = [target for target, h in pairs if h in won and h not in seen]
            seen.update(h for _, h in pairs)
            if not new_targets:
                continue
            if isinstance(destination, RecordDestination) and len(new_targets) < len(pairs):
                destination.keep_only(record, new_targets)
            kept.append(record)
        dropped = len(won) < len(seen)
        sent_before = dropped and await self._retry_db_operation(
            lambda: any_sent_by_job(self._async_session, hashes, job_id), "read_sent_records"
        )
        return kept, list(won), sent_before

    async def _claim_or_wait(
        self,
        stats: JobStats,
        pipeline: Any,
        pipeline_name: str,
        job_id: str,
        *claim: Any,
    ) -> Optional[Tuple[List[Any], List[bytes], bool]]:
        """What :meth:`_claim_records` claimed, or None once the job went back to the queue
        because another running job holds some of its records."""
        stats.dedup_waits = await self._read_dedup_waits(job_id)
        try:
            return await self._claim_records(pipeline, pipeline_name, job_id, *claim)
        except RecordsInFlight as busy:
            await self._wait_for_other_job(job_id, stats, busy)
        except DBAPIError as error:
            # Two jobs taking over abandoned claims can still meet in opposite orders, and
            # PostgreSQL ends one of them. Nothing was claimed: look again later.
            if getattr(error.orig, "sqlstate", None) != DEADLOCK:
                raise
            await self._wait_for_other_job(job_id, stats, RecordsInFlight(0, []))
        return None

    async def _read_dedup_waits(self, job_id: str) -> int:
        """How often this job already waited for another job's records (from its row).

        Only a count: unreadable, it starts over and the job goes on.
        """
        from sqlalchemy import select

        try:
            async with self._async_session() as db:
                saved: Any = (
                    await db.execute(select(Job.stats).where(Job.job_id == job_id))
                ).scalar_one_or_none()
        except Exception:
            logger.warning(
                "Could not read how often the job waited",
                exc_info=True,
                extra={"event": "dedup_waits_read_error"},
            )
            return 0
        if not isinstance(saved, dict):
            return 0
        return int(cast(Dict[str, Any], saved).get("dedup_waits") or 0)

    async def _wait_for_other_job(
        self, job_id: str, stats: JobStats, busy: RecordsInFlight
    ) -> None:
        """Put the job back in the queue: a job still running holds some of its records.

        It sent and claimed nothing. When it runs again the other job has ended (its records
        are dropped here as sent, or are this job's to send) or it waits again, a little
        longer each time. In an execution that ended meanwhile it ends ``cancelled``.
        """
        from sqlalchemy import delete, null, select, update

        delay = min(2.0**stats.dedup_waits, DEDUP_WAIT_MAX_SECONDS) * random.uniform(0.5, 1.0)
        stats.dedup_waits += 1
        stats.success = True
        stats.records_output = 0
        stats.end_time = time.time()

        async def write() -> Optional[str]:
            now = utc_now()
            async with self._async_session() as db:
                row = (
                    await db.execute(
                        select(Job.stats, Execution.state)
                        .join(Execution, Execution.execution_id == Job.execution_id)
                        .where(*self._owned(job_id, stats.claim_token))
                        # A /cancel waits for this commit, then finds the job pending.
                        .with_for_update(read=True, of=Execution)
                    )
                ).first()
                if row is None:
                    return None
                ended = row[1] in ExecutionState.TERMINAL
                # What earlier deliveries stored stays: this one sent nothing.
                saved: Dict[str, Any] = dict(row[0] or {})
                if stats.parked_sent is not None:
                    # Its plan is saved, so later deliveries do not fetch (or, transformed
                    # whole, transform) again: keep this one's figures, as a slice not sent.
                    unsent = {**stats.to_dict(), "success": False}
                    saved = {**saved, **merge_parked_stats(row[0], unsent), "success": True}
                values: Dict[str, Any] = {
                    "state": JobState.PENDING,
                    "attempts": 0,
                    "updated_at": now,
                    "next_attempt_at": utc_in(delay),
                    "stats": storable({**saved, "dedup_waits": stats.dedup_waits}),
                }
                if ended:
                    values.update(
                        state=JobState.CANCELLED,
                        completed_at=now,
                        next_attempt_at=None,
                        parked_records=null(),
                        parked_sent=None,
                    )
                    await db.execute(delete(JobRecordChunk).where(JobRecordChunk.job_id == job_id))
                result = await db.execute(
                    update(Job).where(*self._owned(job_id, stats.claim_token)).values(**values)
                )
                await db.commit()
                return values["state"] if getattr(result, "rowcount", 0) else None

        state = await self._retry_db_operation(write, "wait_for_other_job")
        if state is None:
            self._claim_lost(stats, None)
            return
        stats.outcome_saved = True
        if state == JobState.CANCELLED:
            stats.cancelled = True
            logger.info(
                "Execution ended while another job was sending some of the job's records; "
                "nothing was sent",
                extra={"event": "job_cancelled"},
            )
            return
        stats.dedup_waiting = True
        logger.info(
            "At least %d of the job's records are being sent by another job: waiting %.1fs for "
            "its outcome",
            busy.records,
            delay,
            extra={
                "event": "dedup_waiting",
                "records_in_flight": busy.records,
                "held_by": busy.job_ids[:5],
                "dedup_waits": stats.dedup_waits,
                "resume_in_seconds": round(delay, 3),
            },
        )

    async def _release_failed_optional(
        self,
        destination: Any,
        claimed_for: "ClaimedFor",
        claimed: List[bytes],
        job_id: str,
        sent: Set[bytes],
        stats: JobStats,
    ) -> None:
        """Give back the claims of the optional destinations that failed (or were not
        sent to as unhealthy): held, they made the next run drop those records as
        already written there, so a destination that recovered never got them. Not the
        claims in ``sent``: those records it did write before it failed."""
        released: List[bytes] = []
        for failed in getattr(destination, "failed_optional_destinations", []):
            held = claimed_for.pop(id(failed), {}).values()
            released.extend(h for h in held if h not in sent)
        if not released:
            return
        gone = set(released)
        claimed[:] = [h for h in claimed if h not in gone]
        await self._release_claims(released, job_id, claim_token=stats.claim_token)
        logger.info(
            "Gave back %d content-dedup claims of failed optional destinations",
            len(released),
            extra={"event": "dedup_optional_released", "claims": len(released)},
        )

    async def _release_claims(
        self,
        record_hashes: Sequence[bytes],
        job_id: str,
        sent: Collection[bytes] = (),
        *,
        claim_token: Optional[str],
    ) -> None:
        """Give back this job's content-dedup claims; a failure is logged, not raised.

        Those in ``sent`` (records a destination acknowledged before the job failed) stay
        held, under :func:`~reflowfy.execution.content_dedup.sent_holder`: a retry of the
        job, or another job, does not send them again.

        ``claim_token``: this delivery's hold on the job. When another delivery has the job
        since (this one stalled past its lease), the rest are that one's: the claims name the
        job, and given back, the next run sent again what it had sent.

        Left held, the claims make a re-run of this job drop its records as already
        written until CONTENT_DEDUP_RETENTION_HOURS purges them.
        """
        try:
            if sent:
                await keep_sent_hashes(self._async_session, list(sent), job_id)
                logger.info(
                    "%d records were sent before the job stopped; a retry leaves them out",
                    len(sent),
                    extra={"event": "dedup_sent_kept", "claims": len(sent)},
                )
            unsent = [h for h in record_hashes if h not in sent]
            if not await release_record_hashes(self._async_session, unsent, job_id, claim_token):
                logger.info(
                    "Kept %d content-dedup claims: another delivery has the job now",
                    len(unsent),
                    extra={"event": "dedup_claims_not_ours", "claims": len(unsent)},
                )
        except Exception:
            logger.warning(
                "Could not release %d content-dedup claims",
                len(record_hashes),
                exc_info=True,
                extra={"event": "dedup_release_failed"},
            )


class PreviousRetries(NamedTuple):
    """What earlier runs of a job left in its stats, and the database's time now."""

    retries: int
    history: List[Dict[str, str]]
    at: str  # naive UTC ISO time, from the database's clock like completed_at


def _history_entry(error: BaseException, at: Optional[str], stats: JobStats) -> Dict[str, str]:
    """One ``error_history`` entry: the error's type and short message, and when it
    failed (``at``, the database's UTC time). Without one (the read failed, or an entry
    from before ``at`` was kept) the entry has no ``at``: never this process's clock.
    ``trace_id``: that run's trace, when kept (the row's own is its last run's)."""
    stats.decide_trace()
    return {
        **describe_error(error),
        **({"at": at} if at is not None else {}),
        **({"trace_id": stats.trace_id} if stats.trace_id and stats.trace_kept else {}),
    }
