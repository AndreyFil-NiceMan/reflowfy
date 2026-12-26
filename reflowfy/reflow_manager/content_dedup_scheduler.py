"""Background sweeper that purges expired dedup claims (processed_records), ended
executions with their jobs, and what started them (pipeline_starts, DLQ jobs).

Mirrors pipeline_scheduler.py: a daemon thread polling at an interval.
Retention defaults to 24h; the same window bounds the rare case of a
worker that crashed between claiming a hash and finishing the send.
"""

import logging
import os
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, NamedTuple, Optional

from sqlalchemy import ColumnElement, delete, exists, func, literal, or_, select
from sqlalchemy.orm import Session

from reflowfy.store.db_clock import database_now
from reflowfy.store.models import (
    Base,
    DLQJob,
    DLQJobArchive,
    Execution,
    Job,
    PipelineStart,
    ProcessedRecord,
)
from reflowfy.store.states import DLQStatus, JobState, PipelineStartStatus
from reflowfy.observability import metrics
from reflowfy.reflow_manager import analytics_sync
from reflowfy.reflow_manager.database import SessionLocal
from reflowfy.reflow_manager.periodic import PeriodicTask

logger = logging.getLogger(__name__)

CONTENT_DEDUP_RETENTION_HOURS = int(os.getenv("CONTENT_DEDUP_RETENTION_HOURS", "24"))
# Default 24h; 0 = keep executions/jobs forever.
EXECUTION_RETENTION_HOURS = int(os.getenv("EXECUTION_RETENTION_HOURS", "24"))
# An execution with failed jobs is kept this long instead (default 7 days), so
# /executions/{id}/retry-failed still has its jobs to requeue; 0 = keep them forever.
FAILED_EXECUTION_RETENTION_HOURS = int(os.getenv("FAILED_EXECUTION_RETENTION_HOURS", "168"))
# Jobs the DLQ gave up on: the only trace of a run that never started, so kept longer.
# 0 = keep forever, as with EXECUTION_RETENTION_HOURS=0.
DLQ_ARCHIVE_RETENTION_HOURS = int(os.getenv("DLQ_ARCHIVE_RETENTION_HOURS", "720"))
CONTENT_DEDUP_SWEEP_INTERVAL = int(os.getenv("CONTENT_DEDUP_SWEEP_INTERVAL_SECONDS", "3600"))


# Rows per DELETE. A 4M-record run leaves 4M processed_records rows; one statement
# for all of them is one huge transaction and a burst of WAL and dead tuples.
PURGE_CHUNK_SIZE = int(os.getenv("CONTENT_DEDUP_PURGE_CHUNK_SIZE", "10000"))
EXECUTION_PURGE_BATCH_SIZE = 100
JOB_PURGE_BATCH_SIZE = 10000
# These rows can hold a whole push of records each.
START_PURGE_BATCH_SIZE = 1000


def _purge_in_chunks(db: Session, key: Any, chunk: int, *expired_when: Any) -> int:
    """Delete the rows matching ``expired_when``, ``chunk`` per transaction."""
    table = key.table
    total = 0
    while True:
        expired = select(key).where(*expired_when).limit(chunk)
        result = db.execute(delete(table).where(key.in_(expired)))
        db.commit()
        deleted = getattr(result, "rowcount", 0) or 0
        total += deleted
        if deleted < chunk:
            return total


def purge_expired_content(
    db: Session,
    retention_hours: int,
    now: Optional[datetime] = None,
    chunk_size: Optional[int] = None,
) -> int:
    """Delete dedup claims (processed_records) older than retention_hours, committing
    every ``chunk_size`` rows. Returns count."""
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff = now - timedelta(hours=retention_hours)
    chunk = chunk_size or PURGE_CHUNK_SIZE
    return _purge_in_chunks(
        db, ProcessedRecord.record_hash, chunk, ProcessedRecord.created_at < cutoff
    )


class Purged(NamedTuple):
    """What one retention sweep deleted."""

    executions: int
    with_failed_jobs: int  # of those, executions kept for the failed-run window
    pipeline_starts: int  # the start requests those executions' jobs made
    # Past their window but kept: a child-run request of theirs is still pending
    waiting_for_children: int = 0
    # Past their window but kept: part of their history is not in ClickHouse yet
    waiting_for_analytics: int = 0
    # Of the executions deleted, those whose history never reached ClickHouse (held
    # for the whole ``AnalyticsHold.max_hours``)
    history_dropped: int = 0


class AnalyticsHold(NamedTuple):
    """Keep an expired execution while ``unsynced`` is true for it, up to ``max_hours``
    past its window (0: do not keep it at all)."""

    unsynced: ColumnElement[bool]
    max_hours: int


def failed_window_hours(failed_retention_hours: int, retention_hours: int) -> int:
    """How long a finished run with a failed job is kept: ``failed_retention_hours``, never
    less than the others' window; 0 keeps it forever."""
    if failed_retention_hours <= 0:
        return 0
    return max(failed_retention_hours, retention_hours)


def _hours(window: int) -> str:
    return f"{window}h" if window > 0 else "forever"


def purge_expired_executions(
    db: Session,
    retention_hours: int,
    now: Optional[datetime] = None,
    failed_retention_hours: int = FAILED_EXECUTION_RETENTION_HOURS,
    hold: Optional[AnalyticsHold] = None,
) -> Purged:
    """Delete finished executions older than their window, with their jobs and the
    ``pipeline_starts`` rows they asked for, in bounded transactions: at most
    ``EXECUTION_PURGE_BATCH_SIZE`` runs and ``JOB_PURGE_BATCH_SIZE`` jobs each, on
    execution rows locked meanwhile.

    ``retention_hours`` 0 keeps every execution. One with a failed job is kept
    ``failed_retention_hours`` instead, so its retry stays possible, and never less
    than the others (0 keeps those forever). A run with a start request still
    ``pending`` is kept until the poller has started or failed it (within seconds):
    deleted now, the row would outlive its parent, and nothing would ever purge it.
    With ``hold`` (analytics on) one whose history is not in ClickHouse yet is kept too,
    for at most ``hold.max_hours`` past its window, then deleted all the same.
    """
    if retention_hours <= 0:
        return Purged(0, 0, 0)
    now = now or database_now(db)  # completed_at is stamped with the database's clock
    has_failed_job = exists().where(
        Job.execution_id == Execution.execution_id, Job.state == JobState.FAILED
    )
    # completed_at is only set on terminal executions, so running ones are never touched.
    windows = [(retention_hours, ~has_failed_job)]
    failed_hours = failed_window_hours(failed_retention_hours, retention_hours)
    if failed_hours:
        windows.append((failed_hours, has_failed_job))
    unsynced: ColumnElement[bool] = hold.unsynced if hold else literal(False)
    expired_clauses: list[ColumnElement[bool]] = []
    held_clauses: list[ColumnElement[bool]] = []
    for hours, which in windows:
        past = (Execution.completed_at < now - timedelta(hours=hours)) & which
        if hold and hold.max_hours:
            within_hold = Execution.completed_at >= now - timedelta(hours=hours + hold.max_hours)
            held_clauses.append(past & unsynced & within_hold)
            past = past & ~(unsynced & within_hold)
        expired_clauses.append(past)
    expired = or_(*expired_clauses)
    child_pending = exists().where(
        PipelineStart.parent_execution_id == Execution.execution_id,
        PipelineStart.status == PipelineStartStatus.PENDING,
    )
    batch = (
        select(Execution.execution_id, has_failed_job, unsynced)
        .where(expired, ~child_pending)
        .order_by(Execution.completed_at)
        .limit(EXECUTION_PURGE_BATCH_SIZE)
        .with_for_update(skip_locked=True)
    )
    waiting = _count(db, expired, child_pending)
    waiting_for_analytics = _count(db, or_(*held_clauses), ~child_pending) if held_clauses else 0
    executions = with_failed = starts = dropped = 0
    # What each run was when first read: its jobs may take several transactions, and
    # without its failed jobs it no longer looks like a failed run.
    seen: dict[str, tuple[bool, bool]] = {}
    while True:
        rows = db.execute(batch).all()
        if not rows:
            db.commit()
            return Purged(executions, with_failed, starts, waiting, waiting_for_analytics, dropped)
        for execution_id, failed, lost in rows:
            seen.setdefault(execution_id, (bool(failed), bool(lost)))
        ids = [row[0] for row in rows]
        jobs = select(Job.job_id).where(Job.execution_id.in_(ids)).limit(JOB_PURGE_BATCH_SIZE)
        if _delete(db, Job, Job.job_id.in_(jobs)) < JOB_PURGE_BATCH_SIZE:
            # No job is left: the runs go under the locks this transaction holds.
            starts += _delete(db, PipelineStart, PipelineStart.parent_execution_id.in_(ids))
            executions += _delete(db, Execution, Execution.execution_id.in_(ids))
            gone = [seen.pop(execution_id) for execution_id in ids]
            with_failed += sum(failed for failed, _ in gone)
            dropped += sum(lost for _, lost in gone)
        db.commit()


def _delete(db: Session, table: type[Base], where: ColumnElement[bool]) -> int:
    statement = delete(table).where(where).execution_options(synchronize_session=False)
    return getattr(db.execute(statement), "rowcount", 0) or 0


def _count(db: Session, *where: ColumnElement[bool]) -> int:
    return int(db.execute(select(func.count()).select_from(Execution).where(*where)).scalar_one())


def purge_expired_starts(
    db: Session,
    retention_hours: int,
    archive_retention_hours: int = DLQ_ARCHIVE_RETENTION_HOURS,
    now: Optional[datetime] = None,
) -> Dict[str, int]:
    """Purge what started runs, once settled for ``retention_hours``: ``pipeline_starts``
    rows and DLQ jobs. Those the DLQ gave up on go after ``archive_retention_hours``.
    Returns the rows deleted per table (tables with none left out).

    A start still pending is never deleted, nor one whose parent execution is still there:
    the parent's stats list it, and its key stops the child from being started twice.
    """
    if retention_hours <= 0:
        return {}
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff = now - timedelta(hours=retention_hours)
    purged = {
        "pipeline_starts": _purge_in_chunks(
            db,
            PipelineStart.execution_id,
            START_PURGE_BATCH_SIZE,
            PipelineStart.status != PipelineStartStatus.PENDING,
            PipelineStart.created_at < cutoff,
            ~exists().where(Execution.execution_id == PipelineStart.parent_execution_id),
        ),
        "dlq_jobs": _purge_in_chunks(
            db,
            DLQJob.id,
            START_PURGE_BATCH_SIZE,
            DLQJob.status != DLQStatus.PENDING,
            DLQJob.updated_at < cutoff,
        ),
    }
    if archive_retention_hours > 0:
        purged["dlq_jobs_archive"] = _purge_in_chunks(
            db,
            DLQJobArchive.id,
            START_PURGE_BATCH_SIZE,
            DLQJobArchive.archived_at < now - timedelta(hours=archive_retention_hours),
        )
    return {table: rows for table, rows in purged.items() if rows}


class ContentDedupScheduler(PeriodicTask):
    """Daemon thread that periodically purges expired content hashes."""

    label = "Content Dedup Sweeper"
    error_event = "sweeper_error"

    def __init__(
        self,
        retention_hours: int = CONTENT_DEDUP_RETENTION_HOURS,
        sweep_interval: int = CONTENT_DEDUP_SWEEP_INTERVAL,
        execution_retention_hours: int = EXECUTION_RETENTION_HOURS,
        failed_execution_retention_hours: int = FAILED_EXECUTION_RETENTION_HOURS,
    ):
        super().__init__()
        self.execution_retention_hours = execution_retention_hours
        self.failed_execution_retention_hours = failed_execution_retention_hours
        self.retention_hours = retention_hours
        self.sweep_interval = sweep_interval

    @property
    def interval_seconds(self) -> float:
        return self.sweep_interval

    def _log_started(self) -> None:
        logger.info(
            "Content Dedup Sweeper started (every %ss, retain %sh; executions %s, "
            "with failed jobs %s)",
            self.sweep_interval,
            self.retention_hours,
            _hours(self.execution_retention_hours),
            _hours(self._failed_window()),
            extra={
                "event": "sweeper_start",
                "sweep_interval_s": self.sweep_interval,
                "execution_retention_hours": self.execution_retention_hours,
                "failed_execution_retention_hours": self.failed_execution_retention_hours,
            },
        )

    def _failed_window(self) -> int:
        return failed_window_hours(
            self.failed_execution_retention_hours, self.execution_retention_hours
        )

    def tick(self) -> None:
        db = SessionLocal()
        try:
            deleted = purge_expired_content(db, self.retention_hours)
            purged = purge_expired_executions(
                db,
                self.execution_retention_hours,
                failed_retention_hours=self.failed_execution_retention_hours,
                hold=_analytics_hold(db),
            )
            starts = purge_expired_starts(db, self.execution_retention_hours)
            if deleted:
                logger.info(
                    "Content Dedup Sweeper purged %d expired hash(es)",
                    deleted,
                    extra={"event": "dedup_hashes_purged", "hashes_purged": deleted},
                )
            if purged.executions:
                logger.info(
                    "Retention sweeper purged %d execution(s) with their jobs (%d with "
                    "failed jobs, kept %s; the others %s) and %d child-run request(s)",
                    purged.executions,
                    purged.with_failed_jobs,
                    _hours(self._failed_window()),
                    _hours(self.execution_retention_hours),
                    purged.pipeline_starts,
                    extra={
                        "event": "executions_purged",
                        "executions_purged": purged.executions,
                        "failed_executions_purged": purged.with_failed_jobs,
                        "pipeline_starts_purged": purged.pipeline_starts,
                    },
                )
            if purged.waiting_for_children:
                # Seconds while the poller runs; a count that stays means it does not.
                logger.info(
                    "Retention sweeper kept %d expired execution(s): a child-run request "
                    "of theirs is still pending",
                    purged.waiting_for_children,
                    extra={
                        "event": "executions_kept_for_child_runs",
                        "executions_kept": purged.waiting_for_children,
                    },
                )
            _log_analytics_hold(purged)
            if starts:
                logger.info(
                    "Retention sweeper purged settled run requests: %s",
                    ", ".join(f"{rows} {table}" for table, rows in starts.items()),
                    extra={"event": "run_requests_purged", "rows_purged": sum(starts.values())},
                )
        except Exception:
            db.rollback()
            raise  # logged as sweeper_error by the loop
        finally:
            db.close()


def _analytics_hold(db: Session) -> Optional[AnalyticsHold]:
    """With the history sync running, keep what it has not copied yet."""
    sync = analytics_sync.current()
    if sync is None:
        return None
    return AnalyticsHold(analytics_sync.unsynced_execution(db), sync.settings.max_hold_hours)


def _log_analytics_hold(purged: Purged) -> None:
    if purged.waiting_for_analytics:
        logger.info(
            "Retention sweeper kept %d expired execution(s): their history is not in "
            "ClickHouse yet",
            purged.waiting_for_analytics,
            extra={
                "event": "retention_waiting_for_analytics",
                "executions_kept": purged.waiting_for_analytics,
            },
        )
    if purged.history_dropped:
        logger.warning(
            "Retention sweeper deleted %d execution(s) whose history never reached "
            "ClickHouse (held for ANALYTICS_MAX_HOLD_HOURS)",
            purged.history_dropped,
            extra={
                "event": "analytics_history_dropped",
                "executions_dropped": purged.history_dropped,
            },
        )
        metrics.analytics_rows_dropped_total.labels(stream=analytics_sync.EXECUTIONS).inc(
            purged.history_dropped
        )


_sweeper: Optional[ContentDedupScheduler] = None


def init_content_dedup_scheduler() -> ContentDedupScheduler:
    global _sweeper
    _sweeper = ContentDedupScheduler()
    _sweeper.start()
    return _sweeper


def stop_content_dedup_scheduler() -> None:
    global _sweeper
    if _sweeper:
        _sweeper.stop()
        _sweeper = None
