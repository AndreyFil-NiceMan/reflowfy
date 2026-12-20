"""Background sweeper that purges expired dedup claims (processed_records).

Mirrors pipeline_scheduler.py: a daemon thread polling at an interval.
Retention defaults to 24h; the same window bounds the rare case of a
worker that crashed between claiming a hash and finishing the send.
"""

import logging
import os
from datetime import datetime, timezone, timedelta
from typing import Any, NamedTuple, Optional

from sqlalchemy import delete, exists, func, or_, select
from sqlalchemy.orm import Session

from reflowfy.store.db_clock import database_now
from reflowfy.store.models import Execution, Job, PipelineStart, ProcessedRecord
from reflowfy.store.states import JobState, PipelineStartStatus
from reflowfy.reflow_manager.database import SessionLocal
from reflowfy.reflow_manager.periodic import PeriodicTask

logger = logging.getLogger(__name__)

CONTENT_DEDUP_RETENTION_HOURS = int(os.getenv("CONTENT_DEDUP_RETENTION_HOURS", "24"))
# Default 24h; 0 = keep executions/jobs forever.
EXECUTION_RETENTION_HOURS = int(os.getenv("EXECUTION_RETENTION_HOURS", "24"))
# An execution with failed jobs is kept this long instead (default 7 days), so
# /executions/{id}/retry-failed still has its jobs to requeue; 0 = keep them forever.
FAILED_EXECUTION_RETENTION_HOURS = int(os.getenv("FAILED_EXECUTION_RETENTION_HOURS", "168"))
CONTENT_DEDUP_SWEEP_INTERVAL = int(os.getenv("CONTENT_DEDUP_SWEEP_INTERVAL_SECONDS", "3600"))


# Rows per DELETE. A 4M-record run leaves 4M processed_records rows; one statement
# for all of them is one huge transaction and a burst of WAL and dead tuples.
PURGE_CHUNK_SIZE = int(os.getenv("CONTENT_DEDUP_PURGE_CHUNK_SIZE", "10000"))


def _purge_in_chunks(db: Session, key: Any, created_at: Any, cutoff: datetime, chunk: int) -> int:
    table = key.table
    total = 0
    while True:
        expired = select(key).where(created_at < cutoff).limit(chunk)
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
        db, ProcessedRecord.record_hash, ProcessedRecord.created_at, cutoff, chunk
    )


class Purged(NamedTuple):
    """What one retention sweep deleted."""

    executions: int
    with_failed_jobs: int  # of those, executions kept for the failed-run window
    pipeline_starts: int  # the start requests those executions' jobs made
    # Past their window but kept: a child-run request of theirs is still pending
    waiting_for_children: int = 0


# Executions per DELETE round (their ids are read first, then their rows deleted).
EXECUTION_PURGE_CHUNK = 1000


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
    chunk: int = EXECUTION_PURGE_CHUNK,
) -> Purged:
    """Delete finished executions older than their window, with their jobs and the
    ``pipeline_starts`` rows they asked for, committing every ``chunk`` executions.

    ``retention_hours`` 0 keeps every execution. One with a failed job is kept
    ``failed_retention_hours`` instead, so its retry stays possible, and never less
    than the others (0 keeps those forever). A run with a start request still
    ``pending`` is kept until the poller has started or failed it (within seconds):
    deleted now, the row would outlive its parent, and nothing would ever purge it.
    """
    if retention_hours <= 0:
        return Purged(0, 0, 0)
    now = now or database_now(db)  # completed_at is stamped with the database's clock
    has_failed_job = exists().where(
        Job.execution_id == Execution.execution_id, Job.state == JobState.FAILED
    )
    # completed_at is only set on terminal executions, so running ones are never touched.
    windows = [(Execution.completed_at < now - timedelta(hours=retention_hours)) & ~has_failed_job]
    failed_hours = failed_window_hours(failed_retention_hours, retention_hours)
    if failed_hours:
        windows.append(
            (Execution.completed_at < now - timedelta(hours=failed_hours)) & has_failed_job
        )
    child_pending = exists().where(
        PipelineStart.parent_execution_id == Execution.execution_id,
        PipelineStart.status == PipelineStartStatus.PENDING,
    )
    expired_query = select(Execution.execution_id, has_failed_job).where(
        or_(*windows), ~child_pending
    )
    waiting = int(
        db.execute(
            select(func.count()).select_from(Execution).where(or_(*windows), child_pending)
        ).scalar_one()
    )
    executions = with_failed = starts = 0
    while True:
        expired = db.execute(expired_query.limit(chunk)).all()
        if not expired:
            return Purged(executions, with_failed, starts, waiting)
        ids = [row[0] for row in expired]
        deleted_starts = db.execute(
            delete(PipelineStart).where(PipelineStart.parent_execution_id.in_(ids))
        )
        db.execute(delete(Job).where(Job.execution_id.in_(ids)))
        deleted = db.execute(delete(Execution).where(Execution.execution_id.in_(ids)))
        db.commit()
        executions += getattr(deleted, "rowcount", 0) or 0
        with_failed += sum(1 for row in expired if row[1])
        starts += getattr(deleted_starts, "rowcount", 0) or 0
        if len(expired) < chunk:
            return Purged(executions, with_failed, starts, waiting)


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
            )
            db.commit()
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
        except Exception:
            db.rollback()
            raise  # logged as sweeper_error by the loop
        finally:
            db.close()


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
