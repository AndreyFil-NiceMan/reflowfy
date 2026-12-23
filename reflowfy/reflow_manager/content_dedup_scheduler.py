"""Background sweeper that purges expired dedup claims (processed_records), ended
executions with their jobs, and what started them (pipeline_starts, DLQ jobs).

Mirrors pipeline_scheduler.py: a daemon thread polling at an interval.
Retention defaults to 24h; the same window bounds the rare case of a
worker that crashed between claiming a hash and finishing the send.
"""

import logging
import os
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, Optional

from sqlalchemy import delete, exists, select
from sqlalchemy.orm import Session

from reflowfy.store.models import (
    DLQJob,
    DLQJobArchive,
    Execution,
    Job,
    PipelineStart,
    ProcessedRecord,
)
from reflowfy.store.states import DLQStatus, PipelineStartStatus
from reflowfy.reflow_manager.database import SessionLocal
from reflowfy.reflow_manager.periodic import PeriodicTask

logger = logging.getLogger(__name__)

CONTENT_DEDUP_RETENTION_HOURS = int(os.getenv("CONTENT_DEDUP_RETENTION_HOURS", "24"))
# Default 24h; 0 = keep executions/jobs forever.
EXECUTION_RETENTION_HOURS = int(os.getenv("EXECUTION_RETENTION_HOURS", "24"))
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


def purge_expired_executions(
    db: Session, retention_hours: int, now: Optional[datetime] = None
) -> int:
    """Purge expired executions and their jobs in bounded transactions."""
    if retention_hours <= 0:
        return 0
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    # completed_at is only set on terminal executions, so running ones are never touched.
    expired = (
        select(Execution.execution_id)
        .where(Execution.completed_at < now - timedelta(hours=retention_hours))
        .order_by(Execution.completed_at)
        .limit(EXECUTION_PURGE_BATCH_SIZE)
        .with_for_update(skip_locked=True)
    )
    total = 0
    while True:
        execution_ids = db.scalars(expired).all()
        if not execution_ids:
            db.commit()
            return total

        jobs = (
            select(Job.job_id)
            .where(Job.execution_id.in_(execution_ids))
            .limit(JOB_PURGE_BATCH_SIZE)
        )
        result = db.execute(
            delete(Job).execution_options(synchronize_session=False).where(Job.job_id.in_(jobs))
        )
        if getattr(result, "rowcount", 0) < JOB_PURGE_BATCH_SIZE:
            # Keep the parent locks through the final job and execution deletes.
            result = db.execute(
                delete(Execution)
                .execution_options(synchronize_session=False)
                .where(Execution.execution_id.in_(execution_ids))
            )
            total += getattr(result, "rowcount", 0)
        db.commit()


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
    ):
        super().__init__()
        self.execution_retention_hours = execution_retention_hours
        self.retention_hours = retention_hours
        self.sweep_interval = sweep_interval

    @property
    def interval_seconds(self) -> float:
        return self.sweep_interval

    def _log_started(self) -> None:
        logger.info(
            "Content Dedup Sweeper started (every %ss, retain %sh)",
            self.sweep_interval,
            self.retention_hours,
            extra={"event": "sweeper_start", "sweep_interval_s": self.sweep_interval},
        )

    def tick(self) -> None:
        db = SessionLocal()
        try:
            deleted = purge_expired_content(db, self.retention_hours)
            executions = purge_expired_executions(db, self.execution_retention_hours)
            starts = purge_expired_starts(db, self.execution_retention_hours)
            if deleted:
                logger.info(
                    "Content Dedup Sweeper purged %d expired hash(es)",
                    deleted,
                    extra={"event": "dedup_hashes_purged", "hashes_purged": deleted},
                )
            if executions:
                logger.info(
                    "Retention sweeper purged %d execution(s) older than %dh with their jobs",
                    executions,
                    self.execution_retention_hours,
                    extra={"event": "executions_purged", "executions_purged": executions},
                )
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
