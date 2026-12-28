"""The records a run's jobs set aside (``on_error="keep"``): listing them, running them again."""

import logging
import uuid
from itertools import groupby
from typing import Any, Dict, List, NamedTuple, cast

from sqlalchemy import func, insert, select, update
from sqlalchemy.orm import Session, undefer

from reflowfy.core.literal import literal
from reflowfy.factories import SourceFactory
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.sources.static import StaticSource
from reflowfy.store.failed_rows import none_sent, retry_jobs
from reflowfy.store.idle import Retry
from reflowfy.store.job_row import queued
from reflowfy.store.models import Execution, FailedRecord, Job
from reflowfy.store.states import JobState

logger = logging.getLogger(__name__)

#: Records one retry takes; a run with more is asked again.
MAX_RETRIED = 1000
_READ_AT_ONCE = 100


class Retried(NamedTuple):
    requeued: int
    left: int
    """Failed records still waiting."""
    reopened: bool
    """The run had ended: it needs a new loop."""
    held: int
    """Of those left, the ones that failed again in a retry that has not sent anything yet. That
    job runs first: cancelled, it gives back all it had, these included."""


def failed_records(db: Session, execution_id: str, limit: int, offset: int) -> List[Dict[str, Any]]:
    """A page of the run's failed records without their contents: those waiting first."""
    rows = db.execute(
        select(FailedRecord, Job.state)
        .outerjoin(Job, Job.job_id == FailedRecord.retry_job_id)
        .where(FailedRecord.execution_id == execution_id)
        .order_by(
            FailedRecord.retry_job_id.isnot(None),
            FailedRecord.created_at,
            FailedRecord.job_id,
            FailedRecord.position,
        )
        .limit(limit)
        .offset(offset)
    )
    return [{**public_row(row), "retry_state": state} for row, state in rows]


def retry_failed_records(db: Session, execution_id: str) -> Retried:
    """Put the run's failed records in new jobs and open the run again, in one commit.

    A new job is a copy of the one that failed on them, with those records for its source: it
    runs every step on them, with that job's params.
    """
    jobs = JobManager(db)
    jobs.lock_execution(execution_id)  # so no two retries take the same records
    all_waiting = (FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.is_(None))
    unsent = select(Job.job_id).where(
        Job.job_id.in_(retry_jobs(execution_id)),
        Job.state.not_in((*JobState.WENT_WELL, JobState.CANCELLED)),
        none_sent(),
    )
    held = db.scalars(
        select(Job.state)
        .join(FailedRecord, FailedRecord.job_id == Job.job_id)
        .where(*all_waiting, Job.job_id.in_(unsent))
    ).all()
    waiting = (*all_waiting, FailedRecord.job_id.not_in(unsent))
    total = db.scalar(select(func.count()).select_from(FailedRecord).where(*waiting)) or 0
    requeued = new_jobs = 0
    while requeued < min(total, MAX_RETRIED):
        rows = db.scalars(
            select(FailedRecord)
            .options(undefer(FailedRecord.record))
            .where(*waiting)
            .order_by(FailedRecord.job_id, FailedRecord.position)
            .limit(_READ_AT_ONCE)
        ).all()
        for job_id, failed in groupby(rows, key=lambda row: row.job_id):
            _new_job(db, job_id, list(failed))
            new_jobs += 1
        requeued += len(rows)
        for row in rows:
            db.expunge(row)  # its record is in the new job
    if requeued:
        db.execute(
            update(Execution)
            .where(Execution.execution_id == execution_id)
            .values(
                total_jobs=Execution.total_jobs + new_jobs,
                records_failed=Execution.records_failed - requeued,
            )
        )
    # A held job no worker finishes any more (it died) runs again only in an open run.
    unfinished = any(state != JobState.FAILED for state in held)
    retry = Retry(records=requeued, new_jobs=new_jobs)
    reopened = (requeued > 0 or unfinished) and ExecutionManager(db).reopen_execution(
        execution_id, retry
    ) is not None
    db.commit()
    if requeued:
        logger.info(
            "Running %d failed record(s) again in %d new job(s)",
            requeued,
            new_jobs,
            extra={
                "event": "failed_records_requeued",
                "execution_id": execution_id,
                "records": requeued,
                "jobs": new_jobs,
            },
        )
    if held:
        logger.info(
            "%d failed record(s) not run again: the retry they failed in has not sent anything yet%s",
            len(held),
            "; the run is open again so that it can finish" if reopened and not requeued else "",
            extra={
                "event": "failed_records_held",
                "execution_id": execution_id,
                "records": len(held),
                "reopened": reopened,
            },
        )
    return Retried(requeued, total - requeued + len(held), reopened, len(held))


def _new_job(db: Session, job_id: str, failed: List[FailedRecord]) -> None:
    payload, batch_number = db.execute(
        select(Job.job_payload, Job.batch_number).where(Job.job_id == job_id)
    ).one()
    original = cast(Dict[str, Any], payload)
    new_id = str(uuid.uuid4())
    source = StaticSource(literal([row.record for row in failed]))
    db.execute(
        insert(Job).values(
            job_id=new_id,
            execution_id=failed[0].execution_id,
            batch_number=batch_number,
            job_payload={
                **original,
                "job_id": new_id,
                "source": SourceFactory.serialize(source, pipeline_name=original["pipeline_name"]),
            },
            **queued(),
        )
    )
    db.execute(
        update(FailedRecord)
        .where(
            FailedRecord.job_id == job_id,
            FailedRecord.position.in_([row.position for row in failed]),
        )
        .values(retry_job_id=new_id)
        .execution_options(synchronize_session=False)
    )
