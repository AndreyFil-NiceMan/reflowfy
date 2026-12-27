"""Failed records (``FailedRecord``) whose retry was cancelled, or went well.

``/retry-failed-records`` puts them in a job of their own. When the run ends before that job
sent anything, nothing would ever run them: they wait again, as they did before the retry. The
manager (a cancel) and the worker (a job in hand as its run ended) write it with these. Once
their retry went well nobody needs their contents: ``forget_sent``.
"""

from typing import Any, Dict, cast

from sqlalchemy import ColumnElement, Delete, Update, delete, func, null, select, update
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution, FailedRecord, Job
from reflowfy.store.states import JobState

_JOBS_AT_ONCE = 100


def none_sent() -> ColumnElement[bool]:
    """A job no delivery of which is known to have sent a record. Not its ``parked_sent``: that
    position moves on over records other jobs had sent, and is 0 again once a job goes whole."""
    return func.coalesce(Job.processed_records, 0) == 0


def retry_jobs(execution_id: str) -> Any:
    """The ids of the run's jobs that run failed records again."""
    return select(FailedRecord.retry_job_id).where(
        FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.is_not(None)
    )


def drop_stored_by_retry(execution_id: str, cancelled_jobs: Any) -> Delete:
    """Deletes the records that ``cancelled_jobs`` set aside again, before ``wait_again`` gives
    back all they had: with both, a record would wait, and be sent, twice. They are there although
    the job sent nothing when it saved its plan first (``worker/parking.py``)."""
    return (
        delete(FailedRecord)
        .where(
            FailedRecord.execution_id == execution_id,
            FailedRecord.job_id.in_(cancelled_jobs),
            FailedRecord.job_id.in_(retry_jobs(execution_id)),
            FailedRecord.retry_job_id.is_(None),
        )
        .execution_options(synchronize_session=False)
    )


def wait_again(execution_id: str, cancelled_jobs: Any) -> Update:
    """Gives back the records that ``cancelled_jobs`` (ids, or a query of them) were to run
    again. Only for jobs that sent nothing: of the others, some would be sent twice."""
    return (
        update(FailedRecord)
        .where(
            FailedRecord.execution_id == execution_id,
            FailedRecord.retry_job_id.in_(cancelled_jobs),
        )
        .values(retry_job_id=None)
        .execution_options(synchronize_session=False)
    )


def add_waiting(execution_id: str, records: int) -> Update:
    """Counts ``records`` more that wait on their run."""
    return (
        update(Execution)
        .where(Execution.execution_id == execution_id)
        .values(records_failed=func.coalesce(Execution.records_failed, 0) + records)
        .execution_options(synchronize_session=False)
    )


def forget_sent(db: Session, execution_id: str) -> int:
    """Delete the contents of the run's failed records whose retry job went well, there and in
    that job; how many. The rows stay: they say which records failed, and why.

    One payload in memory at a time (up to 1 MiB of records), ``_JOBS_AT_ONCE`` in a commit.
    """
    went_well = (
        select(FailedRecord.retry_job_id)
        .join(Job, Job.job_id == FailedRecord.retry_job_id)
        .where(
            FailedRecord.execution_id == execution_id,
            FailedRecord.record.is_not(None),
            Job.state.in_(JobState.WENT_WELL),
        )
        .distinct()
        .limit(_JOBS_AT_ONCE)
    )
    forgotten = 0
    while job_ids := db.scalars(went_well).all():
        for job_id in job_ids:
            this_job = Job.job_id == job_id
            payload = cast(Dict[str, Any], db.scalar(select(Job.job_payload).where(this_job)))
            emptied: Dict[str, Any] = {
                **payload,
                "source": {**payload["source"], "config": {"records": []}},
            }
            db.execute(
                update(Job)
                .where(this_job)
                .values(job_payload=emptied)
                .execution_options(synchronize_session=False)
            )
        result = db.execute(
            update(FailedRecord)
            .where(
                FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.in_(job_ids)
            )
            .values(record=null())
            .execution_options(synchronize_session=False)
        )
        db.commit()
        forgotten += int(getattr(result, "rowcount", 0))
    return forgotten
