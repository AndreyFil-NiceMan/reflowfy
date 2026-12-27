"""Failed records (``FailedRecord``) whose retry was cancelled, or went well.

``/retry-failed-records`` puts them in a job of their own. When the run ends before that job
sent anything, nothing would ever run them: they wait again, as they did before the retry. The
manager (a cancel) and the worker (a job in hand as its run ended) write it with these. Once their retry went well nobody needs their
contents: ``forget_sent``.
"""

from typing import Any, Dict, cast

from sqlalchemy import Update, func, null, select, update
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution, FailedRecord, Job
from reflowfy.store.states import JobState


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
    """Delete the contents of the run's failed records whose retry job completed, there and in
    that job; how many. The rows stay: they say which records failed, and why.

    One job and one commit at a time: a job's records are at most 1 MiB, a run's are not.
    """
    completed = (
        select(FailedRecord.retry_job_id)
        .join(Job, Job.job_id == FailedRecord.retry_job_id)
        .where(
            FailedRecord.execution_id == execution_id,
            FailedRecord.record.is_not(None),
            Job.state == JobState.COMPLETED,
        )
        .distinct()
    )
    forgotten = 0
    for job_id in db.scalars(completed).all():
        payload = cast(
            Dict[str, Any], db.scalar(select(Job.job_payload).where(Job.job_id == job_id))
        )
        emptied: Dict[str, Any] = {
            **payload,
            "source": {**payload["source"], "config": {"records": []}},
        }
        db.execute(
            update(Job)
            .where(Job.job_id == job_id)
            .values(job_payload=emptied)
            .execution_options(synchronize_session=False)
        )
        result = db.execute(
            update(FailedRecord)
            .where(FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id == job_id)
            .values(record=null())
            .execution_options(synchronize_session=False)
        )
        db.commit()
        forgotten += int(getattr(result, "rowcount", 0))
    return forgotten
