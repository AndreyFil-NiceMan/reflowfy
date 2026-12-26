"""Failed records (``FailedRecord``) whose retry was cancelled.

``/retry-failed-records`` puts them in a job of their own. When the run ends before that job
sent anything, nothing would ever run them: they wait again, as they did before the retry. The
manager (a cancel) and the worker (a job in hand as its run ended) write it with these.
"""

from typing import Any

from sqlalchemy import Update, func, update

from reflowfy.store.models import Execution, FailedRecord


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
