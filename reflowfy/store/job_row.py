"""What a ``jobs`` row holds once its job is queued again, or is over with its saved plan.

The worker (a park, a retry, a wait for another job, a paused run) and the manager
(``/retry-failed``) write the same rules from their own statements.
"""

from typing import Any, Dict

from sqlalchemy import Delete, delete, null

from reflowfy.store.db_clock import utc_in, utc_now
from reflowfy.store.models import JobRecordChunk
from reflowfy.store.states import JobState


def queued(after_seconds: float = 0.0) -> Dict[str, Any]:
    """The columns of a job sent again ``after_seconds`` from now.

    ``next_attempt_at`` is never NULL, not even for "at once": the drive loop marks its sends
    dispatched in groups, after the send, and takes a pending job without one for the job it
    sent earlier. Marked so, a job nothing has sent waits out the dispatch lease (an hour).
    """
    return {
        "state": JobState.PENDING,
        "completed_at": None,
        "next_attempt_at": utc_in(after_seconds),
        "updated_at": utc_now(),
    }


def without_plan() -> Dict[str, Any]:
    """The columns of a parked job that is over: its saved records are not needed any more.
    Its chunks go in the same transaction (:func:`drop_chunks`)."""
    return {"parked_records": null(), "parked_sent": None}


def drop_chunks(job_id: str) -> Delete:
    """Deletes a job's records saved in chunks."""
    return delete(JobRecordChunk).where(JobRecordChunk.job_id == job_id)
