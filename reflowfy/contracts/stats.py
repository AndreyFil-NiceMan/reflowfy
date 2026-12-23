"""The manager's ``/stats`` answers the console reads."""

from typing import Dict, List, Optional

from reflowfy.contracts._base import Answer, Timestamp
from reflowfy.contracts.jobs import ErrorGroup


class HourBucket(Answer):
    """The jobs that finished in one hour, by outcome, and the records they fetched and
    sent (``job_history.hourly``)."""

    hour: str
    completed: int
    failed: int
    deduplicated: int
    records_in: int
    records_out: int


class Overview(Answer):
    """``GET /stats/overview``: counts across every pipeline; with ``since``, the hours from
    then on."""

    total_executions: int
    executions_by_state: Dict[str, int]
    total_jobs: int
    jobs_by_state: Dict[str, int]
    success_rate: float
    dlq: Dict[str, int]
    since: Timestamp = None
    hourly: Optional[List[HourBucket]] = None


class ErrorReport(Answer):
    """``GET /stats/errors``: failed jobs across executions, grouped by error type."""

    since: Timestamp
    total_failed_jobs: int
    groups: List[ErrorGroup]
