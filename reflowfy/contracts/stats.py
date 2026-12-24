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
    until: Timestamp = None
    total_failed_jobs: int
    groups: List[ErrorGroup]


class FinishedJobs(Answer):
    """Jobs that finished, by outcome, and the records they sent."""

    completed: int
    failed: int
    deduplicated: int
    records_out: int


class TimelineBucket(FinishedJobs):
    #: Where the bucket starts.
    at: str


class PipelineFinished(FinishedJobs):
    pipeline: str


class JobsTimeline(Answer):
    """``GET /stats/timeline``: the jobs that finished in a range (``job_history.timeline``)."""

    since: str
    until: str
    step_seconds: int
    total: FinishedJobs
    #: The range as long just before this one.
    before: FinishedJobs
    buckets: List[TimelineBucket]
    pipelines: List[PipelineFinished]
