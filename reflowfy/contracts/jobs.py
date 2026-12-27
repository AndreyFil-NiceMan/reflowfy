"""Jobs and their failures as the manager's routes answer them."""

from typing import Dict, List, Optional

from pydantic import Field

from reflowfy.contracts._base import Answer, Json, Timestamp, one_of
from reflowfy.store.states import JobState


class StepStats(Answer):
    """What one step did in a job (``worker.job_stats.step_entry``): counts and time."""

    name: str
    # Stored JSON: what the worker that ran the job wrote (sync, async, per_record, skipped,
    # route, validate today).
    mode: str = Field(description="How the step ran (AppliedStep.mode)")
    records_in: int
    records_out: int
    duration_ms: float
    concurrency: Optional[int] = None
    skip_reasons: Optional[Dict[str, int]] = None
    #: Records it failed on and set aside (``on_error="keep"``).
    records_failed: Optional[int] = None


class TimelineStep(Answer):
    """One step of a job's last run (``core.spans.record_timeline``), from the fetch to the
    send, as a trace names it (``source.fetch``, ``transform <name>``, ``destination.send``)."""

    step: str
    start_ms: float = Field(description="Milliseconds from the start of the run")
    #: Until the run was given up, for a step that never returned (JOB_TIMEOUT_SECONDS).
    duration_ms: float
    #: As in ``steps``; ``skipped``: should_apply_transformation declined it, it did not run.
    mode: Optional[str] = None
    records_in: Optional[int] = None
    records_out: Optional[int] = None
    failed: Optional[bool] = None


class ErrorHistoryEntry(Answer):
    """One earlier failure of a job that ``job_retry`` retried."""

    type: str
    message: str
    at: Timestamp = None
    #: That run's trace, when it was kept.
    trace_id: Optional[str] = None


class StartedPipeline(Answer):
    """The runs a job asked for of one target, and their records."""

    runs: int
    records: int


class JobStats(Answer):
    """A job's ``stats`` (``worker.job_stats.JobStats``): every key is optional, since a job
    that has not finished, or one from an older worker, has fewer."""

    records_input: Optional[int] = None
    records_output: Optional[int] = None
    records_skipped: Optional[int] = None
    records_deduplicated: Optional[int] = None
    record_skip_reasons: Optional[Dict[str, int]] = None
    #: Set aside by a step with ``on_error="keep"``; the job sent the others.
    records_failed: Optional[int] = None
    duration_seconds: Optional[float] = None
    transformation_times: Optional[Dict[str, float]] = None
    steps: Optional[List[StepStats]] = None
    timeline: Optional[List[TimelineStep]] = None
    step_retries: Optional[Dict[str, int]] = None
    retry_count: Optional[int] = None
    error_history: Optional[List[ErrorHistoryEntry]] = None
    retry_scheduled: Optional[bool] = None
    retry_in_seconds: Optional[float] = None
    skip_reason: Optional[str] = None
    error_type: Optional[str] = None
    started_pipelines: Optional[Dict[str, StartedPipeline]] = None
    destinations: Optional[int] = None
    destinations_failed_optional: Optional[int] = None
    destination_type: Optional[str] = None
    #: Seconds.
    destination_write_time: Optional[float] = None
    #: Only while the job is parked by its record rate: its records still to send.
    records_left: Optional[int] = None
    #: The last run's trace (with tracing on), whether or not it was kept.
    trace_id: Optional[str] = None


class JobRow(Answer):
    """A job row (``Job.to_dict``, redacted). With ``compact=true`` every list in the payload
    past 20 items is cut, and ``job_payload._truncated`` names the cut lists and their
    lengths."""

    job_id: str
    execution_id: str
    job_payload: Json
    state: str = one_of(JobState.ALL, "The job's state (store.states.JobState)")
    batch_number: Optional[int]
    attempts: int
    next_attempt_at: Timestamp = None
    processed_records: Optional[int] = None
    #: How many of its records a job parked by its record rate has sent (None: never parked).
    parked_sent: Optional[int] = None
    error_message: Optional[str] = None
    error_traceback: Optional[str] = None
    stats: Optional[JobStats] = None
    created_at: Timestamp
    updated_at: Timestamp
    dispatched_at: Timestamp = None
    completed_at: Timestamp = None


class JobCounts(Answer):
    """``GET /executions/{id}/jobs/counts``: ``total`` is how many jobs the list holds with the
    filters asked for; the rest, how many each choice of a filter would show with the others
    kept."""

    total: int
    states: Dict[str, int]
    # "": failed jobs without a type.
    error_types: Dict[str, int]


class ErrorGroup(Answer):
    """Failed jobs of one error type (``job_history.error_groups``), the largest first."""

    # None: jobs with no type stored (failed by the lease sweep, or from an older worker).
    error_type: Optional[str]
    count: int
    executions: int
    pipelines: List[str]
    first_failed_at: Timestamp
    last_failed_at: Timestamp
    sample_job_id: str
    sample_execution_id: Optional[str]
    sample_error_message: Optional[str]
    #: With ``parts``: the failed jobs in each equal part of the range, oldest first.
    over_time: List[int] = []


class FailedJob(Answer):
    """One failed job of ``GET /executions/{id}/errors`` without ``group``."""

    job_id: str
    batch_number: Optional[int]
    error_message: Optional[str]
    error_traceback: Optional[str]
    failed_at: Timestamp


class FailedRecord(Answer):
    """One record that ``on_error="keep"`` set aside, without its contents
    (``store.models.FailedRecord``)."""

    job_id: str
    #: Its place among the records its job fetched, from 0.
    position: int
    #: What the pipeline's ``record_key`` calls it (``order_id 123``).
    record_key: Optional[str]
    transformation: str
    error_type: str
    error_message: str
    created_at: Timestamp
    #: The job that ran it again (None: it still waits).
    retry_job_id: Optional[str]
    #: That job's state: it may wait, or have failed or been cancelled.
    retry_state: Optional[str] = None


class FailedJobPage(Answer):
    """``GET /executions/{id}/errors/page``."""

    items: List[FailedJob]
    next_cursor: Optional[str]  # None on the last page
