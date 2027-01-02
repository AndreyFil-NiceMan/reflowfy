"""The manager's ``/analytics/*`` answers: run history read from ClickHouse
(``reflowfy/analytics/queries.py``), merged with Postgres for what is still running.

Times are ISO 8601 in UTC. **Failed jobs** are those whose latest outcome is ``failed``.
**Failures** are more, and what they are depends on the answer:

- of an error type or of one run: every failed attempt, the ones ``job_retry`` ran again
  too, once the job ended. By error type, the last five of a job each time it ended: no
  more of its errors are kept. Its ``failed_jobs`` are counted as the ``jobs`` below.
- beside a number of ``jobs`` (the overview, the pipelines, a time series): the ones of
  those jobs that ended failed. A job is one, by its latest ending and at the time of it,
  as Postgres counts it: one that failed, was retried with ``/retry-failed`` and then
  succeeded is one job and no failure, in the range it succeeded in. One open again counts
  by its ending before until it ends. Durations are of every ending.
"""

from typing import Dict, List, Optional

from reflowfy.contracts._base import Answer, Timestamp, one_of
from reflowfy.contracts.executions import IdlePeriod
from reflowfy.store.states import ExecutionState

#: Where a row of a merged list came from: Postgres (still running, or ended but not
#: copied yet) or ClickHouse.
ROW_SOURCES = ("live", "history")


class TimeWindow(Answer):
    """The range an answer covers: ``from`` inclusive, ``to`` exclusive."""

    start: str
    end: str


class HourOutcomes(Answer):
    """Jobs that finished in one hour, by outcome, and the records they sent."""

    hour: str
    jobs: Dict[str, int]
    records_out: int


class PipelineFailures(Answer):
    pipeline: str
    failures: int


class AnalyticsOverview(Answer):
    """``GET /analytics/overview``: every pipeline's jobs over the range."""

    window: TimeWindow
    jobs: int
    jobs_by_outcome: Dict[str, int]
    records_out: int
    #: Those of ``jobs`` that ended failed.
    failures: int
    success_rate: Optional[float]
    top_failing: List[PipelineFailures]
    hourly: List[HourOutcomes]


class DayCount(Answer):
    day: str
    jobs: int


class PipelineHistory(Answer):
    """One pipeline's runs over the range."""

    pipeline: str
    runs: int
    runs_by_state: Dict[str, int]
    success_rate: Optional[float]
    records_in: int
    records_out: int
    jobs: int
    job_p50_ms: Optional[float]
    job_p95_ms: Optional[float]
    #: Those of ``jobs`` that ended failed.
    failures: int
    last_run_at: Timestamp
    last_state: Optional[str]
    daily_jobs: List[DayCount]


class PipelineHistoryList(Answer):
    """``GET /analytics/pipelines``."""

    window: TimeWindow
    pipelines: List[PipelineHistory]


class Point(Answer):
    at: str
    value: Optional[float]


class TimeSeries(Answer):
    """``GET /analytics/pipelines/{name}/timeseries``: one metric per interval; an
    interval with no job is absent."""

    window: TimeWindow
    pipeline: str
    metric: str
    interval: str
    points: List[Point]


class ErrorTypeHistory(Answer):
    error_type: str
    #: Failed attempts, retried ones too: the last five of a job each time it ended.
    failures: int
    failed_jobs: int
    runs: int
    first_seen: str
    last_seen: str
    #: Of the sample job; when there is none, of the newest failure.
    sample_message: Optional[str]
    #: The newest of the ``failed_jobs`` and its run; None when there is none.
    sample_job_id: Optional[str]
    sample_execution_id: Optional[str]
    #: Failures in each equal part of the range, oldest first.
    over_time: List[int]


class PipelineErrors(Answer):
    """``GET /analytics/pipelines/{name}/errors``, most failures first."""

    window: TimeWindow
    pipeline: str
    errors: List[ErrorTypeHistory]


class ErrorTypeAcross(ErrorTypeHistory):
    pipelines: List[str]


class ErrorsHistory(Answer):
    """``GET /analytics/errors``: failures of every pipeline by error type, most
    failures first."""

    window: TimeWindow
    errors: List[ErrorTypeAcross]


class StepHistory(Answer):
    step: str
    mode: str
    runs: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    records_in: int
    records_out: int
    records_skipped: int
    skip_rate: Optional[float]


class PipelineSteps(Answer):
    """``GET /analytics/pipelines/{name}/steps``, slowest (p95) first."""

    window: TimeWindow
    pipeline: str
    steps: List[StepHistory]


class SkipReason(Answer):
    """A reason records (``step`` set) or whole jobs (``step`` None, ``SkipJob``) were
    dropped for."""

    step: Optional[str]
    reason: str
    count: int
    last_seen: str


class PipelineSkipReasons(Answer):
    """``GET /analytics/pipelines/{name}/skip-reasons``, most frequent first."""

    window: TimeWindow
    pipeline: str
    records: List[SkipReason]
    jobs: List[SkipReason]


class HistoryExecution(Answer):
    """One run in a merged list, with its jobs and records counted as the run's row keeps
    them (the names of ``GET /executions``)."""

    execution_id: str
    pipeline_name: str
    state: str = one_of(ExecutionState.ALL, "The run's state")
    source: str = one_of(ROW_SOURCES, "live: from Postgres; history: from ClickHouse")
    triggered_by: Optional[str] = None
    mode: Optional[str] = None
    parent_execution_id: Optional[str] = None
    depth: int = 0
    total_jobs: int = 0
    jobs_completed: int = 0
    jobs_failed: int = 0
    deduplicated_jobs: int = 0
    records_in: Optional[int] = None
    records_out: Optional[int] = None
    records_skipped: Optional[int] = None
    records_deduplicated: Optional[int] = None
    error_message: Optional[str] = None
    created_at: str
    started_at: Timestamp = None
    completed_at: Timestamp = None
    # Only while Postgres has the run: history does not keep them.
    idle_periods: List[IdlePeriod] = []
    records_failed: Optional[int] = None
    reason: Optional[str] = None


class HistoryExecutionPage(Answer):
    """``GET /analytics/executions``: newest first; ``next_cursor`` asks for the page after
    (None on the last)."""

    window: TimeWindow
    executions: List[HistoryExecution]
    next_cursor: Optional[str]


class SlowJob(Answer):
    job_id: str
    outcome: str
    duration_ms: float
    records_output: int
    completed_at: str


class DurationSpread(Answer):
    min_ms: Optional[float]
    p50_ms: Optional[float]
    p90_ms: Optional[float]
    p99_ms: Optional[float]
    max_ms: Optional[float]


class HistoryExecutionDetail(Answer):
    """``GET /analytics/executions/{id}``: a run as history keeps it."""

    execution: HistoryExecution
    jobs_by_outcome: Dict[str, int]
    #: Failed attempts, retried ones too.
    failures: int
    durations: DurationSpread
    slowest_jobs: List[SlowJob]


class HistoryJob(Answer):
    """One finished attempt of a job."""

    job_id: str
    execution_id: str
    pipeline_name: str
    outcome: str
    error_type: Optional[str]
    error_message: Optional[str]
    attempts: int
    retry_count: int
    records_input: int
    records_output: int
    records_skipped: int
    records_deduplicated: int
    destination_type: Optional[str]
    duration_ms: float
    skip_reason: Optional[str]
    created_at: str
    completed_at: str


class HistoryJobPage(Answer):
    """``GET /analytics/executions/{id}/jobs``: one row per finished attempt, newest
    first."""

    execution_id: str
    jobs: List[HistoryJob]
    next_cursor: Optional[str]


class LineageNode(Answer):
    """A child run requested (``start_pipeline``) by a job of its parent."""

    execution_id: str
    parent_execution_id: str
    parent_job_id: str
    pipeline: str
    status: str
    state: Optional[str]
    records: int
    depth: int
    error: Optional[str]


class Lineage(Answer):
    """``GET /analytics/executions/{id}/lineage``: every run started from this one,
    breadth first; ``truncated`` when more were found than are returned."""

    execution_id: str
    children: List[LineageNode]
    truncated: bool


class HistoryStep(Answer):
    index: int
    name: str
    mode: str
    concurrency: Optional[int]
    duration_ms: float
    records_in: int
    records_out: int
    records_skipped: int
    skip_reasons: Dict[str, int]


class ErrorEntry(Answer):
    type: str
    message: str
    at: Timestamp
    #: The failed run's trace, when it was kept.
    trace_id: Optional[str]


class HistoryJobAttempt(HistoryJob):
    error_traceback: Optional[str]
    error_history: List[ErrorEntry]
    step_retries: Dict[str, int]
    started_pipelines: Dict[str, int]
    trace_id: Optional[str]
    trace_kept: bool
    steps: List[HistoryStep]


class HistoryJobDetail(Answer):
    """``GET /analytics/jobs/{job_id}``: every finished attempt, newest first, each with
    its steps."""

    job_id: str
    attempts: List[HistoryJobAttempt]


class SpanEvent(Answer):
    """A retry, or a record whose call failed. ``offset_ms`` counts from the trace's start."""

    name: str
    offset_ms: float
    attributes: Dict[str, str]


class TraceSpan(Answer):
    span_id: str
    parent_span_id: Optional[str]
    name: str
    service: str
    started_at: str
    offset_ms: float
    duration_ms: float
    failed: bool
    attributes: Dict[str, str]
    events: List[SpanEvent]


class TraceRef(Answer):
    """One run of the job that has a trace; ``error_type`` for a run that failed."""

    trace_id: str
    error_type: Optional[str]


class JobTrace(Answer):
    """``GET /analytics/jobs/{job_id}/trace``. ``available`` false: ``reason`` says why
    there are no spans to show (telemetry off, the trace not kept, or not arrived)."""

    available: bool
    reason: Optional[str] = None
    trace_id: Optional[str] = None
    traces: Optional[List[TraceRef]] = None
    spans: Optional[List[TraceSpan]] = None
    truncated: Optional[bool] = None


class SystemPoint(Answer):
    at: str
    value: Optional[float]


class ProcessUsage(Answer):
    """One process of the platform: CPU in cores, resident memory in bytes."""

    service: str
    instance: str
    last_seen_at: str
    logs_dropped: int
    cpu_cores: List[SystemPoint]
    memory_bytes: List[SystemPoint]


class SystemUsage(Answer):
    """``GET /analytics/system``; only ``available`` and ``reason`` with telemetry off."""

    available: bool
    reason: Optional[str] = None
    window: Optional[TimeWindow] = None
    step_seconds: Optional[int] = None
    processes: Optional[List[ProcessUsage]] = None
    dlq_depth: Optional[List[SystemPoint]] = None


class StreamStatus(Answer):
    stream: str
    synced_until: Timestamp
    last_copied_at: Timestamp
    lag_seconds: float
    pending_rows: int


class AnalyticsStatus(Answer):
    """``GET /analytics/status``: how far history is behind Postgres."""

    enabled: bool
    database: str
    retention_days: int
    max_range_days: int
    telemetry: bool
    sync_owner: Optional[str]
    sync_heartbeat_at: Timestamp
    last_error_type: Optional[str]
    last_error_stream: Optional[str]
    last_error_at: Timestamp
    streams: List[StreamStatus]
