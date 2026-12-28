"""Executions as the manager's routes answer them."""

from typing import Dict, List, Optional

from reflowfy.contracts._base import Answer, Json, Timestamp, one_of
from reflowfy.store.states import (
    CheckpointState,
    ExecutionState,
    ExecutionTrigger,
    PipelineStartStatus,
)

_STATE = "The execution's state (store.states.ExecutionState)"
_TRIGGER = "What started the run (store.states.ExecutionTrigger); None on rows from before it"


class IdlePeriod(Answer):
    """A time a run lay ended, until a retry opened it again."""

    ended_at: str
    reopened_at: str
    # The run as the retry found it. None, as what follows: from before these were kept.
    state: Optional[str] = None
    total_jobs: Optional[int] = None
    jobs_completed: Optional[int] = None
    jobs_failed: Optional[int] = None
    # Still running after a cancel: they ended during the retry.
    jobs_running: Optional[int] = None
    # What ran again, with what was retried while it ran: this many of the failed jobs, and this
    # many failed records, in new jobs of the run.
    jobs_requeued: Optional[int] = None
    records_requeued: Optional[int] = None
    # The one error type those jobs were limited to ("": the jobs without one).
    error_type: Optional[str] = None


class ExecutionSummary(Answer):
    """An execution row without its runtime parameters: what ``GET /executions`` lists
    (``Execution.summary_dict`` with the job counters read from the jobs table)."""

    execution_id: str
    pipeline_name: str
    state: str = one_of(ExecutionState.ALL, _STATE)
    total_jobs: int
    jobs_dispatched: int
    jobs_completed: int
    jobs_failed: int
    deduplicated_jobs: int
    created_at: Timestamp
    updated_at: Timestamp
    completed_at: Timestamp
    started_at: Timestamp = None
    # Oldest first. How long the run took is started_at to completed_at without these.
    idle_periods: List[IdlePeriod] = []
    error_message: Optional[str] = None
    rate_limit: Optional[float] = None
    record_rate_limit: Optional[float] = None
    rate_limit_changed_at: Timestamp = None
    # Why it was started, as given with the run (None: not said).
    reason: Optional[str] = None
    no_data: bool = False
    parent_execution_id: Optional[str] = None
    depth: int = 0
    mode: Optional[str] = None
    triggered_by: Optional[str] = one_of(ExecutionTrigger.ALL, _TRIGGER, optional=True)
    plan_complete: bool = False
    hooks_fired_at: Timestamp = None
    hook_error: Optional[str] = None
    hooks_finished_at: Timestamp = None
    # None: the records rollup was not kept for this execution (older rows).
    records_in: Optional[int] = None
    records_out: Optional[int] = None
    records_skipped: Optional[int] = None
    records_deduplicated: Optional[int] = None
    # Set aside by on_error="keep" and not run again since; not part of records_in.
    records_failed: Optional[int] = None


class ExecutionListPage(Answer):
    """``GET /executions/page``."""

    items: List[ExecutionSummary]
    next_cursor: Optional[str]  # None on the last page


class RunCounts(Answer):
    """``GET /executions/counts``: ``total`` is how many runs the list holds with the filters
    asked for; the rest, how many each choice of a filter would show with the others kept."""

    total: int
    pipelines: Dict[str, int]
    states: Dict[str, int]
    triggers: Dict[str, int]
    # ``failed``: with one or more failed jobs; ``none``: completed without any;
    # ``some``: every other run.
    jobs: Dict[str, int]


class ExecutionRow(ExecutionSummary):
    """An execution row with its runtime parameters (redacted; a push run's records as
    ``{"count": n}``)."""

    runtime_params: Optional[Json] = None


class ExecutionAction(Answer):
    """The answer to ``/cancel``, ``/pause`` and ``/resume``: the execution as it is now."""

    message: str
    execution: ExecutionRow
    # Only from /cancel: the jobs no worker had started, now cancelled.
    cancelled_jobs: Optional[int] = None


class RetryFailedAnswer(Answer):
    """The answer to ``/retry-failed``: how many failed jobs went back to pending."""

    execution_id: str
    requeued: int


class RetryFailedRecordsAnswer(Answer):
    """The answer to ``/retry-failed-records``: how many records went into new jobs, and how
    many still wait (a call takes a bounded number)."""

    execution_id: str
    requeued: int
    left: int


class Checkpoint(Answer):
    """One planning batch of the execution's jobs."""

    batch_number: int
    total_jobs: int
    pending: int
    completed: int
    failed: int
    state: str = one_of(CheckpointState.ALL, "The batch's state")


class ChildRun(Answer):
    """A run one of the execution's jobs asked for (a ``pipeline_starts`` row, records as a
    count), with the child execution's state once it exists."""

    execution_id: str
    pipeline_name: str
    status: str = one_of(PipelineStartStatus.ALL, "The request's status")
    state: Optional[str] = one_of(ExecutionState.ALL, "The child execution's state", optional=True)
    records: Optional[int] = None
    depth: int
    params: Optional[Json] = None
    error: Optional[str] = None
    created_at: Timestamp = None


class ChildPipelines(Answer):
    """The runs the execution's jobs started: counts by status, and the first 100."""

    counts: Dict[str, int]
    runs: List[ChildRun]


class HookStatus(Answer):
    """When the end-of-run hooks fired and finished, and what failed in them."""

    fired_at: Timestamp
    finished_at: Timestamp
    error: Optional[str]


class RecordRate(Answer):
    """What the record rate limit did to the jobs so far."""

    jobs_limited: int
    jobs_waited: int
    jobs_stopped: int
    records: int
    wait_seconds: float
    jobs_parked: int
    parks: int


class ExecutionStats(ExecutionRow):
    """``GET /executions/{id}/stats``: the row with its jobs counted per state, the drive
    loop's window, the last 30 minutes, the checkpoints, the child runs and the hooks."""

    jobs_pending: int
    jobs_retry_scheduled: int
    jobs_running: int
    jobs_cancelled: int
    max_in_flight: int
    record_rate: Optional[RecordRate] = None
    jobs_per_minute: List[int]
    current_checkpoint: Optional[int] = None
    child_pipelines: ChildPipelines
    hooks: HookStatus
    checkpoints: List[Checkpoint]


class RunAccepted(Answer):
    """The manager's 202: the execution is saved, and is planned in the background."""

    execution_id: str
    pipeline_name: str
    mode: str
    state: str
    message: str
    status_url: str
    warnings: Optional[List[str]] = None
