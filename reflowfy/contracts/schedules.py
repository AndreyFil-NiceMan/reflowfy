"""Cron schedules and the scheduled-run archive as the manager answers them."""

from typing import List, Optional

from reflowfy.contracts._base import Answer, Json, Timestamp, one_of
from reflowfy.store.states import ExecutionState


class ScheduleRow(Answer):
    """A named schedule's stored row (``PipelineSchedule.to_dict``). ``enabled`` means still
    declared in code; ``paused`` is the pause flag."""

    pipeline_name: str
    schedule_name: str
    cron_expression: str
    # The zone whose clock the cron is on; next_run_at and upcoming_runs are UTC
    timezone: str = "UTC"
    runtime_params: Optional[Json] = None
    next_run_at: Timestamp
    last_triggered_at: Timestamp = None
    last_execution_id: Optional[str] = None
    enabled: bool
    paused: bool
    paused_at: Timestamp = None
    paused_reason: Optional[str] = None
    created_at: Timestamp = None
    updated_at: Timestamp = None
    last_execution_state: Optional[str] = one_of(
        ExecutionState.ALL,
        "The state of the execution it last started; None before its first run or once "
        "that execution is purged",
        optional=True,
    )
    # With ?upcoming=N: the next N fire times (none while paused or no longer declared).
    upcoming_runs: Optional[List[str]] = None


class ScheduleList(Answer):
    """``GET /schedules``."""

    schedules: List[ScheduleRow]
    total: int


class ScheduleChange(Answer):
    """The answer to a pause or resume: the schedules it changed (those not already in that
    state) and every schedule it named, as they are now."""

    pipeline_name: str
    changed: List[str]
    schedules: List[ScheduleRow]


class ArchivedRun(Answer):
    """A scheduled run moved to the archive after its last failed try."""

    id: int
    job_payload: Json
    pipeline_name: str
    delay_minutes: int
    retry_count: int
    max_retries: int
    rate_limit: Optional[float] = None
    record_rate_limit: Optional[float] = None
    reason: Optional[str] = None
    error_message: Optional[str] = None
    created_at: Timestamp
    archived_at: Timestamp


class ArchiveList(Answer):
    """``GET /archive/jobs``: a page of the archive, newest first."""

    jobs: List[ArchivedRun]
    total: int
    limit: int
    offset: int
