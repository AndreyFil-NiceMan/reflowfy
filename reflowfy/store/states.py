"""The states a job row and an execution row move through.

Plain string constants rather than an ``Enum``: the values are what the columns hold
and what the routes return, and a ``(str, Enum)`` formats as ``JobState.PENDING`` on
Python 3.11+ but as ``pending`` on 3.10, which this package also supports.
"""

from typing import Any, Mapping, Tuple


class JobState:
    """``pending → dispatched → running → completed | failed | deduplicated``; a job
    not started can be ``cancelled``, and so can a running one that waits for the record
    rate of a run that has ended. ``running → pending`` is a scheduled retry, an expired
    lease, or a job parked or handed back (its run is paused); ``failed → pending`` is ``/retry-failed``.
    """

    PENDING = "pending"
    DISPATCHED = "dispatched"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    DEDUPLICATED = "deduplicated"
    CANCELLED = "cancelled"

    ALL: Tuple[str, ...] = (
        PENDING,
        DISPATCHED,
        RUNNING,
        COMPLETED,
        FAILED,
        DEDUPLICATED,
        CANCELLED,
    )
    # No worker has started it: a worker may claim it, a cancel may drop it.
    UNSTARTED: Tuple[str, ...] = (PENDING, DISPATCHED)
    # Not over: its count can still move.
    UNFINISHED: Tuple[str, ...] = (PENDING, DISPATCHED, RUNNING)
    IN_FLIGHT: Tuple[str, ...] = (DISPATCHED, RUNNING)
    # A worker reported an outcome.
    FINISHED: Tuple[str, ...] = (COMPLETED, FAILED, DEDUPLICATED)
    # Its records arrived, now or in an earlier job.
    WENT_WELL: Tuple[str, ...] = (COMPLETED, DEDUPLICATED)
    # It has its final outcome (``completed_at`` is set).
    ENDED: Tuple[str, ...] = (*FINISHED, CANCELLED)


class ExecutionState:
    """``pending → running ⇄ paused → completed | failed | cancelled``."""

    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    ALL: Tuple[str, ...] = (PENDING, RUNNING, PAUSED, COMPLETED, FAILED, CANCELLED)
    TERMINAL: Tuple[str, ...] = (COMPLETED, FAILED, CANCELLED)
    ACTIVE: Tuple[str, ...] = (PENDING, RUNNING, PAUSED)

    # The states each state may be entered from. ``ExecutionManager``
    # writes ``UPDATE … WHERE state IN FROM[to]`` (compare-and-set), so of two concurrent
    # transitions only one that is still legal lands: a cancel is never overwritten by the
    # planner's ``running``, a finished run is never paused. Leaving a terminal state is
    # ``reopen_execution`` (``/retry-failed``) only, and ``pending`` is only created.
    FROM: Mapping[str, Tuple[str, ...]] = {
        PENDING: (),
        RUNNING: (PENDING, PAUSED),
        PAUSED: (PENDING, RUNNING),
        COMPLETED: (PENDING, RUNNING),
        FAILED: (PENDING, RUNNING, PAUSED),
        CANCELLED: (PENDING, RUNNING, PAUSED),
    }


class DLQStatus:
    """A DLQ job (``dlq_jobs.status``): ``pending → completed`` when its run starts, or
    ``pending → cancelled``. A start that fails reschedules it (still ``pending``) or,
    out of retries, moves the row to ``dlq_jobs_archive``."""

    PENDING = "pending"
    COMPLETED = "completed"
    CANCELLED = "cancelled"

    ALL: Tuple[str, ...] = (PENDING, COMPLETED, CANCELLED)


class PipelineStartStatus:
    """A ``pipeline_starts`` row: a child run a job asked for (``start_pipeline``).

    ``pending`` until the manager's poller starts it (``started``, with the child
    execution created in the same commit) or cannot (``failed``, with the error).
    """

    PENDING = "pending"
    STARTED = "started"
    FAILED = "failed"

    ALL: Tuple[str, ...] = (PENDING, STARTED, FAILED)


class ExecutionTrigger:
    """What started an execution (``executions.triggered_by``), written once when the row is
    created. ``None`` on executions from before the column."""

    API = "api"  # POST /run (the API's pipeline route forwards to it)
    SCHEDULE = "schedule"  # a pipeline's cron schedule fired
    DLQ = "dlq"  # a run queued for later (POST /dlq/schedule) came due, or was dispatched
    PIPELINE_START = "pipeline_start"  # start_pipeline / pipeline_destination in a job
    RUN_PIPELINE = "run_pipeline"  # reflowfy.run_pipeline (from a lifecycle hook, mostly)

    ALL: Tuple[str, ...] = (API, SCHEDULE, DLQ, PIPELINE_START, RUN_PIPELINE)


class CheckpointState:
    """A planning batch of an execution's jobs (its "checkpoint"), counted from them."""

    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"

    ALL: Tuple[str, ...] = (PENDING, IN_PROGRESS, COMPLETED, FAILED)


class HealthStatus:
    """One part of the platform, or all of it (``GET /system/health``)."""

    OK = "ok"
    DEGRADED = "degraded"
    DOWN = "down"

    #: From the best to the worst.
    ALL: Tuple[str, ...] = (OK, DEGRADED, DOWN)


class WorkerStatus:
    """A worker process, judged from its ``worker_processes`` row."""

    ONLINE = "online"
    STALE = "stale"  # it stopped beating without saying so
    STOPPED = "stopped"  # drained

    ALL: Tuple[str, ...] = (ONLINE, STALE, STOPPED)


class ScheduleEnabled:
    """``pipeline_schedules.enabled`` holds a string, not a boolean."""

    TRUE = "true"
    FALSE = "false"


def was_dropped(stats: Mapping[str, Any]) -> bool:
    """Whether the completed job of these stored ``stats`` was dropped (``SkipJob``): there
    is no state for it, and a drop always stores a reason (``job_runner.note_job_dropped``)."""
    return bool(stats.get("skip_reason"))


def jobs_dispatched(counts: Mapping[str, int]) -> int:
    """Jobs that have left the manager: sent, running or finished (from a count per
    job state)."""
    return sum(counts.get(state, 0) for state in JobState.IN_FLIGHT + JobState.FINISHED)
