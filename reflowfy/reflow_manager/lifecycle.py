"""Lifecycle hooks and chaining (``run_pipeline``).

When an execution reaches a terminal state (``completed``, ``failed``, ``cancelled``),
:meth:`ExecutionManager.update_execution_state` tells its terminal listeners; the
manager service installs :func:`on_terminal` as one at startup (:func:`install`). Every
terminal transition goes through there: the drive loop's end, ``/cancel``, ``PATCH
/executions/{id}/state``, planning-crash recovery, a run that raised.

The work then runs in a thread, off the caller (an HTTP request, the drive loop):

1. the execution's token bucket is deleted (``rate_limit_state``);
2. the hooks are claimed — ``UPDATE executions SET hooks_fired_at = now WHERE
   hooks_fired_at IS NULL`` — so of any number of callers (two pods, a cancel racing
   the loop's end) exactly one goes on;
3. the pipeline's ``on_execution_complete`` / ``_failed`` / ``_cancelled`` runs in its
   own thread with ``HOOK_TIMEOUT_SECONDS`` (60) to finish.

A hook that fails or times out is logged (``hook_failed``) and stored in ``executions.hook_error``; it never changes the
execution's state. ``hooks_finished_at`` is set once the hook returned (or there was none
to run). ``POST /executions/{id}/retry-failed`` clears both, so the retried run's end
fires them again.

A manager that dies between the terminal commit and the claim, or while the hook runs,
used to lose the hook silently. :class:`HookSweeper` (every ``HOOK_SWEEP_INTERVAL_SECONDS``,
300) finds both: an ended execution never claimed is fired now (the claim still makes
it at most once), and one claimed but never finished gets a ``hook_error`` saying the
hook was cut short (``hook_lost``). That one is not run again: it may have done its work
before the crash, and a hook that chains a run must not chain two.
"""

import contextvars
import logging
import os
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, cast

from sqlalchemy.orm import Session

from reflowfy.core.literal import literal_params
from reflowfy.core.execution_summary import ExecutionSummary
from reflowfy.core.pipeline_starts import PipelineStartError, check_rate_limit, max_depth
from reflowfy.core.push_pipeline import RECORDS_PARAM
from reflowfy.core.secrets import mask_error_text
from reflowfy.reflow_manager.execution import (
    ExecutionManager,
    add_terminal_listener,
    remove_terminal_listener,
)
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.periodic import PeriodicTask
from reflowfy.store.models import Execution, Job
from reflowfy.reflow_manager.rate_limiter import RateLimiter, execution_bucket_key
from reflowfy.store.db_clock import utc_now
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.store.states import ExecutionState, ExecutionTrigger, JobState
from reflowfy.reflow_manager.start import (
    InvalidParametersError,
    check_runnable,
    drive_execution,
    on_thread_of_its_own,
)

logger = logging.getLogger(__name__)

HOOK_NAMES: Dict[str, str] = {
    ExecutionState.COMPLETED: "on_execution_complete",
    ExecutionState.FAILED: "on_execution_failed",
    ExecutionState.CANCELLED: "on_execution_cancelled",
}
FIRST_ERRORS_MAX = 5
FIRST_ERROR_CHARS = 300
HOOK_ERROR_CHARS = 2000

# (bind, execution_id) of the hook running in this thread: run_pipeline() called from a
# hook uses the same database and records the execution as the child's parent.
_hook_context: contextvars.ContextVar[Optional[Tuple[Any, str]]] = contextvars.ContextVar(
    "reflowfy_hook_context", default=None
)

# Terminal work started by on_terminal and not finished yet (see wait_for_hooks).
_running: Set[threading.Thread] = set()
_running_lock = threading.Lock()


def hook_timeout_seconds() -> float:
    """How long a hook may run (env ``HOOK_TIMEOUT_SECONDS``, default 60)."""
    return float(os.getenv("HOOK_TIMEOUT_SECONDS", "60"))


def _short(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value is not None else None


def build_summary(db: Session, execution: Execution) -> ExecutionSummary:
    """Summarize a finished execution from its job rows (streamed, a page at a time)."""
    execution_id = execution.execution_id
    counts = JobManager(db).get_job_counts(execution_id)
    totals = {
        "records_in": 0,
        "records_out": 0,
        "records_skipped": 0,
        "records_deduplicated": 0,
        "retries": 0,
        "jobs_skipped": 0,
    }
    rows = (
        db.query(Job.state, Job.stats, Job.processed_records)
        .filter(Job.execution_id == execution_id, Job.stats.isnot(None))
        .yield_per(1000)
    )
    for state, stats, processed in rows:
        if not isinstance(stats, dict):
            continue
        job_stats = cast(Dict[str, Any], stats)
        totals["records_in"] += int(job_stats.get("records_input") or 0)
        totals["records_skipped"] += int(job_stats.get("records_skipped") or 0)
        totals["records_deduplicated"] += int(job_stats.get("records_deduplicated") or 0)
        totals["retries"] += int(job_stats.get("retry_count") or 0)
        if state == JobState.COMPLETED:
            totals["records_out"] += int(processed or 0)
            if job_stats.get("skip_reason"):
                totals["jobs_skipped"] += 1
    first_errors = [
        _short(message, FIRST_ERROR_CHARS)
        for (message,) in db.query(Job.error_message)
        .filter(
            Job.execution_id == execution_id,
            Job.state == JobState.FAILED,
            Job.error_message.isnot(None),
        )
        .order_by(Job.completed_at)
        .limit(FIRST_ERRORS_MAX)
        .all()
        if message
    ]
    finished = execution.completed_at or datetime.now(timezone.utc).replace(tzinfo=None)
    duration = round((finished - execution.created_at).total_seconds(), 3)
    return ExecutionSummary(
        execution_id=execution_id,
        pipeline_name=execution.pipeline_name,
        state=execution.state,
        jobs_total=counts["total"],
        jobs_completed=counts[JobState.COMPLETED],
        jobs_failed=counts[JobState.FAILED],
        jobs_deduplicated=counts[JobState.DEDUPLICATED],
        jobs_cancelled=counts[JobState.CANCELLED],
        jobs_skipped=totals["jobs_skipped"],
        records_in=totals["records_in"],
        records_out=totals["records_out"],
        records_skipped=totals["records_skipped"],
        records_deduplicated=totals["records_deduplicated"],
        retries=totals["retries"],
        duration_seconds=duration,
        created_at=_iso(execution.created_at),
        finished_at=_iso(execution.completed_at),
        error_message=execution.error_message,
        first_errors=first_errors,
        parent_execution_id=execution.parent_execution_id,
        no_data=bool(execution.no_data),
    )


def _overridden_hook(pipeline: Any, state: str) -> Optional[Callable[..., Any]]:
    """The pipeline's hook for ``state``, or None if it does not define one of its own."""
    from reflowfy.core.abstract_pipeline import AbstractPipeline

    name = HOOK_NAMES.get(state)
    if name is None or pipeline is None:
        return None
    pipeline_type: type = type(cast(object, pipeline))
    method = getattr(pipeline_type, name, None)
    if method is None or method is getattr(AbstractPipeline, name):
        return None
    hook: Callable[..., Any] = getattr(pipeline, name)
    return hook


def defines_end_hook(pipeline: Any) -> bool:
    """Whether the pipeline defines any end-of-run hook of its own."""
    return any(_overridden_hook(pipeline, state) for state in HOOK_NAMES)


def _run_hook(
    hook: Callable[..., Any],
    hook_name: str,
    summary: ExecutionSummary,
    params: Dict[str, Any],
    bind: Any,
) -> Optional[str]:
    """Run one hook in a thread, waiting at most HOOK_TIMEOUT_SECONDS. The error, or None.

    A hook that times out is left running (a thread cannot be stopped) and reported.
    """
    outcome: Dict[str, BaseException] = {}

    def target() -> None:
        token = _hook_context.set((bind, summary.execution_id))
        try:
            hook(summary, params)
        except BaseException as exc:  # a hook's SystemExit must not end the manager
            outcome["error"] = exc
        finally:
            _hook_context.reset(token)

    timeout = hook_timeout_seconds()
    started = time.time()
    thread = threading.Thread(target=target, name=f"hook-{summary.execution_id[:8]}", daemon=True)
    thread.start()
    thread.join(timeout)
    duration_ms = round((time.time() - started) * 1000)
    extra = {
        "execution_id": summary.execution_id,
        "pipeline_name": summary.pipeline_name,
        "hook": hook_name,
        "state": summary.state,
        "duration_ms": duration_ms,
    }
    if thread.is_alive():
        error = f"{hook_name} timed out after {timeout:g}s"
        logger.warning(
            "Lifecycle hook %s timed out after %gs",
            hook_name,
            timeout,
            extra={**extra, "event": "hook_failed", "error_type": "TimeoutError"},
        )
        return error
    if "error" in outcome:
        exc = outcome["error"]
        message = mask_error_text(str(exc))
        logger.warning(
            "Lifecycle hook %s failed: %s",
            hook_name,
            message,
            exc_info=(type(exc), exc, exc.__traceback__),
            extra={**extra, "event": "hook_failed", "error_type": type(exc).__name__},
        )
        return f"{hook_name} raised {type(exc).__name__}: {message}"
    logger.info(
        "Lifecycle hook %s ran (%dms)",
        hook_name,
        duration_ms,
        extra={**extra, "event": "hook_fired"},
    )
    return None


def fire_execution_hooks(bind: Any, execution_id: str) -> bool:
    """Fire the hooks of an execution that has ended, at most once.

    Synchronous (the caller provides the thread). Returns True if this call claimed
    them, False if the execution is unknown, not finished, or already claimed.
    """
    from reflowfy.core.registry import pipeline_registry

    with Session(bind=bind) as db:
        manager = ExecutionManager(db)
        execution = manager.get_execution(execution_id)
        if execution is None or execution.state not in ExecutionManager.TERMINAL_STATES:
            return False
        if not manager.claim_hooks(execution_id):
            logger.debug(
                "Lifecycle hooks already fired",
                extra={"event": "hooks_already_fired", "execution_id": execution_id},
            )
            return False
        db.refresh(execution)
        pipeline = pipeline_registry.get(execution.pipeline_name)
        hook = _overridden_hook(pipeline, execution.state)
        if hook is None:
            manager.finish_hooks(execution_id, None)  # nothing to run
            return True

        summary = build_summary(db, execution)
        runtime_params = dict(execution.runtime_params or {})
        if execution.pushed_records is not None:  # kept for this hook (split_pushed_records)
            runtime_params[RECORDS_PARAM] = execution.pushed_records
        state = execution.state
        db.commit()  # no transaction held open while the hook runs
        params: Dict[str, Any] = runtime_params
        apply_defaults: Any = getattr(pipeline, "apply_defaults", None)
        if callable(apply_defaults):
            params = cast(Dict[str, Any], apply_defaults(params))
        params = literal_params(pipeline, params)  # data, as in the run's own hooks
        error = _run_hook(hook, HOOK_NAMES[state], summary, params, bind)
        manager.finish_hooks(execution_id, _short(error, HOOK_ERROR_CHARS) if error else None)
        return True


def _drop_rate_bucket(bind: Any, execution_id: str) -> None:
    """Delete the ended execution's token bucket (the drive loop does too; either wins)."""
    with Session(bind=bind) as db:
        execution = ExecutionManager(db).get_execution(execution_id)
        if execution is None:
            return
        name = execution.pipeline_name
        # Only while it is still ended, checked in the delete itself: a /retry-failed that
        # reopened it has a new loop using them. A job still sending under the record rate
        # limit finds its bucket gone and stops.
        RateLimiter(db).delete_buckets_if_ended(
            execution_id,
            [execution_bucket_key(name, execution_id), record_bucket_key(name, execution_id)],
        )


def _report_record_rate(bind: Any, execution_id: str) -> None:
    """One line, at every end, on what the execution's record rate limit did.

    From the jobs' stats as they are when the run ends: after a cancel, a job that was
    still sending stops within about a second and is not counted here (its row is, in
    ``/executions/{id}/stats`` ``record_rate``).
    """
    with Session(bind=bind) as db:
        execution = ExecutionManager(db).get_execution(execution_id)
        if execution is None or execution.record_rate_limit is None:
            return
        totals = JobManager(db).record_rate_totals(execution_id)
        if totals is None:
            return
        logger.info(
            "Record rate limit (%g/min): %d records in %d jobs, %d of them waited %.1fs in all",
            execution.record_rate_limit,
            totals["records"],
            totals["jobs_limited"],
            totals["jobs_waited"],
            totals["wait_seconds"],
            extra={
                "event": "record_rate_summary",
                "execution_id": execution_id,
                "pipeline_name": execution.pipeline_name,
                "state": execution.state,
                "record_rate_limit": execution.record_rate_limit,
                "record_rate_jobs_limited": totals["jobs_limited"],
                "record_rate_jobs_waited": totals["jobs_waited"],
                "record_rate_jobs_stopped": totals["jobs_stopped"],
                "record_rate_records": totals["records"],
                "record_rate_wait_seconds": totals["wait_seconds"],
            },
        )


def run_terminal_work(bind: Any, execution_id: str) -> None:
    """Everything that follows an execution's end; never raises."""
    try:
        _drop_rate_bucket(bind, execution_id)
    except Exception:
        logger.warning(
            "Could not delete the rate-limit bucket",
            exc_info=True,
            extra={"event": "rate_bucket_cleanup_error", "execution_id": execution_id},
        )
    try:
        _report_record_rate(bind, execution_id)
    except Exception:
        logger.warning(
            "Could not sum what the record rate limit did to the jobs",
            exc_info=True,
            extra={"event": "record_rate_summary_error", "execution_id": execution_id},
        )
    try:
        fire_execution_hooks(bind, execution_id)
    except Exception:
        logger.exception(
            "Lifecycle hooks could not be fired",
            extra={"event": "hook_failed", "execution_id": execution_id},
        )


def on_terminal(bind: Any, execution_id: str, state: str) -> None:
    """Terminal listener: run :func:`run_terminal_work` in a thread, off the caller."""

    def work() -> None:
        try:
            run_terminal_work(bind, execution_id)
        finally:
            with _running_lock:
                _running.discard(threading.current_thread())

    thread = threading.Thread(target=work, name=f"terminal-{execution_id[:8]}")
    with _running_lock:
        _running.add(thread)
    thread.start()


def install() -> None:
    """Fire lifecycle hooks on every terminal transition in this process (idempotent)."""
    add_terminal_listener(on_terminal)


def uninstall() -> None:
    """Undo :func:`install`."""
    remove_terminal_listener(on_terminal)


def wait_for_hooks(timeout: Optional[float] = None) -> bool:
    """Wait for terminal work in flight (shutdown, tests). True if none is left."""
    deadline = None if timeout is None else time.time() + timeout
    while True:
        with _running_lock:
            threads = list(_running)
        if not threads:
            return True
        for thread in threads:
            remaining = None if deadline is None else max(deadline - time.time(), 0.0)
            thread.join(remaining)
            if deadline is not None and time.time() >= deadline:
                with _running_lock:
                    return not _running


# ----- lost hooks ------------------------------------------------------------------

HOOK_SWEEP_INTERVAL_SECONDS = int(os.getenv("HOOK_SWEEP_INTERVAL_SECONDS", "300"))
# An ended execution younger than this is left to its own on_terminal thread.
HOOK_SWEEP_GRACE_SECONDS = 60
# Executions that ended longer ago than this are not looked at (bounds the scan).
HOOK_SWEEP_WINDOW_HOURS = int(os.getenv("HOOK_SWEEP_WINDOW_HOURS", "24"))
LOST_HOOK_ERROR = (
    "The manager stopped while this hook was running; it was not run again "
    "(it may have done part of its work)."
)


def sweep_lost_hooks(bind: Any, now: Optional[datetime] = None) -> Tuple[int, int]:
    """Fire hooks never claimed, and report hooks cut short. Returns (fired, lost).

    Never raises for one execution: a failure is logged and the sweep goes on.
    """
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    window_start = now - timedelta(hours=HOOK_SWEEP_WINDOW_HOURS)
    with Session(bind=bind) as db:
        unclaimed: List[str] = [
            row.execution_id
            for row in db.query(Execution.execution_id).filter(
                Execution.state.in_(ExecutionState.TERMINAL),
                Execution.hooks_fired_at.is_(None),
                Execution.completed_at.isnot(None),
                Execution.completed_at < now - timedelta(seconds=HOOK_SWEEP_GRACE_SECONDS),
                Execution.completed_at >= window_start,
            )
        ]
        # A running hook finishes or times out within hook_timeout_seconds().
        cut_off = now - timedelta(seconds=hook_timeout_seconds() + HOOK_SWEEP_GRACE_SECONDS)
        candidates = [
            row.execution_id
            for row in db.query(Execution.execution_id).filter(
                Execution.hooks_fired_at.isnot(None),
                Execution.hooks_finished_at.is_(None),
                Execution.hooks_fired_at < cut_off,
                Execution.hooks_fired_at >= window_start,
                Execution.state.in_(ExecutionState.TERMINAL),
            )
        ]
        lost_ids: List[str] = []
        for execution_id in candidates:
            # Conditional: a hook that returned meanwhile keeps its own outcome.
            marked = (
                db.query(Execution)
                .filter(
                    Execution.execution_id == execution_id,
                    Execution.hooks_finished_at.is_(None),
                )
                .update(
                    {"hooks_finished_at": utc_now(), "hook_error": LOST_HOOK_ERROR},
                    synchronize_session=False,
                )
            )
            if marked:
                lost_ids.append(execution_id)
        db.commit()
    for execution_id in lost_ids:
        logger.warning(
            "A lifecycle hook was cut short by a manager that stopped; not run again",
            extra={"event": "hook_lost", "execution_id": execution_id},
        )
    fired = 0
    for execution_id in unclaimed:
        try:
            if fire_execution_hooks(bind, execution_id):
                fired += 1
                logger.info(
                    "Fired lifecycle hooks missed by a manager that stopped",
                    extra={"event": "hook_recovered", "execution_id": execution_id},
                )
        except Exception:
            logger.exception(
                "Lifecycle hooks could not be fired",
                extra={"event": "hook_failed", "execution_id": execution_id},
            )
    return fired, len(lost_ids)


class HookSweeper(PeriodicTask):
    """Runs :func:`sweep_lost_hooks` every ``HOOK_SWEEP_INTERVAL_SECONDS``."""

    label = "Hook Sweeper"
    error_event = "hook_sweep_error"

    def __init__(self, bind: Any, interval: float = HOOK_SWEEP_INTERVAL_SECONDS) -> None:
        super().__init__()
        self.bind = bind
        self.interval = interval

    @property
    def interval_seconds(self) -> float:
        return self.interval

    def tick(self) -> None:
        sweep_lost_hooks(self.bind)


_sweeper: Optional[HookSweeper] = None


def init_hook_sweeper(bind: Any) -> HookSweeper:
    global _sweeper
    _sweeper = HookSweeper(bind)
    _sweeper.start()
    return _sweeper


def stop_hook_sweeper() -> None:
    global _sweeper
    if _sweeper:
        _sweeper.stop()
        _sweeper = None


# ----- chaining --------------------------------------------------------------------


def _open_session(bind: Any) -> Session:
    if bind is not None:
        return Session(bind=bind)
    from reflowfy.reflow_manager.database import SessionLocal

    return SessionLocal()


def _drive_child(
    bind: Any,
    execution_id: str,
    pipeline_name: str,
    params: Dict[str, Any],
    rate_limit: Optional[float],
    mode: Optional[str],
) -> None:
    """Plan and dispatch a chained execution to its end (its own thread)."""
    from reflowfy.reflow_manager import factory

    drive_execution(
        _open_session(bind),
        lambda db: factory.make_manager(db, mode=mode),
        execution_id,
        pipeline_name,
        params,
        log=logger,
        rate_limit_override=rate_limit,
    )


def _chained_depth(db: Session, pipeline_name: str, parent_execution_id: Optional[str]) -> int:
    """The depth of a run chained from ``parent_execution_id``: its parent's + 1.

    Bounded like ``start_pipeline`` by ``PIPELINE_START_MAX_DEPTH``. A hook that runs
    its own pipeline again used to start one execution per completion for ever, each
    recorded at depth 0.
    """
    if parent_execution_id is None:
        return 0
    parent_depth = (
        db.query(Execution.depth).filter(Execution.execution_id == parent_execution_id).scalar()
    )
    depth = int(parent_depth or 0) + 1
    limit = max_depth()
    if depth > limit:
        raise PipelineStartError(
            f"run_pipeline({pipeline_name!r}): execution {parent_execution_id} is already "
            f"{depth - 1} pipelines deep; chaining another would pass "
            f"PIPELINE_START_MAX_DEPTH ({limit}). A hook that runs its own pipeline "
            "again never ends."
        )
    return depth


def run_pipeline(
    pipeline_name: str,
    params: Optional[Dict[str, Any]] = None,
    *,
    parent_execution_id: Optional[str] = None,
    rate_limit: Optional[float] = None,
    execution_id: Optional[str] = None,
    mode: Optional[str] = None,
) -> str:
    """Start an execution of a registered pipeline, as ``POST /run`` does. Returns its id.

    For chaining from a lifecycle hook::

        def on_execution_complete(self, summary, params):
            run_pipeline("load_warehouse", {"day": params["day"]})

    Called from a hook, the new execution records the hook's execution as its
    ``parent_execution_id`` (pass one to override) and uses the same database. It is
    planned and dispatched in a thread of its own; this returns as soon as it is
    created, so the hook is not held up by it. Runs on the manager (hooks do); from
    elsewhere it needs the manager's ``DATABASE_URL``.

    The new execution is one deeper than its parent (``depth``), and a chain may go no
    deeper than ``PIPELINE_START_MAX_DEPTH`` (10), as for ``start_pipeline``.

    Raises:
        ValueError: the pipeline is not registered, the params are invalid or not
            declared by it, ``rate_limit`` is negative, or the chain would pass
            ``PIPELINE_START_MAX_DEPTH`` (``PipelineStartError``).
    """
    runtime_params: Dict[str, Any] = dict(params or {})
    pipeline = check_runnable(pipeline_name, runtime_params)
    # Code, not a request from outside (/run only warns): a typo would run on defaults.
    undeclared = pipeline.undeclared_params(runtime_params)
    if undeclared:
        raise InvalidParametersError(f"Invalid parameters: {undeclared}")
    check_rate_limit(f"run_pipeline({pipeline_name!r})", rate_limit)

    context = _hook_context.get()
    bind = context[0] if context is not None else None
    if parent_execution_id is None and context is not None:
        parent_execution_id = context[1]
    execution_id = execution_id or str(uuid.uuid4())

    db = _open_session(bind)
    try:
        depth = _chained_depth(db, pipeline_name, parent_execution_id)
        ExecutionManager(db).create_execution(
            execution_id=execution_id,
            pipeline_name=pipeline_name,
            runtime_params=runtime_params,
            rate_limit=rate_limit,
            parent_execution_id=parent_execution_id,
            depth=depth,
            triggered_by=ExecutionTrigger.RUN_PIPELINE,
        )
        bind = bind if bind is not None else db.get_bind()
    finally:
        db.close()

    logger.info(
        "Started execution %s of %s",
        execution_id,
        pipeline_name,
        extra={
            "event": "execution_chained",
            "execution_id": execution_id,
            "pipeline_name": pipeline_name,
            "parent_execution_id": parent_execution_id,
            "depth": depth,
        },
    )
    on_thread_of_its_own(
        execution_id,
        lambda: _drive_child(bind, execution_id, pipeline_name, runtime_params, rate_limit, mode),
    )
    return execution_id
