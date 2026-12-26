"""Starting an execution, the same way from every entry point.

``POST /run``, ``run_pipeline`` (chaining from a hook), the cron scheduler and the DLQ
all start executions. Each used to check the pipeline and its params in its own way
(the scheduler not at all) and to carry its own fallback for marking a crashed run
``failed``; these two functions are now the only copies.
"""

import logging
import threading
import time
from typing import Any, Callable, Dict, Iterable, NamedTuple, Optional, Set

from sqlalchemy.orm import Session

from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.lease import new_owner
from reflowfy.store.db_errors import TRANSIENT_DB_ERRORS, next_backoff
from reflowfy.store.states import ExecutionState

logger = logging.getLogger(__name__)

# The run threads still going (on_thread_of_its_own), for stop_runs to wait on.
_runs: Set[threading.Thread] = set()
_runs_lock = threading.Lock()


class PipelineNotFoundError(ValueError):
    """No pipeline of that name is registered in this process (``/run`` answers 404)."""


class InvalidParametersError(ValueError):
    """The runtime params fail the pipeline's own validation (``/run`` answers 422)."""


def check_runnable(pipeline_name: str, runtime_params: Dict[str, Any]) -> Any:
    """The registered pipeline, once its params (defaults applied) validate.

    Called before an execution is created, so what can never run is refused to the
    caller instead of failing later in the background.
    """
    from reflowfy.core.registry import pipeline_registry

    pipeline = pipeline_registry.get(pipeline_name)
    if pipeline is None:
        raise PipelineNotFoundError(
            f"Pipeline '{pipeline_name}' not found in registry"
            f"{pipeline_registry.describe_missing(pipeline_name)}"
        )
    errors = pipeline.validate_parameters(pipeline.apply_defaults(dict(runtime_params)))
    if errors:
        raise InvalidParametersError(f"Invalid parameters: {'; '.join(errors)}")
    return pipeline


class StagedRun(NamedTuple):
    """A run whose execution is in a transaction still open; :func:`start_staged` starts
    it once that has committed."""

    execution_id: str
    pipeline_name: str
    runtime_params: Dict[str, Any]


def stage_execution(
    db: Session,
    execution_id: str,
    pipeline_name: str,
    runtime_params: Dict[str, Any],
    *,
    triggered_by: str,
    rate_limit: Optional[float] = None,
    record_rate_limit: Optional[float] = None,
    reason: Optional[str] = None,
    parent_execution_id: Optional[str] = None,
    depth: int = 0,
) -> StagedRun:
    """Check the pipeline can run, then add its execution to ``db``'s transaction.

    In a savepoint: a row the database refuses must not undo the other runs its caller
    stages in the same transaction.

    ``triggered_by`` (an ``ExecutionTrigger``) says which scheduler staged it.

    Nothing is committed. The caller commits it together with its own record of the
    start (the DLQ job marked ``completed``, the schedule's ``next_run_at`` advanced)
    and only then calls :func:`start_staged`. So a crash or a failed commit in
    between can no longer leave an execution running while the DLQ job or schedule
    still looks due (a second run on the next poll): either both are saved or
    neither. An execution saved but never started is ``pending`` with no plan, which
    startup recovery fails with "the manager stopped while planning".
    """
    check_runnable(pipeline_name, runtime_params)
    with db.begin_nested():
        ExecutionManager(db).create_execution(
            execution_id=execution_id,
            pipeline_name=pipeline_name,
            runtime_params=runtime_params,
            rate_limit=rate_limit,
            record_rate_limit=record_rate_limit,
            reason=reason,
            parent_execution_id=parent_execution_id,
            depth=depth,
            commit=False,
            triggered_by=triggered_by,
        )
    return StagedRun(execution_id, pipeline_name, runtime_params)


def start_staged(
    new_runner: Callable[[], Any], runs: Iterable[StagedRun], log: logging.Logger
) -> None:
    """Start committed runs, each on a thread of its own: driven inline a run would hold
    the poll for as long as it ran."""
    for run in runs:
        start_in_background(new_runner, *run, log=log)


def start_in_background(
    new_runner: Callable[[], Any],
    execution_id: str,
    pipeline_name: str,
    runtime_params: Dict[str, Any],
    *,
    log: logging.Logger = logger,
) -> None:
    """Plan and drive a committed execution on a daemon thread of its own.

    ``new_runner()`` builds the runner the thread uses (with its own database session:
    the caller's belongs to the caller's thread).
    """

    def drive() -> None:
        try:
            runner = new_runner()
        except Exception as exc:
            log.exception(
                "Building the runner failed",
                extra={"event": "dispatch_failed", "execution_id": execution_id},
            )
            _fail_unstarted(execution_id, str(exc) or type(exc).__name__, log)
            return
        drive_execution(
            runner.execution_manager.db,
            lambda _db: runner,
            execution_id,
            pipeline_name,
            runtime_params,
            log=log,
        )

    on_thread_of_its_own(execution_id, drive)


def on_thread_of_its_own(execution_id: str, target: Callable[[], None]) -> threading.Thread:
    """Run ``target`` (an execution's planning and dispatch loop) on a daemon thread.

    Never a request's ``BackgroundTask`` or the loop's default executor: uvicorn's
    graceful shutdown waits for background tasks and the interpreter joins executor
    threads at exit, so a SIGTERM waited for every run in flight to end, and the kill
    that ends the grace period came anyway. A run that a stop interrupts is taken over
    from its lease, as after a crash.
    """

    def tracked() -> None:
        try:
            target()
        finally:
            with _runs_lock:
                _runs.discard(thread)

    thread = threading.Thread(target=tracked, name=f"run-{execution_id[:12]}", daemon=True)
    with _runs_lock:
        _runs.add(thread)
    thread.start()
    return thread


def stop_runs(timeout: float) -> int:
    """Hand every run of this process over, for a service that stops: each loop stops
    sending (``drive_loop.STOPPING``), its job in hand finishes, and it releases its
    lease with the execution still ``running``, so the next manager resumes it at once.
    Waits up to ``timeout`` seconds; returns how many runs were still going then (a
    planner in a long source call, or a local job longer than the wait).
    """
    from reflowfy.reflow_manager import drive_loop

    drive_loop.STOPPING.set()
    deadline = time.monotonic() + timeout
    with _runs_lock:
        running = list(_runs)
    for thread in running:
        thread.join(max(0.0, deadline - time.monotonic()))
    left = sum(thread.is_alive() for thread in running)
    if left:
        logger.warning(
            "%d of %d run(s) still going after %.0f s; the next manager takes them over",
            left,
            len(running),
            timeout,
            extra={"event": "runs_still_going", "runs": len(running), "runs_left": left},
        )
    else:
        logger.info(
            "Handed %d run(s) over to the next manager",
            len(running),
            extra={"event": "runs_handed_over", "runs": len(running)},
        )
    return left


def fail_run(db: Session, execution_id: str, error: str, log: logging.Logger) -> None:
    """End a run that raised as ``failed``, in a way ``/retry-failed`` can bring back.

    The jobs of a finished plan that no worker started fail with it, carrying the same
    error: they stayed ``pending`` under a failed run, where /retry-failed (failed jobs
    only), /resume and /cancel all refused it. The jobs of a plan cut short are cancelled:
    part of a plan is never run, so that run has to be started again.

    The jobs go first: if the second write is lost, the run is still open and settles as
    failed, while the other way round it would be failed with its jobs pending again. Tried
    until the database answers: a run left ``running`` with nobody behind it never ended.
    """
    backoff = 0.0
    while True:
        try:
            db.rollback()
            manager, jobs = ExecutionManager(db), JobManager(db)
            execution = manager.get_execution(execution_id)
            if execution is not None and execution.plan_complete:
                failed = jobs.fail_unstarted_jobs(execution_id, f"The run stopped: {error}")
                if failed:
                    log.warning(
                        "Failed %d unstarted job(s) with their run; /retry-failed runs them",
                        failed,
                        extra={
                            "event": "jobs_failed_with_run",
                            "execution_id": execution_id,
                            "jobs_failed": failed,
                        },
                    )
            else:
                jobs.cancel_unstarted_jobs(execution_id)
            manager.end_execution(execution_id, ExecutionState.FAILED, error_message=error)
            return
        except TRANSIENT_DB_ERRORS:
            backoff = next_backoff(backoff)
            log.warning(
                "Database error marking the execution failed; retrying in %.0fs",
                backoff,
                exc_info=True,
                extra={
                    "event": "execution_mark_failed_retry",
                    "execution_id": execution_id,
                    "retry_in_s": backoff,
                },
            )
            time.sleep(backoff)


def _fail_unstarted(execution_id: str, message: str, log: logging.Logger) -> None:
    from reflowfy.reflow_manager.database import SessionLocal

    try:
        db = SessionLocal()
        try:
            fail_run(db, execution_id, message, log)
        finally:
            db.close()
    except Exception:
        log.exception(
            "Failed to mark execution as failed",
            extra={"event": "execution_mark_failed_error", "execution_id": execution_id},
        )


def fail_unless_driven(db: Session, execution_id: str, exc: Exception) -> None:
    """End a run whose resume raised ``exc`` as ``failed``: left ``running``, no loop drove
    it. Not while another loop or planner holds its lease: that one still runs it."""
    from reflowfy.reflow_manager.drive_loop import DRIVER_LEASE_SECONDS

    owner = new_owner("recover")
    try:
        db.rollback()
        manager = ExecutionManager(db)
        if manager.claim_driver(execution_id, owner, DRIVER_LEASE_SECONDS):
            fail_run(db, execution_id, str(exc) or type(exc).__name__, logger)
            manager.release_driver(execution_id, owner)
    except Exception:
        logger.exception(
            "Could not end the execution that failed to resume",
            extra={"event": "execution_mark_failed_error", "execution_id": execution_id},
        )


def drive_execution(
    db: Session,
    make_runner: Callable[[Session], Any],
    execution_id: str,
    pipeline_name: str,
    runtime_params: Dict[str, Any],
    *,
    log: logging.Logger = logger,
    **run_kwargs: Any,
) -> None:
    """Plan and drive an existing execution to its end in this thread, then close ``db``.

    ``make_runner(db)`` builds what runs it (a ``ReflowManager`` or ``PipelineRunner``);
    ``run_kwargs`` go to its ``run_pipeline_jobs``. Anything that goes wrong, building
    the runner included, is logged (``dispatch_failed``) and ends the execution
    ``failed`` with the error as its message (:func:`fail_run`). Never raises: it is the body of a
    background thread or task.
    """
    try:
        make_runner(db).run_pipeline_jobs(
            execution_id=execution_id,
            pipeline_name=pipeline_name,
            runtime_params=runtime_params,
            **run_kwargs,
        )
    except Exception as exc:
        log.exception(
            "Background job dispatch failed",
            extra={
                "event": "dispatch_failed",
                "execution_id": execution_id,
                "pipeline_name": pipeline_name,
            },
        )
        try:
            fail_run(db, execution_id, str(exc) or type(exc).__name__, log)
        except Exception:
            log.exception(
                "Failed to mark execution as failed",
                extra={"event": "execution_mark_failed_error", "execution_id": execution_id},
            )
    finally:
        try:
            db.close()
        except Exception:
            # The session's connection is already gone; nothing is left to release.
            log.warning(
                "Closing the database session failed",
                exc_info=True,
                extra={"event": "db_close_error", "execution_id": execution_id},
            )
