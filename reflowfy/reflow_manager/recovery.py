"""Resuming an execution: after a crash, ``/resume`` or ``/retry-failed``.

``resume_execution`` re-enters the dispatch loop (``drive_loop``) for an execution
whose jobs are already planned; ``_recover_plan`` deals with one whose planning never
finished (it cannot be continued, so it is failed once its planner is gone).
"""

import logging
import os
import socket
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from reflowfy.observability.context import bind_log_context
from reflowfy.reflow_manager.execution import ExecutionManager, count_columns
from reflowfy.store.db_errors import PERMANENT_DB_ERRORS, TRANSIENT_DB_ERRORS, next_backoff
from reflowfy.store.states import JobState, ExecutionState

from reflowfy.reflow_manager import drive_loop
from reflowfy.reflow_manager.drive_loop import DriveLoop
from reflowfy.reflow_manager.lease_keeper import live_plans
from reflowfy.reflow_manager.rate_limiter import resolve_rate_limit

logger = logging.getLogger(__name__)


class Recovery(DriveLoop):
    """Resume and planning-crash recovery on top of the dispatch loop."""

    @bind_log_context("execution_id")
    def resume_execution(
        self,
        execution_id: str,
        rate_limit_override: Optional[float] = None,
    ) -> None:
        """
        Resume an interrupted execution from where it left off, waiting out database errors
        (the caller only logs an error, and the run stayed ``running`` with no loop).

        Skips Phase 1 (jobs already in DB) and re-enters the Phase 2 drive loop,
        which picks up pending jobs and leaves in-flight ones to their leases.
        Used for crash recovery and by POST /executions/{id}/resume.

        Args:
            execution_id: Execution identifier to resume
            rate_limit_override: Optional override for jobs per minute
        """
        backoff = 0.0
        while True:
            try:
                return self._resume(execution_id, rate_limit_override)
            except PERMANENT_DB_ERRORS:
                raise
            except TRANSIENT_DB_ERRORS:
                backoff = next_backoff(backoff)
                logger.warning(
                    "Database error resuming the execution; retrying in %.0fs",
                    backoff,
                    exc_info=True,
                    extra={"event": "resume_db_error", "retry_in_s": backoff},
                )
                self._rollback()
                time.sleep(backoff)

    def _resume(self, execution_id: str, rate_limit_override: Optional[float]) -> None:
        from reflowfy.core.registry import pipeline_registry

        execution = self.execution_manager.get_execution(execution_id)
        if not execution:
            logger.warning(
                "Execution not found, skipping resume", extra={"event": "resume_skipped"}
            )
            return
        if execution.state in ExecutionManager.TERMINAL_STATES:
            # Settled while this resume was queued (e.g. /cancel after /resume):
            # driving it would finalize it again and overwrite "cancelled".
            logger.info(
                "Execution is already %s; not resuming",
                execution.state,
                extra={"event": "resume_skipped", "state": execution.state},
            )
            return

        pipeline_name = execution.pipeline_name

        pipeline = pipeline_registry.get(pipeline_name)
        if not pipeline:
            logger.warning(
                "Pipeline not in registry, marking execution as failed",
                extra={"event": "resume_pipeline_missing", "pipeline_name": pipeline_name},
            )
            self.execution_manager.update_execution_state(
                execution_id,
                ExecutionState.FAILED,
                error_message=(
                    f"Pipeline '{pipeline_name}' not found in registry during recovery"
                    f"{pipeline_registry.describe_missing(pipeline_name)}"
                ),
            )
            return

        if not execution.plan_complete and not self._recover_plan(execution_id):
            return
        self.execution_manager.db.refresh(execution)

        # Nothing unfinished: settle the final state from the job rows.
        counts = self.job_manager.get_job_counts(execution_id)
        unfinished = (
            counts[JobState.PENDING] + counts[JobState.DISPATCHED] + counts[JobState.RUNNING]
        )
        if unfinished == 0:
            logger.info(
                "Execution has no unfinished jobs, syncing state",
                extra={"event": "resume_nothing_to_do", "jobs_total": counts["total"]},
            )
            seen = count_columns(counts)
            self._finalize_execution_state(
                execution_id,
                counts["total"],
                (seen["jobs_dispatched"], seen["jobs_completed"], seen["jobs_failed"]),
            )
            return

        # The rate the plan resolved is persisted on the execution, None meaning unlimited:
        # it is final. define_rate_limit may read what the stored params do not hold (keys
        # define_source added, a push run's records). Only an execution planned before the
        # rate was persisted (neither mode nor records_count set) resolves it again.
        planned_rate_saved = execution.mode is not None or execution.records_count is not None
        if planned_rate_saved and rate_limit_override is None:
            effective_rate_limit = execution.rate_limit
        else:
            params: Dict[str, Any] = dict(execution.runtime_params or {})
            if hasattr(pipeline, "apply_defaults"):
                params = pipeline.apply_defaults(params)
            effective_rate_limit = resolve_rate_limit(
                pipeline, params, override=rate_limit_override, persisted=execution.rate_limit
            )

        logger.info(
            "Resuming execution: %d pending, %d in flight",
            counts[JobState.PENDING],
            counts[JobState.DISPATCHED] + counts[JobState.RUNNING],
            extra={
                "event": "execution_resume",
                "jobs_pending": counts[JobState.PENDING],
                "jobs_in_flight": counts[JobState.DISPATCHED] + counts[JobState.RUNNING],
            },
        )
        drive_counts = self._drive_execution(execution_id, pipeline_name, effective_rate_limit)
        if drive_counts is None:
            return  # handed over to the next manager (dispatch_handed_over)
        dispatched, completed, failed = drive_counts
        logger.info(
            "Resumed execution drive ended: %d dispatched, %d completed, %d failed",
            dispatched,
            completed,
            failed,
            extra={
                "event": "execution_drive_end",
                "jobs_dispatched": dispatched,
                "jobs_completed": completed,
                "jobs_failed": failed,
            },
        )

    @bind_log_context("execution_id")
    def fail_abandoned_plan(self, execution_id: str) -> bool:
        """Fail an execution whose planner is gone, if its planning lease can be taken.

        Startup recovery and the supervisor both end such a run here. False, and nothing
        changed, while a planner holds a fresh lease or if planning finished meanwhile.
        """
        if execution_id in live_plans:
            return False
        recovery_id = f"recover:{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        manager = self.execution_manager
        if not manager.claim_driver(execution_id, recovery_id, drive_loop.DRIVER_LEASE_SECONDS):
            return False
        try:
            manager.db.expire_all()
            execution = manager.get_execution(execution_id)
            # Read again now that the lease is ours: a planner sets plan_complete before it
            # releases the lease, so a plan that just finished shows here.
            if execution is None or execution.plan_complete:
                return False
            if execution.state not in (ExecutionState.PENDING, ExecutionState.RUNNING):
                return False
            saved = self.job_manager.get_job_counts(execution_id)["total"]
            # A fragment of a plan is never run, so its jobs are not left pending. They go
            # first: a run already failed when the database goes away is not looked at again.
            self.job_manager.cancel_unstarted_jobs(execution_id)
            failed = manager.update_execution_state(
                execution_id,
                ExecutionState.FAILED,
                error_message=(
                    f"The manager stopped while planning this execution ({saved} of its "
                    "jobs had been saved, none dispatched). A plan cannot be continued; "
                    "run it again."
                ),
                from_states=(ExecutionState.PENDING, ExecutionState.RUNNING),
                notify=False,
            )
            if failed is None:
                return False
            manager.notify_terminal(execution_id, ExecutionState.FAILED)
        finally:
            manager.release_driver(execution_id, recovery_id)
        logger.warning(
            "Execution was abandoned mid-plan (%d jobs saved); marked failed",
            saved,
            extra={"event": "plan_abandoned", "jobs_total": saved},
        )
        return True

    @bind_log_context("execution_id")
    def _recover_plan(self, execution_id: str) -> bool:
        """Deal with an execution whose planning had not finished when we looked.

        The jobs saved so far are a fragment of the plan and the source's position
        cannot be recovered, so a plan can't be continued. But a manager that is still
        planning (this pod's neighbour, or the old pod during a rollout) looks the same
        until its lease says otherwise. So: wait while the planning lease is fresh, and
        once it is gone — and the execution is older than one lease, so a record
        created a moment ago is not mistaken for an orphan — fail the execution with a
        message saying so, instead of dispatching the fragment.

        Returns:
            True if planning finished while we waited (carry on resuming the execution),
            False if there is nothing left to resume (failed here, or settled elsewhere).
        """
        announced = False
        stale_lease = None  # the heartbeat of the lease found stale on the last look
        while True:
            self.execution_manager.db.expire_all()
            execution = self.execution_manager.get_execution(execution_id)
            if execution is None or execution.state not in (
                ExecutionState.PENDING,
                ExecutionState.RUNNING,
            ):
                return False
            if execution.plan_complete:
                return True
            age = (
                datetime.now(timezone.utc).replace(tzinfo=None) - execution.created_at
            ).total_seconds()
            # Two looks must find the same old lease: right after a database outage a live
            # planner's looks stale until its next heartbeat.
            lease = (execution.driver_id, execution.driver_heartbeat_at)
            if (
                age >= drive_loop.DRIVER_LEASE_SECONDS
                and (lease == stale_lease or execution.driver_id is None)
                and self.fail_abandoned_plan(execution_id)
            ):
                return False
            stale_lease = lease
            if not announced:
                logger.info(
                    "Execution is still being planned (or was just created); "
                    "waiting to see whether its planner is alive",
                    extra={"event": "plan_waiting"},
                )
                announced = True
            self._rollback()  # hold no connection while waiting
            time.sleep(drive_loop.DRIVER_RETRY_SECONDS)
