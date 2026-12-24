"""
ReflowManager - Central coordinator for pipeline execution.

This is a slim coordinator that composes the following modules:
- ExecutionManager: Execution records management
- JobManager: Job payload and checkpoint tracking (unified)
- RateLimiter: Token bucket rate limiting
- BaseDispatcher: job dispatch (Kafka or local)
- PipelineRunner: Pipeline execution
"""

import logging
from typing import Any, Dict, List, NamedTuple, Optional, Tuple, Union
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.rate_limiter import RateLimiter, change_rate_limits
from reflowfy.reflow_manager.dispatcher import KafkaDispatcher
from reflowfy.reflow_manager.local_dispatcher import LocalDispatcher
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.reflow_manager import drive_loop
from reflowfy.reflow_manager.job_history import finished_per_minute
from reflowfy.store.states import ExecutionState, JobState, jobs_dispatched

logger = logging.getLogger(__name__)


class CancelResult(NamedTuple):
    """What cancelling an execution did."""

    execution: Execution
    cancelled_jobs: int


class ReflowManager:
    """
    Central manager for pipeline execution state and rate limiting.

    This is a coordinator class that composes specialized managers
    for execution, job tracking, rate limiting, dispatch, and pipeline running.
    """

    def __init__(
        self,
        db_session: Session,
        kafka_bootstrap_servers: str = "localhost:9092",
        kafka_topic: str = "reflow.jobs",
        execution_mode: str = "distributed",  # "distributed" or "local"
        # SASL Authentication
        kafka_security_protocol: Optional[str] = None,
        kafka_sasl_mechanism: Optional[str] = None,
        kafka_sasl_username: Optional[str] = None,
        kafka_sasl_password: Optional[str] = None,
    ):
        """
        Initialize ReflowManager.

        Args:
            db_session: SQLAlchemy database session
            kafka_bootstrap_servers: Kafka broker addresses
            kafka_topic: Topic for job dispatch
            execution_mode: "distributed" (Kafka) or "local" (In-process)
            kafka_security_protocol: SASL security protocol (e.g., "SASL_PLAINTEXT")
            kafka_sasl_mechanism: SASL mechanism (e.g., "SCRAM-SHA-256")
            kafka_sasl_username: SASL username
            kafka_sasl_password: SASL password
        """
        self.db = db_session
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.execution_mode = execution_mode

        # Initialize component managers
        self.execution_manager = ExecutionManager(db_session)
        self.job_manager = JobManager(db_session)
        self.rate_limiter = RateLimiter(db_session)

        # Select dispatcher based on mode
        if execution_mode == "local":
            logger.debug(
                "ReflowManager initialized in LOCAL mode (in-process dispatch)",
                extra={"event": "manager_init"},
            )
            self.dispatcher: Union[LocalDispatcher, KafkaDispatcher] = LocalDispatcher(
                self.rate_limiter
            )
        else:
            logger.debug(
                "ReflowManager initialized in DISTRIBUTED mode (Kafka: %s)",
                kafka_bootstrap_servers,
                extra={"event": "manager_init"},
            )
            self.dispatcher = KafkaDispatcher(
                kafka_bootstrap_servers,
                kafka_topic,
                self.rate_limiter,
                security_protocol=kafka_security_protocol,
                sasl_mechanism=kafka_sasl_mechanism,
                sasl_username=kafka_sasl_username,
                sasl_password=kafka_sasl_password,
            )

        self.pipeline_runner = PipelineRunner(
            self.execution_manager,
            self.job_manager,
            self.dispatcher,
        )

    # ===== Execution Management (delegated) =====

    def create_execution(
        self,
        execution_id: str,
        pipeline_name: str,
        runtime_params: Optional[Dict[str, Any]] = None,
        rate_limit: Optional[float] = None,
        parent_execution_id: Optional[str] = None,
        record_rate_limit: Optional[float] = None,
        triggered_by: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> Execution:
        return self.execution_manager.create_execution(
            execution_id,
            pipeline_name,
            runtime_params,
            rate_limit,
            parent_execution_id=parent_execution_id,
            record_rate_limit=record_rate_limit,
            triggered_by=triggered_by,
            reason=reason,
        )

    def get_execution(self, execution_id: str) -> Optional[Execution]:
        return self.execution_manager.get_execution(execution_id)

    def pause_execution(self, execution_id: str) -> Optional[Execution]:
        return self.execution_manager.pause_execution(execution_id)

    def resume_execution(self, execution_id: str) -> Optional[Execution]:
        return self.execution_manager.resume_execution(execution_id)

    # ===== Job/Checkpoint Management (delegated to unified JobManager) =====

    def cancel_execution(self, execution_id: str) -> Optional["CancelResult"]:
        """Cancel an execution: stop dispatching and planning, cancel every job no worker
        has started. Jobs already running finish. None if it is unknown or already finished."""
        execution = self.execution_manager.cancel_execution(execution_id, notify=False)
        if not execution:
            return None
        cancelled = self.job_manager.cancel_unstarted_jobs(execution_id, only_if_ended=True)
        # After the jobs: the lifecycle hooks' summary counts them as cancelled.
        self.execution_manager.notify_terminal(execution_id, ExecutionState.CANCELLED)
        return CancelResult(execution=execution, cancelled_jobs=cancelled)

    def retry_failed(
        self, execution_id: str, error_contains: Optional[str], error_type: Optional[str]
    ) -> Tuple[int, bool]:
        """Requeue a run's failed jobs and open the run again, in one commit: how many
        jobs, and whether the run had ended (so it needs a new loop; an open one's loop
        cannot settle while a job is pending)."""
        self.job_manager.lock_execution(execution_id)
        requeued = self.job_manager.requeue_failed(execution_id, error_contains, error_type)
        reopened = requeued > 0 and self.execution_manager.reopen_execution(execution_id)
        self.db.commit()
        return requeued, bool(reopened)

    def force_fail_execution(
        self, execution_id: str, error_message: Optional[str]
    ) -> Optional["CancelResult"]:
        """Fail an execution by hand, cancelling every job no worker has started, as
        :meth:`cancel_execution` does. They stayed ``pending`` with no loop to run them:
        ``/resume`` said "not paused", ``/retry-failed`` requeued none, ``/cancel`` said
        "already finished". None if it is unknown or already finished."""
        execution = self.execution_manager.update_execution_state(
            execution_id, ExecutionState.FAILED, error_message, notify=False
        )
        if not execution:
            return None
        cancelled = self.job_manager.cancel_unstarted_jobs(execution_id, only_if_ended=True)
        self.execution_manager.notify_terminal(execution_id, ExecutionState.FAILED)
        return CancelResult(execution=execution, cancelled_jobs=cancelled)

    # ===== Pipeline Execution (delegated) =====

    def change_rate_limits(
        self, execution_id: str, changes: Dict[str, Optional[float]]
    ) -> Dict[str, Any]:
        """Change a running execution's rates (see :func:`rate_limiter.change_rate_limits`)."""
        return change_rate_limits(self.db, execution_id, changes)

    def run_pipeline_jobs(
        self,
        execution_id: str,
        pipeline_name: str,
        runtime_params: Dict[str, Any],
        rate_limit_override: Optional[float] = None,
        enable_duplicate_records: Optional[bool] = None,
    ) -> None:
        return self.pipeline_runner.run_pipeline_jobs(
            execution_id,
            pipeline_name,
            runtime_params,
            rate_limit_override,
            enable_duplicate_records,
        )

    # ===== Statistics =====

    def get_execution_stats(self, execution_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed execution statistics."""
        execution = self.get_execution(execution_id)
        if not execution:
            return None

        # Get total job counts from jobs table
        job_counts = self.job_manager.get_job_counts(execution_id)

        checkpoints = self._get_batch_checkpoint_stats(execution_id)

        # Find current checkpoint (first non-completed batch)
        current_checkpoint = None
        for cp in checkpoints:
            if cp["state"] != JobState.COMPLETED:
                current_checkpoint = cp["batch_number"]
                break

        # If all completed, current_checkpoint is the last one
        if current_checkpoint is None and checkpoints:
            current_checkpoint = len(checkpoints)

        return {
            "execution_id": execution.execution_id,
            "pipeline_name": execution.pipeline_name,
            "state": execution.state,
            "total_jobs": execution.total_jobs,
            "jobs_dispatched": jobs_dispatched(job_counts),
            "jobs_pending": job_counts.get(JobState.PENDING, 0),
            # Pending, waiting for a job_retry backoff to pass (included in jobs_pending).
            "jobs_retry_scheduled": self.job_manager.count_scheduled_retries(execution_id),
            "jobs_running": job_counts.get(JobState.RUNNING, 0),
            # The drive loop's window of jobs dispatched or running at once, and how many
            # finished in each of the last 30 minutes (oldest first).
            "max_in_flight": drive_loop.MAX_IN_FLIGHT_JOBS,
            "jobs_per_minute": finished_per_minute(self.db, execution_id),
            "jobs_cancelled": job_counts.get(JobState.CANCELLED, 0),
            "jobs_completed": job_counts.get(JobState.COMPLETED, 0),
            "jobs_failed": job_counts.get(JobState.FAILED, 0),
            # From the jobs, like the counts above: the row's counter is written only
            # when the drive loop stores its counts.
            "deduplicated_jobs": job_counts.get(JobState.DEDUPLICATED, 0),
            "current_checkpoint": current_checkpoint,
            "created_at": execution.created_at.isoformat() if execution.created_at else None,
            "updated_at": execution.updated_at.isoformat() if execution.updated_at else None,
            "completed_at": execution.completed_at.isoformat() if execution.completed_at else None,
            "started_at": execution.started_at.isoformat() if execution.started_at else None,
            "error_message": execution.error_message,
            "runtime_params": execution.public_params(),
            "rate_limit": execution.rate_limit,
            "record_rate_limit": execution.record_rate_limit,
            # What the record rate limit did to the jobs so far (None: none sent under one).
            "record_rate": (
                self.job_manager.record_rate_totals(execution_id)
                if execution.record_rate_limit is not None
                else None
            ),
            # When PATCH /executions/{id}/rate-limit last changed a rate (None: never).
            "rate_limit_changed_at": (
                execution.rate_limit_changed_at.isoformat()
                if execution.rate_limit_changed_at
                else None
            ),
            # Completed with nothing from the source (no jobs, or 0 records fetched).
            "no_data": bool(execution.no_data),
            "parent_execution_id": execution.parent_execution_id,
            "depth": execution.depth or 0,
            "mode": execution.mode,
            # What started the run (store.states.ExecutionTrigger; None on older rows).
            "triggered_by": execution.triggered_by,
            "reason": execution.reason,
            "plan_complete": bool(execution.plan_complete),
            **execution.record_counts(),
            # Runs its jobs asked for (start_pipeline / pipeline_destination).
            "child_pipelines": self._child_pipelines(execution_id),
            # Lifecycle hooks: when they fired (once the execution ended) and
            # what failed in them. Never part of the execution's own state.
            "hooks": {
                "fired_at": (
                    execution.hooks_fired_at.isoformat() if execution.hooks_fired_at else None
                ),
                "finished_at": (
                    execution.hooks_finished_at.isoformat() if execution.hooks_finished_at else None
                ),
                "error": execution.hook_error,
            },
            "checkpoints": checkpoints,
        }

    def _child_pipelines(self, execution_id: str, limit: int = 100) -> Dict[str, Any]:
        """The runs this execution's jobs started: counts by status, and the first
        ``limit`` requests (``pipeline_starts`` rows, records as a count) with the
        child execution's state once it exists."""
        from sqlalchemy import func

        from reflowfy.reflow_manager.redaction import public_row
        from reflowfy.store.models import PipelineStart

        counts: Dict[str, int] = {}
        for status, count in (
            self.db.query(PipelineStart.status, func.count())
            .filter(PipelineStart.parent_execution_id == execution_id)
            .group_by(PipelineStart.status)
            .all()
        ):
            counts[status] = count
        rows = (
            self.db.query(PipelineStart, Execution.state)
            .outerjoin(Execution, Execution.execution_id == PipelineStart.execution_id)
            .filter(PipelineStart.parent_execution_id == execution_id)
            .order_by(PipelineStart.created_at, PipelineStart.execution_id)
            .limit(limit)
            .all()
        )
        runs: List[Dict[str, Any]] = []
        for start, state in rows:
            run = public_row(start)
            run["state"] = state
            runs.append(run)
        return {"counts": counts, "runs": runs}

    def _get_batch_checkpoint_stats(self, execution_id: str) -> List[Dict[str, Any]]:
        """Get stats grouped by batch_number using unified Job table."""
        from reflowfy.store.models import Job
        from sqlalchemy import func, case

        # Query unified Job table directly
        results = (
            self.db.query(
                Job.batch_number,
                func.count(Job.job_id).label("total_jobs"),
                func.sum(case((Job.state == JobState.PENDING, 1), else_=0)).label("pending"),
                func.sum(case((Job.state == JobState.COMPLETED, 1), else_=0)).label("completed"),
                func.sum(case((Job.state == JobState.DEDUPLICATED, 1), else_=0)).label(
                    "deduplicated"
                ),
                func.sum(case((Job.state == JobState.FAILED, 1), else_=0)).label("failed"),
            )
            .filter(Job.execution_id == execution_id, Job.batch_number.isnot(None))
            .group_by(Job.batch_number)
            .order_by(Job.batch_number)
            .all()
        )

        batches: List[Dict[str, Any]] = []
        for row in results:
            # Determine batch state. A deduplicated job is finished too: its records were
            # already sent.
            done = (row.completed or 0) + (row.deduplicated or 0)
            if row.failed and row.failed > 0:
                state = "failed"
            elif done == row.total_jobs:
                state = "completed"
            elif done > 0:
                state = "in_progress"
            else:
                state = "pending"

            batches.append(
                {
                    "batch_number": row.batch_number,
                    "total_jobs": row.total_jobs,
                    "pending": row.pending or 0,
                    "completed": row.completed or 0,
                    "failed": row.failed or 0,
                    "state": state,
                }
            )

        return batches
