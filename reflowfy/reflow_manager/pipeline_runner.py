"""Pipeline execution runner for ReflowManager: planning (Phase 1) and the class.

``PipelineRunner`` = planning (here) + resume/recovery (``recovery``) + the dispatch
loop (``drive_loop``), one class per concern stacked by inheritance.
"""

import json
import logging
import os
import socket
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List, Optional

from opentelemetry.trace import SpanContext
from sqlalchemy.orm import Session

from reflowfy.core.exceptions import pipeline_step
from reflowfy.core.serialization import to_json_safe
from reflowfy.core.spans import PLAN_KIND, OpenSpan, open_root
from reflowfy.core.planning import ResolvedPlan
from reflowfy.execution.job_runner import plan_slices
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.observability import metrics
from reflowfy.observability.context import bind_log_context
from reflowfy.observability.tracing import inject_trace_context, linked_span
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.lease_keeper import LeaseKeeper, live_plans, renew_every
from reflowfy.reflow_manager.local_dispatcher import LocalDispatcher
from reflowfy.store.models import PipelineStart
from reflowfy.store.states import ExecutionState

from reflowfy.reflow_manager import drive_loop
from reflowfy.reflow_manager.rate_limiter import resolve_rate_limit, resolve_record_rate_limit
from reflowfy.reflow_manager.recovery import Recovery

logger = logging.getLogger(__name__)

# Planning granularity. Phase 1 writes jobs to the database this many at a time
# (planning stays streaming) and tags each with a batch_number, which the stats
# endpoint reports as "checkpoints". It no longer gates dispatch.
CHECKPOINT_BATCH_SIZE = int(os.getenv("CHECKPOINT_BATCH_SIZE", "1000"))
# The buffered jobs are also written once their payloads reach this many bytes. They go in
# one INSERT, and PostgreSQL needs about three times a statement's size to parse and run
# it: 1000 jobs that carry their records (200 of 2 KB each) were one 400 MB statement and
# took 1.2 GB in the server. A job larger than this is written alone.
PLAN_FLUSH_BYTES = 4 * 1024 * 1024


def _iter_plan(
    pipeline_name: str, slices: Iterator[Any], before_next: Callable[[], None] = lambda: None
) -> Iterator[Any]:
    """Yield planned jobs, naming ``define_jobs`` when the plan itself raises.

    A ``define_jobs`` that ``yield``s runs its body here, during Phase 1, not at
    ``resolve()`` time — so the ``pipeline_step`` wrapper around the call in
    :meth:`AbstractPipeline.resolve` never sees the user's code fail. Only the
    step that advances the plan is wrapped: the caller's loop body writes to the
    database, and those errors are not the user's planning code. ``before_next`` runs
    before each step: a source can take minutes to give the next slice, so the caller
    gives its pooled database connection back there.
    """
    iterator = iter(slices)
    while True:
        before_next()
        with pipeline_step("define_jobs", pipeline_name):
            try:
                item = next(iterator)
            except StopIteration:
                return
        yield item


JOB_SCHEMA_VERSION = 2


def build_job_payload(
    execution_id: str,
    job_id: str,
    pipeline_name: str,
    sub_source: Any,
    metadata: Dict[str, Any],
    dedup_check: bool = False,
    job_params: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Assemble the v2 worker job message for one narrowed sub-source.

    The current span's W3C traceparent (the run's ``plan``) is injected into metadata so
    the job's own trace can link back to it across the Kafka hop (additive; no schema bump).

    ``job_params`` is what the plan attached to this job alone (see
    :func:`reflowfy.job`), carried separately from the merged runtime_params in
    metadata because content deduplication has to tell two jobs apart by it —
    the merged view also holds execution-wide params, which are identical
    across jobs (additive; no schema bump).
    """
    enriched_metadata = dict(metadata)
    inject_trace_context(enriched_metadata)
    return {
        "schema_version": JOB_SCHEMA_VERSION,
        "execution_id": execution_id,
        "job_id": job_id,
        "pipeline_name": pipeline_name,
        "source": SourceFactory.serialize(sub_source, pipeline_name=pipeline_name),
        "dedup_check": dedup_check,
        "job_params": job_params or {},
        "metadata": enriched_metadata,
    }


PLAN_HEARTBEAT_SECONDS = 10.0


class _PlanLease(LeaseKeeper):
    """The planning lease of one execution, kept alive from a thread.

    Planning blocks the manager for as long as the source needs to enumerate its
    result set (about 40 s for 2M Elasticsearch docs, minutes for much larger ones),
    so the heartbeat cannot come from the planner itself. While the lease is fresh
    no other manager treats the execution as abandoned; once the planner dies the
    heartbeat stops, and recovery can tell (see :meth:`PipelineRunner._recover_plan`).
    """

    label = "Planning"
    error_event = "plan_heartbeat_error"

    def __init__(self, bind: Any, execution_id: str):
        super().__init__(
            bind,
            execution_id,
            f"plan:{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}",
            renew_every(drive_loop.DRIVER_LEASE_SECONDS, PLAN_HEARTBEAT_SECONDS),
        )
        self._claimed = False
        self._stopped = False

    def start(self) -> None:
        """Claim the lease and start heartbeating. Best effort: planning goes ahead if
        the database refuses, and the next heartbeat claims the lease instead."""
        live_plans.add(self._execution_id)
        try:
            with Session(bind=self._bind) as session:
                self._renew(ExecutionManager(session))
        except Exception:
            logger.warning(
                "Could not take the planning lease; will retry",
                exc_info=True,
                extra={"event": "plan_lease_error", "execution_id": self._execution_id},
            )
        super().start()

    def _renew(self, manager: ExecutionManager) -> None:
        if self._claimed:
            super()._renew(manager)
        else:
            self._claimed = manager.claim_driver(
                self._execution_id, self._owner, drive_loop.DRIVER_LEASE_SECONDS
            )

    def stop(self) -> None:
        """Stop heartbeating and release the lease (the drive loop takes its own)."""
        if self._stopped:
            return
        self._stopped = True
        super().stop()
        live_plans.discard(self._execution_id)
        try:
            with Session(bind=self._bind) as session:
                ExecutionManager(session).release_driver(self._execution_id, self._owner)
        except Exception:
            logger.warning(
                "Could not release the planning lease",
                exc_info=True,
                extra={"event": "plan_lease_error", "execution_id": self._execution_id},
            )


def _execution_depth(execution_manager: Any, execution_id: str) -> int:
    """The execution's ``depth`` (0 when unknown)."""
    try:
        row = execution_manager.get_execution(execution_id)
    except Exception:  # a depth is advisory: planning must not fail over it
        logger.debug("Execution depth not read", exc_info=True, extra={"event": "depth_unread"})
        return 0
    depth: Any = getattr(row, "depth", 0)
    return depth if isinstance(depth, int) and depth > 0 else 0


def _asking_job_span(db: Session, execution_id: str) -> Optional[SpanContext]:
    """The span of the job that asked for this child run, kept on its start request."""
    traceparent = (
        db.query(PipelineStart.traceparent)
        .filter(PipelineStart.execution_id == execution_id)
        .scalar()
    )
    return linked_span({"traceparent": traceparent}) if traceparent else None


class PipelineRunner(Recovery):
    """Executes pipelines by splitting jobs and dispatching to Kafka.

    Coordinates between:
    - ExecutionManager for execution records
    - JobManager for job payload and checkpoint tracking (unified)
    - BaseDispatcher (Kafka or local) for dispatch
    """

    @bind_log_context("execution_id", "pipeline_name")
    def run_pipeline_jobs(
        self,
        execution_id: str,
        pipeline_name: str,
        runtime_params: Dict[str, Any],
        rate_limit_override: Optional[float] = None,
        enable_duplicate_records: Optional[bool] = None,
    ) -> None:
        """
        Dispatch pipeline jobs for an existing execution.

        Used by background tasks when execution already exists.

        Args:
            execution_id: Existing execution identifier
            pipeline_name: Name of the registered pipeline
            runtime_params: Runtime parameters for the pipeline
            rate_limit_override: Optional override for jobs per minute
            enable_duplicate_records: True = every record is sent (default);
                False = each record is sent at most once per destination.
                None falls back to the pipeline's own enable_duplicate_records setting.

        Planning (resolving the source and saving every job) holds a heartbeated lease
        on the execution; ``executions.plan_complete`` flips to true once the last job
        is saved. A manager killed in between leaves ``plan_complete`` false, and
        recovery then fails the execution instead of dispatching a fragment of its plan.
        """
        lease = _PlanLease(self.execution_manager.db.get_bind(), execution_id)
        lease.start()
        plan_span = open_root("plan", PLAN_KIND, pipeline=pipeline_name, execution_id=execution_id)
        try:
            self._plan_and_dispatch(
                execution_id,
                pipeline_name,
                runtime_params,
                rate_limit_override,
                enable_duplicate_records,
                lease,
                plan_span,
            )
        finally:
            plan_span.close()
            lease.stop()

    def _stopped_while_planning(self, execution_id: str, plan_span: OpenSpan) -> bool:
        """Whether the run was cancelled or force-failed: its saved jobs are cancelled then."""
        if self._execution_state(execution_id) not in (
            ExecutionState.CANCELLED,
            ExecutionState.FAILED,
        ):
            return False
        cancelled_jobs = self.job_manager.cancel_unstarted_jobs(execution_id, only_if_ended=True)
        logger.info(
            "Execution was stopped while planning (%d jobs cancelled); planning aborted",
            cancelled_jobs,
            extra={"event": "plan_aborted", "jobs_cancelled": cancelled_jobs},
        )
        plan_span.close(aborted=True)
        return True

    @bind_log_context("execution_id", "pipeline_name")
    def _plan_and_dispatch(
        self,
        execution_id: str,
        pipeline_name: str,
        runtime_params: Dict[str, Any],
        rate_limit_override: Optional[float],
        enable_duplicate_records: Optional[bool],
        plan_lease: "_PlanLease",
        plan_span: OpenSpan,
    ) -> None:
        """Phase 1 (plan: save every job) then Phase 2 (dispatch until done)."""
        from reflowfy.core.execution_context import ExecutionContext
        from reflowfy.core.registry import pipeline_registry

        pipeline = pipeline_registry.get(pipeline_name)
        if not pipeline:
            raise ValueError(
                f"Pipeline '{pipeline_name}' not found in registry"
                f"{pipeline_registry.describe_missing(pipeline_name)}"
            )

        # Count the execution here (the convergence point for both the API /run
        # path and run_pipeline / scheduler paths).
        mode = "local" if isinstance(self.dispatcher, LocalDispatcher) else "distributed"
        metrics.pipeline_executions_total.labels(pipeline=pipeline_name, mode=mode).inc()
        self.execution_manager.set_mode(execution_id, mode)
        logger.info(
            "Execution runs in %s mode", mode, extra={"event": "execution_mode", "mode": mode}
        )

        # Resolve effective duplicate setting: API override > pipeline default
        if enable_duplicate_records is None:
            enable_duplicate_records = getattr(pipeline, "enable_duplicate_records", True)

        # Defaults applied and validated; define_source may add keys to plan.params.
        resolved: ResolvedPlan = pipeline.resolve(runtime_params)

        logger.info("Job dispatch starting", extra={"event": "plan_start"})

        # pending -> running, compare-and-set: a /cancel (or PATCH failed) that landed
        # while the execution was still pending used to be overwritten here, and the
        # cancelled run went ahead in full. A pause is kept: planning goes on, nothing is
        # dispatched until /resume (the drive loop only sends while running).
        if (
            self.execution_manager.update_execution_state(
                execution_id, ExecutionState.RUNNING, from_states=(ExecutionState.PENDING,)
            )
            is None
        ):
            state = self._execution_state(execution_id)
            if state != ExecutionState.PAUSED:
                logger.info(
                    "Execution is %s before planning started; not planning it",
                    state,
                    extra={"event": "plan_aborted", "state": state, "jobs_cancelled": 0},
                )
                plan_span.close(aborted=True)
                return
            logger.info(
                "Execution was paused before planning started; planning it, dispatch waits "
                "for /resume",
                extra={"event": "plan_paused"},
            )

        enriched_params = resolved.params

        context = ExecutionContext(
            execution_id=execution_id,
            pipeline_name=pipeline_name,
            runtime_params=enriched_params,
        )

        # Saved with the execution by whoever started it: a request, the DLQ, start_pipeline.
        saved_rate = self.execution_manager.get_rate_limit(execution_id)
        saved_record_rate = self.execution_manager.get_record_rate_limit(execution_id)
        # define_rate_limit and define_record_rate_limit are user code: they may be slow.
        self._release_connection()
        # The rate it runs at, persisted so a resume (manager restart, /resume) reuses it.
        effective_rate_limit = resolve_rate_limit(
            pipeline, enriched_params, override=rate_limit_override, persisted=saved_rate
        )
        # Records per minute, applied by the workers: every job carries it, and the drive
        # loop creates the run's record bucket from the saved value before dispatching.
        record_rate_limit = resolve_record_rate_limit(
            pipeline,
            enriched_params,
            persisted=saved_record_rate,
        )
        self.execution_manager.set_rate_limit(execution_id, effective_rate_limit)
        self.execution_manager.set_record_rate_limit(execution_id, record_rate_limit)

        # Automatic retries travel in each job's metadata: the worker that runs the job
        # decides, without reading the pipeline class again.
        job_retry = getattr(pipeline, "job_retry", None)
        job_retry_dict = job_retry.to_dict() if job_retry is not None else None
        # A run started by start_pipeline is that many pipelines deep: its jobs carry it,
        # so a start_pipeline call can refuse to go past PIPELINE_START_MAX_DEPTH.
        pipeline_depth = _execution_depth(self.execution_manager, execution_id)
        if pipeline_depth and plan_span.span.is_recording():
            plan_span.follows(_asking_job_span(self.execution_manager.db, execution_id))

        logger.info(
            "Splitting source data into jobs (rate: %s/min)",
            effective_rate_limit,
            extra={
                "event": "plan_split",
                "rate_limit": effective_rate_limit,
                "record_rate_limit": record_rate_limit,
            },
        )

        # Phase 1: Stream all jobs to database (not RAM)
        logger.debug("Phase 1: saving jobs to database", extra={"event": "plan_save"})
        batch_number = 1
        job_count = 0
        current_job_ids: List[str] = []
        job_rows: List[Dict[str, Any]] = []
        buffered_bytes = 0
        plan_bytes = 0

        plan = _iter_plan(
            pipeline_name, plan_slices(resolved.jobs, enriched_params), self._release_connection
        )
        last_state_check = 0.0
        for planned in plan:
            # A cancelled (or force-failed) execution must not keep planning: a plan can take
            # minutes to hours, and its jobs would just be cancelled again as they are saved.
            # The check cannot interrupt a source call that blocks (the enumeration before the
            # first slice); it takes effect as soon as that returns.
            if time.time() - last_state_check >= 1.0:
                last_state_check = time.time()
                if self._stopped_while_planning(execution_id, plan_span):
                    return
            context.batch_number = batch_number
            context_dict = context.to_dict()
            # The execution's params (minus execution-only ones such as a PushPipeline's records)
            # with this job's own merged over them.
            job_params = resolved.job_params(planned)
            context_dict["runtime_params"] = job_params
            metadata = {**context_dict, "source_metadata": None}
            if job_retry_dict is not None:
                metadata["job_retry"] = job_retry_dict
            if pipeline_depth:
                metadata["pipeline_depth"] = pipeline_depth
            if record_rate_limit is not None:
                metadata["record_rate_limit"] = record_rate_limit

            dedup_check = not enable_duplicate_records
            job_id = str(uuid.uuid4())

            job_payload = build_job_payload(
                execution_id,
                job_id,
                pipeline_name,
                planned.source,
                metadata,
                dedup_check=dedup_check,
                job_params=planned.params,
            )
            job_payload = to_json_safe(job_payload)
            payload_bytes = len(json.dumps(job_payload))
            if job_rows and buffered_bytes + payload_bytes > PLAN_FLUSH_BYTES:
                self.job_manager.create_jobs(job_rows)
                job_rows = []
                buffered_bytes = 0

            job_rows.append(
                {
                    "execution_id": execution_id,
                    "job_id": job_id,
                    "job_payload": job_payload,
                    "batch_number": batch_number,
                }
            )
            buffered_bytes += payload_bytes
            plan_bytes += payload_bytes
            current_job_ids.append(job_id)
            job_count += 1
            if len(current_job_ids) >= CHECKPOINT_BATCH_SIZE:
                # Flush per checkpoint batch so planning stays streaming: the
                # buffer never holds more than one batch of job payloads.
                self.job_manager.create_jobs(job_rows)
                job_rows = []
                buffered_bytes = 0
                batch_number += 1
                current_job_ids = []

        # The last batch counts only if it holds jobs: after a flush at exactly
        # CHECKPOINT_BATCH_SIZE (or with no jobs at all) batch_number is one ahead.
        total_batches = batch_number if job_rows else batch_number - 1
        self.job_manager.create_jobs(job_rows)
        # A cancel since the last check cancelled the jobs it saw, not the ones just saved.
        if self._stopped_while_planning(execution_id, plan_span):
            return

        # Set total_jobs correctly (once, after all jobs saved)
        self._set_total_jobs(execution_id, job_count)
        # The plan is whole: from here on a restarted manager may safely dispatch it.
        self.execution_manager.mark_plan_complete(execution_id, distributed=mode == "distributed")
        plan_lease.stop()
        # The dispatch loop below can run for hours; the plan ends here.
        plan_span.close(
            jobs_planned=job_count,
            rate_limit=effective_rate_limit,
            record_rate_limit=record_rate_limit,
        )
        logger.info(
            "Saved %d jobs to database in %d batches",
            job_count,
            total_batches,
            extra={
                "event": "plan_complete",
                "jobs_total": job_count,
                "batches": total_batches,
                "plan_bytes": plan_bytes,
            },
        )
        if job_count == 0 and self._finish_empty_plan(execution_id, pipeline_name):
            # Nothing to move: ended here instead of driving a loop over no jobs. (If
            # that write failed, the loop below settles it, retrying database errors.)
            return
        # Each job's message gets it when sent (drive_loop._with_total_batches).
        self._total_batches[execution_id] = total_batches

        # Phase 2: keep the in-flight window full until every job has finished
        drive_counts = self._drive_execution(execution_id, pipeline_name, effective_rate_limit)
        if drive_counts is None:
            return  # handed over to the next manager (dispatch_handed_over)
        dispatched, completed, failed = drive_counts
        logger.info(
            "Execution drive ended: %d dispatched, %d completed, %d failed",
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
