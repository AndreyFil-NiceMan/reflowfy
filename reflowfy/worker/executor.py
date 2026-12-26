"""Worker job executor: runs one job message end to end.

Claims the job, rebuilds its source, runs the per-job core (``execution.job_runner``),
deduplicates and sends, then records the outcome. The row writes and dedup claims are
``job_store.JobStore``; the stats it records, ``job_stats.JobStats``.
"""

import asyncio
import os
import time
from dataclasses import dataclass, replace
import traceback
from functools import cached_property
from typing import Any, Callable, Coroutine, Dict, List, Optional, Set, cast


import httpx

from reflowfy.worker.rate_budget import BudgetClient
from reflowfy.core.async_utils import await_user_code, call_hook
from reflowfy.core.exceptions import (
    ForcedExit,
    JobTimeoutError,
    SkipJob,
    UserCodeError,
    failure_type,
    pipeline_step,
)
from reflowfy.core.health import health_reasons, unhealthy_message
from reflowfy.core.execution_context import build_flat_runtime_params_from_metadata
from reflowfy.core.delivery import delivering
from reflowfy.core.record_rate import RecordRateStopped, acknowledged_scope, delivery_scope
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.literal import literal, literal_params, unmark_records
from reflowfy.core.retry import count_retries
from reflowfy.core.secrets import mask_error_text
from reflowfy.core.spans import JOB_KIND, open_root, open_step, record_timeline
from reflowfy.core.start_buffer import (
    ORIGIN_CALL,
    ORIGIN_DEFINE_DESTINATION,
    StartBuffer,
    collect_starts,
    current_buffer,
    origin_scope,
    summarize,
)
from reflowfy.core.exceptions import DestinationUnhealthy
from reflowfy.destinations.fan_out import as_destination
from reflowfy.destinations.record import RecordDestination
from reflowfy.execution.record_rate import (
    HeldTokens,
    JobPacer,
    RateOf,
    Take,
    cached_rate_of,
    database_error_fields,
    database_give_back,
    database_rate_of,
    database_take,
    max_poll_seconds,
    tokens_for,
)
from reflowfy.execution.job_runner import (
    JobSlices,
    log_job_dropped,
    note_job_dropped,
    places_of,
    resume_job_slice_async,
    resume_whole_job_async,
    run_job_records_async,
)
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.observability import metrics
from reflowfy.observability.context import log_context
from reflowfy.observability.logging import get_logger
from reflowfy.observability.tracing import linked_span
from reflowfy.sources.step_fetch import count_fetches, job_fetches
from reflowfy.store.states import JobState
from reflowfy.store.token_bucket import Grant, record_bucket_key

from reflowfy.worker.job_stats import (
    JobStats,
    describe_outcome,
    destination_type,
    report_steps,
)
from reflowfy.worker import job_timeout
from reflowfy.worker.job_store import PAUSED_EXECUTION, ClaimAbandoned, ClaimedFor, JobWrite
from reflowfy.worker.parking import (
    JobParking,
    ParkPlan,
    can_save_untransformed,
    park_seconds,
    resume_delay,
    shrinks,
    slice_size,
    why_not_parked,
    window_size,
)

logger = get_logger("worker.executor")


def _carries_job_retry(job_payload: Dict[str, Any]) -> bool:
    """Whether the job message carries a ``job_retry`` config (not whether it parses)."""
    raw: Any = job_payload.get("metadata")
    return isinstance(raw, dict) and isinstance(cast(Dict[str, Any], raw).get("job_retry"), dict)


def _depth_of(metadata: Any) -> int:
    """How many pipelines deep the job's execution is (``pipeline_depth``; 0 if unset)."""
    if not isinstance(metadata, dict):
        return 0
    depth: Any = cast(Dict[str, Any], metadata).get("pipeline_depth")
    return depth if isinstance(depth, int) and depth > 0 else 0


def _record_rate_of(metadata: Any) -> Optional[float]:
    """The pipeline's record rate limit the job carries (records/min; None: none)."""
    if not isinstance(metadata, dict):
        return None
    rate: Any = cast(Dict[str, Any], metadata).get("record_rate_limit")
    if isinstance(rate, bool) or not isinstance(rate, (int, float)) or rate <= 0:
        return None
    return float(rate)


@dataclass
class _Resume:
    """What a resumed delivery may send: ``window`` records at most, at ``rate``."""

    window: int
    rate: Optional[float]  # records/min now; None: no limit now (or parking off)
    seconds: float  # RECORD_RATE_PARK_SECONDS


@dataclass
class _Park:
    """Where a job parks after this delivery's slice."""

    sent: int  # the job's records sent once this slice is
    total: int  # the job's records in all
    resume_in: float  # seconds until it is sent again
    plan: Optional[ParkPlan] = None  # a job transformed per slice: its saved plan


class WorkerExecutor(JobParking):
    """Executes jobs on worker nodes with async I/O.

    Responsibilities:
    1. Load transformations from registry
    2. Apply transformations to records
    3. Check destination health (async)
    4. Send to destination with retries (async)
    5. Rate limiting
    6. Update job status directly in PostgreSQL (async)
    """

    #: Told each delivery's outcome once it ends (the worker's presence row counts them).
    on_outcome: Optional[Callable[[metrics.JobOutcome], None]] = None

    #: The event loop's threads, when JOB_TIMEOUT_SECONDS is set.
    _job_threads: Optional[job_timeout.JobThreads] = None

    @cached_property
    def _left_behind(self) -> List[Callable[[], bool]]:
        """Whether each thing a timed-out job left behind still runs."""
        return []

    @staticmethod
    def record_job_metrics(pipeline: str, stats: JobStats) -> None:
        """Emit Prometheus metrics for one finished job delivery.

        A failure that ``job_retry`` sent back to the queue is ``retry_scheduled``, not
        ``failed``: the job is not over, and ``jobs_failed_total`` counts only final ones.

        # ponytail: error_type = exception class name only — never the message (cardinality).
        """
        metrics.count_job(pipeline, stats.outcome)
        duration = (stats.end_time or time.time()) - stats.start_time
        metrics.job_processing_duration_seconds.labels(pipeline=pipeline).observe(duration)
        # Only count records that actually made it through (success); a job that
        # failed at the destination has records_output set but nothing delivered.
        if stats.success and stats.records_output:
            metrics.records_processed_total.labels(pipeline=pipeline).inc(stats.records_output)
        if stats.success and stats.records_deduplicated:
            metrics.records_deduplicated_total.labels(pipeline=pipeline).inc(
                stats.records_deduplicated
            )
        if stats.record_rate_wait_seconds:
            metrics.record_rate_wait_seconds_total.labels(pipeline=pipeline).inc(
                stats.record_rate_wait_seconds
            )
        for source, fetched in stats.source_fetches.items():
            metrics.source_fetches_total.labels(pipeline=pipeline, source=source).inc(
                fetched["calls"]
            )
        for step, retries in stats.step_retries.items():
            metrics.step_retries_total.labels(pipeline=pipeline, step=step).inc(retries)
        if stats.outcome is metrics.JobOutcome.FAILED and stats.error_type:
            metrics.jobs_failed_total.labels(pipeline=pipeline, error_type=stats.error_type).inc()

    @staticmethod
    def _take_starts(stats: JobStats) -> None:
        """Move the job's start requests onto ``stats``, to be saved with its outcome."""
        starts = current_buffer()
        if starts is None or not starts.requests:
            return
        stats.pipeline_starts = starts.grouped()
        stats.started_pipelines = summarize(stats.pipeline_starts)

    @staticmethod
    def _drop_starts(pipeline_name: str, why: str) -> None:
        """The job ends without starting the pipelines it asked for: say so, and count it."""
        starts = current_buffer()
        if starts is None or not starts.requests:
            return
        dropped = summarize(starts.grouped())
        logger.info(
            "Not starting %s: %s",
            ", ".join(sorted(dropped)),
            why,
            extra={"event": "pipeline_starts_dropped", "targets": sorted(dropped), "reason": why},
        )
        for target, counts in dropped.items():
            metrics.pipeline_starts_total.labels(
                pipeline=pipeline_name, target=target, status="dropped"
            ).inc(counts["runs"])

    @staticmethod
    def _report_starts(pipeline_name: str, stats: JobStats) -> None:
        """Log and count the child runs this job saved (the manager starts them)."""
        if not stats.started_pipelines:
            return
        logger.info(
            "Asked to start %s",
            ", ".join(
                f"{target} ({c['runs']} run(s), {c['records']} records)"
                for target, c in sorted(stats.started_pipelines.items())
            ),
            extra={"event": "pipelines_started", "started_pipelines": stats.started_pipelines},
        )
        for target, counts in stats.started_pipelines.items():
            metrics.pipeline_starts_total.labels(
                pipeline=pipeline_name, target=target, status="requested"
            ).inc(counts["runs"])

    async def execute_job(self, job_payload: Dict[str, Any]) -> bool:
        """Execute a job: bind log context, continue the trace, record metrics."""
        stats = JobStats()
        # Just "is there one": a malformed config is reported where a failure reads it.
        stats.job_retry_enabled = _carries_job_retry(job_payload)
        execution_id = job_payload.get("execution_id", "unknown")
        job_id = job_payload.get("job_id", "unknown")
        pipeline_name = job_payload.get("pipeline_name", "unknown")
        stats.run_id = execution_id
        stats.budget_job_id = job_id
        stats.reservation = job_payload.get("record_budget")

        try:
            # Inside try so a malformed trace carrier can't skip metric recording.
            metadata: Dict[str, Any] = job_payload.get("metadata") or {}
            stats.record_rate_limit = _record_rate_of(metadata)
            # Log the count of pushed_records, never the records: they can be huge
            # and hold record values.
            job_params: Dict[str, Any] = metadata.get("runtime_params") or {}
            pushed: Any = job_params.get("pushed_records")
            with log_context(
                execution_id=execution_id,
                job_id=job_id,
                pipeline_name=pipeline_name,
                pushed_records_count=(
                    len(cast(List[Any], pushed)) if isinstance(pushed, list) else None
                ),
            ):
                # A trace of its own per job, linked to the run's plan: one trace for a
                # run of 10,000 jobs is one no viewer can open.
                with open_root(
                    "process_job",
                    JOB_KIND,
                    pipeline=pipeline_name,
                    execution_id=execution_id,
                    job_id=job_id,
                    batch=metadata.get("batch_number"),
                ) as job_span:
                    job_span.follows(linked_span(metadata))
                    # Step retries made during the job land on its stats as they happen;
                    # pipelines the job asks to start are collected, saved with its outcome.
                    stats.start_depth = _depth_of(metadata)
                    with (
                        count_retries(stats.step_retries),
                        record_timeline(stats.timeline),
                        count_fetches(stats.source_fetches),
                        collect_starts(stats.start_depth),
                    ):
                        try:
                            return await self._execute_job_inner(
                                job_payload, stats, execution_id, job_id, pipeline_name
                            )
                        except ClaimAbandoned:
                            stats.not_run = True
                            raise
                        finally:
                            describe_outcome(job_span, stats)
        finally:
            if not stats.not_run:
                self.record_job_metrics(pipeline_name, stats)
                if self.on_outcome is not None:
                    self.on_outcome(stats.outcome)

    @cached_property
    def _record_rates(self) -> RateOf:
        """Each run's record rate, read at most once a second by this worker."""
        return cached_rate_of(database_rate_of(self._async_session))

    @cached_property
    def _held_tokens(self) -> HeldTokens:
        """Record tokens this worker's jobs left unused, kept for each run's next job."""
        return HeldTokens(database_give_back(self._async_session))

    @cached_property
    def _budget_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=os.environ["REFLOWFY_RATE_SCHEDULER_URL"].strip(), timeout=10, trust_env=False
        )

    async def close(self) -> None:
        """Give back the record tokens still held, then close the database connections."""
        if "_budget_client" in self.__dict__:
            await self._budget_client.aclose()
        if "_held_tokens" in self.__dict__:
            await self._held_tokens.close()
        await super().close()

    async def _record_rate_now(
        self, key: str, metadata: Any, *, fresh: bool = False, stats: Optional[JobStats] = None
    ) -> Optional[float]:
        """The run's record rate limit now (records/min; None: no limit now).

        The run's bucket decides (read at most once a second per run per worker); with
        none, the limit the job was planned with (its pacer then finds the run ended).
        """
        if stats is not None and stats.scheduler_url:
            return stats.scheduled_rate or None
        planned = _record_rate_of(metadata)
        try:
            lookup = database_rate_of(self._async_session) if fresh else self._record_rates
            rate = await lookup(key)
        except Exception as exc:
            # Fails open like the claim: no job waits on a lookup of a limit it may not have.
            logger.warning(
                "Could not read the run's record rate limit; sending at the planned rate",
                exc_info=True,
                extra={"event": "record_rate_lookup_failed", **database_error_fields(exc)},
            )
            rate = None
        if (rate is None and planned is None) or rate == 0:
            return None
        return rate * 60.0 if rate is not None else planned

    async def _pacer_for(
        self,
        stats: JobStats,
        pipeline_name: str,
        execution_id: str,
        metadata: Any,
        tokens: Callable[[], int],
    ) -> Optional[JobPacer]:
        """The job's record-rate pacer; None when its run has no record rate limit.

        The run's record bucket decides, read before every job (at most once a second per
        run, :func:`cached_rate_of`): a limit set (or changed) with
        ``PATCH /executions/{id}/rate-limit`` after the job was planned applies to it too.
        A limit the job was planned with but no bucket means the run ended: the pacer's
        first take stops the job. A bucket at rate 0 (the limit lifted mid-run) means no
        limit: no pacer, so a destination that cannot be paced (a batch api_destination)
        sends again. ``tokens()`` is what the send will take, counted only for a limited
        job (it asks every record's destinations).
        """
        key = record_bucket_key(pipeline_name, execution_id)
        per_minute = await self._record_rate_now(key, metadata, stats=stats)
        stats.record_rate_limit = per_minute
        if per_minute is None:
            return None
        wanted = tokens()
        take: Take = (
            BudgetClient(self._budget_client, stats)
            if stats.scheduler_url
            else database_take(self._async_session)
        )

        async def uncounted_take(key: str, want: int) -> Optional[Grant]:
            with job_timeout.not_counted():  # it may queue for its turn
                return await take(key, want)

        async def uncounted_sleep(seconds: float) -> None:
            with job_timeout.not_counted():
                await asyncio.sleep(seconds)

        pacer = JobPacer(
            key,
            stats.record_rate_limit or 0.0,
            uncounted_take,
            wanted,
            held=None if stats.scheduler_url else self._held_tokens,
            sleep=uncounted_sleep,
        )
        expected, limit = pacer.expected_seconds(), max_poll_seconds()
        if expected > 0.8 * limit:
            logger.warning(
                "Sending %d records (per destination) at %g/min takes about %.0fs, close to "
                "the worker's %.0fs per message (KAFKA_MAX_POLL_INTERVAL_MS): plan smaller jobs",
                wanted,
                stats.record_rate_limit,
                expected,
                limit,
                extra={
                    "event": "record_rate_job_too_long",
                    "expected_seconds": round(expected),
                    "max_poll_seconds": round(limit),
                },
            )
        return pacer

    @staticmethod
    def _report_pacing(stats: JobStats, pacer: JobPacer, send_seconds: float) -> None:
        """Keep what the record rate limit cost the job; log it when the job waited.

        The line carries the limit, what the job sent under it and how fast, so a query
        on ``event: record_rate_paced`` shows which runs the limit held back and by how
        much (the job's ``log_context`` adds execution_id/job_id/pipeline_name).
        """
        pacer.finish()  # what it did not use goes to the run's next job on this worker
        stats.record_rate_tokens = pacer.tokens
        stats.record_rate_sends = pacer.sends
        stats.record_rate_carried = pacer.carried
        stats.record_rate_wait_seconds = pacer.wait_seconds
        if pacer.wait_seconds > 0:
            per_minute = pacer.tokens / max(send_seconds, 0.001) * 60
            logger.info(
                "Job paced by its record rate limit (%g/min): %d tokens used in %.2fs, waited %.2fs",
                stats.record_rate_limit,
                pacer.tokens,
                send_seconds,
                pacer.wait_seconds,
                extra={
                    "event": "record_rate_paced",
                    "record_rate_limit": stats.record_rate_limit,
                    "record_rate_tokens": pacer.tokens,
                    "record_rate_sends": pacer.sends,
                    "record_rate_carried": pacer.carried,
                    "wait_seconds": round(pacer.wait_seconds, 3),
                    "send_seconds": round(send_seconds, 3),
                    "records_per_minute": round(per_minute, 1),
                },
            )

    async def _set_retry_params(
        self, job_id: str, stats: "JobStats", runtime_params: Dict[str, Any]
    ) -> None:
        """``retry_count``/``is_retry`` for a job that ``job_retry`` sent again.

        The manager plans every job as a first attempt (``retry_count`` 0); the retries
        a job already used live in its row's stats, so a retried job reads them here and
        its hooks see ``retry_count`` n and ``is_retry`` True. Only for a ``job_retry``
        pipeline: nothing else retries a job with a count. Unreadable: a first attempt.
        """
        if not stats.job_retry_enabled:
            return
        previous = await self._previous_retries(job_id)
        if previous is not None and previous.retries:
            runtime_params["retry_count"] = previous.retries
            runtime_params["is_retry"] = True

    @staticmethod
    def _pipeline_of(pipeline_name: str) -> Any:
        """The registered pipeline (the worker resolves the job's steps against it)."""
        pipeline = pipeline_registry.get(pipeline_name)
        if pipeline is None:
            raise RuntimeError(
                f"Pipeline '{pipeline_name}' not found in worker registry"
                f"{pipeline_registry.describe_missing(pipeline_name)}; "
                "worker-side sourcing requires the pipeline to be discoverable."
            )
        return pipeline

    async def _park_plan_of(
        self, job_id: str, stats: JobStats, limit: Optional[int] = None
    ) -> Optional[ParkPlan]:
        """The plan a parked job resumes from (None: this delivery runs it from the start).

        A lost checkpoint must never silently replay an already delivered prefix.
        """
        if stats.parked_sent is None:
            return None
        plan = await self._load_park_plan(job_id, stats.parked_sent, limit)
        if plan is None or not 0 <= stats.parked_sent < plan.total:
            logger.warning(
                "Missing or invalid parked records, refusing to replay a partial job",
                extra={"event": "parked_plan_missing"},
            )
            raise ValueError(
                "Invalid record-rate checkpoint. Restore the saved plan before retrying."
            )
        # A crash before the first checkpoint leaves the plan but no input stats.
        # Keep the original source count even when a transform changed the size.
        if plan.records_input is not None:
            stats.records_input = plan.records_input
        stats.previous_stats = plan.previous_stats
        parks: Any = (plan.previous_stats or {}).get("record_rate_parks")
        stats.record_rate_parks = parks if isinstance(parks, int) else 0
        return plan

    async def _resume(
        self, job_id: str, plan: ParkPlan, stats: JobStats, pipeline: Any, window: int
    ) -> "tuple[List[Any], List[Any], List[Any], Any]":
        """The next records of a parked job, and their destination.

        No fetch and no transformations: the plan holds the records as the first
        delivery transformed them. ``define_destination`` (and a per-record router) is
        asked again for the ``window`` records this delivery may send (the destination
        itself is not saved), and the start requests it makes are replaced by the saved
        ones, made once, for all the job's records.
        """
        sent = stats.parked_sent or 0
        start = sent - plan.offset
        upcoming = plan.records[start : start + window]
        logger.info(
            "Resuming a job parked by its record rate limit: %d of %d records sent, %d left",
            sent,
            plan.total,
            plan.total - sent,
            extra={
                "event": "job_resumed",
                "records_sent": sent,
                "records_left": plan.total - sent,
                "record_rate_parks": stats.record_rate_parks,
            },
        )
        # Data, not templates: the saved plan is JSON, which does not keep the marks.
        upcoming = await asyncio.to_thread(literal, upcoming)
        plan.runtime_params.update(literal_params(pipeline, plan.runtime_params))

        async def all_records() -> List[Any]:
            whole = await self._load_park_plan(job_id)
            if whole is None:
                raise ValueError("The parked job's saved records are gone")
            return await asyncio.to_thread(literal, whole.records)

        # Its start requests go nowhere: it made them for the whole job already.
        with job_fetches(), collect_starts(stats.start_depth):
            upcoming, routed, applied, destination = await resume_whole_job_async(
                pipeline, upcoming, sent, plan.runtime_params, all_records
            )
        unmark_records(routed)
        starts = current_buffer()
        if starts is not None:
            starts.extend(plan.starts)
        return upcoming, routed, applied, destination

    @staticmethod
    def _sent_before(stats: JobStats) -> bool:
        """Whether earlier deliveries of this job sent any of its records."""
        previous = stats.previous_stats or {}
        sent: Any = previous.get("records_output")
        found = stats.sent_by_earlier_run or previous.get("sent_by_earlier_run")
        return bool(found) or (isinstance(sent, int) and sent > 0)

    @staticmethod
    def _resume_slice(
        stats: JobStats,
        plan: ParkPlan,
        resume: "_Resume",
        destination: Any,
        upcoming: List[Any],
        routed: List[Any],
    ) -> "tuple[List[Any], Optional[_Park]]":
        """What a resumed delivery sends, and where the job parks after it (None: done)."""
        sent = stats.parked_sent or 0
        size = (
            len(routed)
            if resume.rate is None
            else slice_size(destination, routed, resume.rate, resume.seconds)
        )
        if size >= len(routed):
            consumed = len(upcoming)
        else:
            # Routing may leave out records: count the plan's records up to the last one
            # in this slice.
            consumed = places_of(routed[:size], upcoming)[-1] + 1
        if sent + consumed >= plan.total:
            return routed[:size], None
        return routed[:size], _Park(
            sent=sent + consumed,
            total=plan.total,
            resume_in=resume_delay(resume.rate or 0.0),
        )

    @staticmethod
    def _slices(rate: float, seconds: float, *, first: bool = False) -> JobSlices:
        """How a job held back by ``rate`` is transformed slice by slice, if it can be."""

        def whole_job(destination: Any, transformed: List[Any], window: List[Any]) -> bool:
            # Records a step multiplied (one order, a thousand items) take longer than a
            # delivery may: saved as transformed, they are parked between too.
            return (
                why_not_parked(destination) is not None
                or bool(transformed and not tokens_for(destination, transformed))
                or (
                    len(transformed) > len(window)
                    and slice_size(destination, transformed, rate, seconds) < len(transformed)
                )
                or (first and shrinks(window, transformed))
            )

        return JobSlices(
            size=window_size(rate, seconds), whole_job=whole_job, can_save=can_save_untransformed
        )

    async def _resume_untransformed(
        self,
        job_id: str,
        plan: ParkPlan,
        stats: JobStats,
        pipeline: Any,
        runtime_params: Dict[str, Any],
        resume: "_Resume",
    ) -> "tuple[List[Any], List[Any], List[Any], Any, JobSlices]":
        """The next slice of a job transformed per slice, and its destination."""
        sent = stats.parked_sent or 0
        slices = self._slices(resume.rate or 0.0, resume.seconds)

        async def read(start: int, stop: int) -> List[Any]:
            first, last = start - plan.offset, stop - plan.offset
            if 0 <= first and last <= len(plan.records):
                return await asyncio.to_thread(literal, plan.records[first:last])
            # A chunked plan loads one slice at a time.
            more = await self._load_park_plan(job_id, start, stop - start)
            if more is None:
                raise ValueError("The parked job's saved records are gone")
            return await asyncio.to_thread(literal, more.records)

        slices.active, slices.read, slices.size = True, read, resume.window
        slices.total, slices.taken, slices.params = plan.total, sent, plan.runtime_params
        slices.steps = plan.steps
        logger.info(
            "Resuming a job parked by its record rate limit: %d of %d records sent, %d left",
            sent,
            plan.total,
            plan.total - sent,
            extra={
                "event": "job_resumed",
                "records_sent": sent,
                "records_left": plan.total - sent,
                "record_rate_parks": stats.record_rate_parks,
                "transformed_per_slice": True,
            },
        )
        starts = current_buffer()
        if starts is not None:
            # What the earlier slices asked for. Settled: define_destination called again
            # for this slice (dedup) replaces only what it asked for this slice.
            starts.extend([replace(s, origin=ORIGIN_CALL) for s in plan.starts])
        taken, routed, applied, destination = await resume_job_slice_async(
            pipeline, slices, runtime_params
        )
        return taken, routed, applied, destination, slices

    async def _park_untransformed(
        self,
        job_id: str,
        stats: JobStats,
        slices: JobSlices,
        plan: Optional[ParkPlan],
        rate: Optional[float],
    ) -> "Optional[_Park]":
        """Where a job transformed per slice parks after this one (None: it was the last).

        The first delivery saves the plan, the records as fetched, before it sends.
        """
        if slices.taken >= slices.total:
            return None
        if plan is None:
            plan = ParkPlan(
                records=slices.records,
                records_input=stats.records_input,
                runtime_params=slices.params,
                starts=[],
                untransformed=True,
                steps=slices.steps,
            )
            if not await self._save_park_plan(job_id, stats.claim_token, plan):
                raise RuntimeError(
                    "Cannot send part of a job without saving the records it has left"
                )
            stats.parked_sent = 0
        return _Park(
            sent=slices.taken,
            total=slices.total,
            resume_in=resume_delay(rate or 0.0),
            plan=plan,
        )

    async def _park_slice(
        self,
        job_id: str,
        stats: JobStats,
        destination: Any,
        records: List[Any],
        runtime_params: Dict[str, Any],
        remainder: List[Any],
        rate: Optional[float],
    ) -> "tuple[List[Any], Optional[_Park]]":
        """The records a job's first delivery sends, and where it parks after them (None:
        it sends them all, as before parking).

        Only a job that would wait for its run's record rate limit longer than
        ``RECORD_RATE_PARK_SECONDS``, and only with a claim to fence the plan's write
        (a claim that failed open has none: it runs the job whole). The plan is saved
        before anything is sent: a crash after that re-sends at most this slice.
        """
        seconds = park_seconds()
        if (not records and not remainder) or seconds <= 0 or stats.claim_token is None:
            return records, None
        if rate is None:
            return records, None
        size = slice_size(destination, records, rate, seconds)
        if size >= len(records) and not remainder:
            return records, None
        reason = why_not_parked(destination)
        if reason is not None:
            if remainder:
                raise ValueError(
                    f"record_rate_windowed_routing cannot park this destination: {reason}"
                )
            logger.info(
                "Not parking the job: %s; it keeps its worker until it has sent its records",
                reason,
                extra={"event": "record_rate_park_unavailable", "reason": reason},
            )
            return records, None
        starts = current_buffer()
        saved = ParkPlan(
            records=records + remainder if remainder else records,
            records_input=stats.records_input,
            runtime_params=runtime_params,
            starts=starts.requests if starts is not None else [],
        )
        if not await self._save_park_plan(job_id, stats.claim_token, saved):
            if remainder:
                raise RuntimeError(
                    "Cannot send a partial routing window without saving its remaining records"
                )
            return records, None
        stats.parked_sent = 0
        return records[:size], _Park(sent=size, total=saved.total, resume_in=resume_delay(rate))

    async def _park(
        self, execution_id: str, job_id: str, stats: JobStats, park: "_Park", pipeline_name: str
    ) -> bool:
        """Hand the job back after this slice: pending, at its new position.

        Refused because the execution ended after the slice was sent (a cancel or a
        force-fail): nothing will send it again, so it ends ``cancelled``, as a job the
        end stops mid-send does, and its saved records are dropped.
        """
        stats.ending = metrics.JobOutcome.PARKED
        stats.parked_sent = park.sent
        stats.records_left = park.total - park.sent
        stats.resume_in_seconds = park.resume_in
        stats.record_rate_parks += 1
        starts = current_buffer()
        if park.plan is not None and starts is not None:
            stats.parked_plan = park.plan.with_starts(starts.requests)
        stats.success = True
        stats.end_time = time.time()
        outcome = await self._persist_job(execution_id, job_id, stats)
        if outcome is JobWrite.SAVED:
            logger.info(
                "Job parked by its record rate limit: %d of %d records sent, %d left, "
                "sent again in %.0fs (its worker is free meanwhile)",
                park.sent,
                park.total,
                stats.records_left,
                park.resume_in,
                extra={
                    "event": "job_parked",
                    "records_sent": park.sent,
                    "records_left": stats.records_left,
                    "records_this_delivery": stats.records_output,
                    "resume_in_seconds": round(park.resume_in, 3),
                    "record_rate_parks": stats.record_rate_parks,
                    "record_rate_limit": stats.record_rate_limit,
                },
            )
            return True
        if outcome is JobWrite.SUPERSEDED:
            return True
        if outcome is not JobWrite.EXECUTION_ENDED:
            stats.ending, stats.success = None, False
            return False

        stats.ending = metrics.JobOutcome.RECORD_RATE_STOPPED
        stats.error = (
            "The execution ended while this job was parked by its record rate limit; "
            f"{stats.records_left} of its records were not sent"
        )
        logger.info(
            "Execution ended between the job's slices; stopped after %d of %d records",
            park.sent,
            park.total,
            extra={"event": "record_rate_stopped", "tokens_taken": stats.record_rate_tokens},
        )
        self._drop_starts(pipeline_name, "its execution ended")
        outcome = await self._persist_job(execution_id, job_id, stats, require_ended=True)
        if outcome is JobWrite.UNSAVED:
            stats.ending, stats.success = None, False
            return False
        return True

    async def _execute_job_inner(
        self,
        job_payload: Dict[str, Any],
        stats: "JobStats",
        execution_id: str,
        job_id: str,
        pipeline_name: str,
    ) -> bool:
        """Claim the job, run it, and report to Postgres."""
        # job_id/execution_id/pipeline_name are bound onto every record here by the
        # log_context() the caller entered — no need to pass them per call.
        heartbeat: Optional["asyncio.Task[None]"] = None

        try:
            # Claim the job before doing any work. Kafka redelivers after a rebalance or
            # a crash before commit, and the manager re-sends jobs whose lease expired;
            # without the claim each delivery ran the job again and wrote it twice.
            blocking_state = await self._claim_job(job_id, stats)
            if blocking_state is not None:
                if blocking_state == PAUSED_EXECUTION:
                    logger.info(
                        "Execution is paused — job handed back unstarted; resume sends it",
                        extra={"event": "job_paused"},
                    )
                    stats.ending = metrics.JobOutcome.PAUSED
                elif blocking_state == JobState.CANCELLED:
                    logger.info(
                        "Execution was cancelled — skipping job", extra={"event": "job_cancelled"}
                    )
                    stats.ending = metrics.JobOutcome.CANCELLED
                else:
                    logger.info(
                        "Job already %s — skipping redelivered message",
                        blocking_state,
                        extra={"event": "job_redelivered", "state": blocking_state},
                    )
                    stats.ending = metrics.JobOutcome.REDELIVERED
                stats.success = True
                stats.end_time = time.time()
                return True  # job row belongs to the delivery that claimed it

            # Prove liveness while the job runs, so the manager's running lease can be
            # short (a dead worker is noticed in minutes) without re-running a job that
            # is merely long.
            heartbeat = asyncio.create_task(self._heartbeat_job(job_id, stats.claim_token))
            return await self._run_job(
                self._run_claimed_job(job_payload, stats, execution_id, job_id, pipeline_name),
                stats,
            )
        except ClaimAbandoned:
            raise
        except Exception as e:
            # The claim failed, or the job's code cancelled it: _run_claimed_job records
            # every other failure itself.
            return await self._record_failure(
                job_payload, stats, execution_id, job_id, pipeline_name, e
            )
        finally:
            if heartbeat is not None:
                heartbeat.cancel()
                # Let it actually stop: cancelled mid-write, it still held a database
                # connection while the job (and close()) went on. asyncio.wait never
                # raises the task's CancelledError, and an outer cancel still propagates.
                await asyncio.wait({heartbeat})

    async def _run_job(self, work: Coroutine[Any, Any, bool], stats: JobStats) -> bool:
        """Run a claimed job in a task of its own, and tell who cancelled it.

        This task cancelled: the worker is stopping, and the job stops with it, its row left
        for another delivery. Only the job's task cancelled: the pipeline's code did it (a
        future it had cancelled, say). That used to look like a stop: it ended the worker,
        and then every worker that took the job after it.

        A job past ``JOB_TIMEOUT_SECONDS`` is cancelled too, and raises ``JobTimeoutError``.
        """
        limit = self._job_timeout
        clock = job_timeout.JobClock() if limit else None
        if limit and self._job_threads is None:
            self._new_job_threads()
        in_job = job_timeout.job_clock.set(clock)
        job = asyncio.ensure_future(work)
        job_timeout.job_clock.reset(in_job)
        try:
            while not job.done():
                left = limit - clock.elapsed() if clock is not None else None
                if left is not None and left <= 0:
                    await self._stop_overdue(job, limit)
                    if stats.outcome_saved:  # only its cleanup hung
                        return stats.success
                    raise JobTimeoutError(
                        f"The job ran for more than {limit:g}s (JOB_TIMEOUT_SECONDS) and was stopped"
                    )
                await asyncio.wait({job}, timeout=None if left is None else max(left, 0.05))
        except asyncio.CancelledError:
            # asyncio.run ending cancels every task, this one's job too: once is enough (a
            # second cancel cut its cleanup short). Python 3.10 cannot tell.
            if not getattr(job, "cancelling", int)():
                job.cancel()
            await asyncio.wait({job})  # it gives back its dedup claims and closes
            raise
        try:
            return job.result()
        except asyncio.CancelledError as exc:
            raise UserCodeError(exc) from exc

    @cached_property
    def _job_timeout(self) -> float:
        return job_timeout.job_timeout_seconds()

    def _new_job_threads(self) -> None:
        self._job_threads = job_timeout.JobThreads()
        asyncio.get_running_loop().set_default_executor(self._job_threads)

    async def _stop_overdue(self, job: "asyncio.Future[bool]", limit: float) -> None:
        """Cancel a job past its time limit. What it leaves running is in ``_left_behind``."""
        threads = self._job_threads
        assert threads is not None
        logger.error(
            "Job timed out after %gs (JOB_TIMEOUT_SECONDS); stopping it (%d threads busy)",
            limit,
            threads.busy,
            extra={
                "event": "job_timed_out",
                "timeout_seconds": limit,
                "busy_threads": threads.busy,
                "stuck_at": threads.where(),
            },
        )
        # Its threads may all be taken for good: what is left to do gets new ones.
        self._new_job_threads()
        self._left_behind.append(lambda: threads.busy > 0)
        job.add_done_callback(lambda done: done.cancelled() or done.exception())  # retrieved
        job.cancel()
        await asyncio.wait({job}, timeout=job_timeout.CANCEL_GRACE_SECONDS)
        if not job.done():
            self._left_behind.append(lambda: not job.done())

    async def is_stuck(self) -> bool:
        """Whether code of a job that timed out still runs: only a new process is rid of it."""
        give_up = time.monotonic() + job_timeout.THREAD_GRACE_SECONDS
        while any(running() for running in self._left_behind):
            if time.monotonic() >= give_up:
                return True
            await asyncio.sleep(0.05)
        self._left_behind = []
        return False

    async def _run_claimed_job(
        self,
        job_payload: Dict[str, Any],
        stats: "JobStats",
        execution_id: str,
        job_id: str,
        pipeline_name: str,
    ) -> bool:
        """Fetch the slice, transform, write to destination, record the outcome."""
        claimed_record_hashes: List[bytes] = []
        claimed_for: ClaimedFor = {}
        sent_hashes: Set[bytes] = set()  # claims of the records a destination acknowledged

        def acknowledged(target: Any, records: List[Any]) -> None:
            held = claimed_for.get(id(target), {})
            sent_hashes.update(held[id(r)] for r in records if id(r) in held)

        destination: Any = None

        try:
            metadata = job_payload.get("metadata", {})
            source_descriptor: Dict[str, Any] = job_payload.get("source") or {}

            # A job parked by its record rate limit resumes from the plan it saved.
            remainder: List[Any] = []
            rate = None
            seconds = park_seconds()
            window_limit = None
            if stats.parked_sent is not None and seconds > 0:
                rate = await self._record_rate_now(
                    record_bucket_key(pipeline_name, execution_id),
                    metadata,
                    stats=stats,
                    fresh=True,
                )
                if rate:
                    window_limit = window_size(rate, seconds)
            plan = await self._park_plan_of(job_id, stats, window_limit)
            resume: Optional[_Resume] = None
            slices: Optional[JobSlices] = None
            if plan is not None:
                pipeline = self._pipeline_of(pipeline_name)
                runtime_params = plan.runtime_params
                await self._set_retry_params(job_id, stats, runtime_params)
                resume = _Resume(window=window_limit or plan.total, rate=rate, seconds=seconds)
                if plan.untransformed:
                    # The plan is kept as it is: every slice starts from these params.
                    runtime_params = dict(runtime_params)
                    (
                        records,
                        transformed_records,
                        applied,
                        destination,
                        slices,
                    ) = await self._resume_untransformed(
                        job_id, plan, stats, pipeline, runtime_params, resume
                    )
                    if not slices.active:
                        plan = resume = None  # transformed whole after all: parks as such
                else:
                    records, transformed_records, applied, destination = await self._resume(
                        job_id, plan, stats, pipeline, resume.window
                    )
            else:
                runtime_params = build_flat_runtime_params_from_metadata(metadata)
                await self._set_retry_params(job_id, stats, runtime_params)

                # Rebuild the planned source slice the manager assigned to this job.
                source = SourceFactory.from_descriptor(source_descriptor)

                # Pipeline is required to resolve transforms + destination dynamically.
                pipeline = self._pipeline_of(pipeline_name)

                # Shared v2 core: fetch this slice, normalize, transform, resolve the
                # destination. Async transformations are awaited on this loop; the blocking
                # parts (sync Elasticsearch client, sync transformations) run in threads
                # inside it. Run inline they stall the event loop, starving the Kafka
                # heartbeat so the broker evicts the worker and the later commit fails
                # with CommitFailedError.
                window_args: Dict[str, Any] = {}
                if stats.claim_token and seconds > 0:
                    rate = await self._record_rate_now(
                        record_bucket_key(pipeline_name, execution_id), metadata, stats=stats
                    )
                    if rate:
                        slices = self._slices(rate, seconds, first=True)
                        window_args["slices"] = slices
                        if getattr(pipeline, "record_rate_windowed_routing", False) is True:
                            window_args["routing_window"] = (window_size(rate, seconds), remainder)
                records, transformed_records, applied, destination = await run_job_records_async(
                    source, pipeline, runtime_params, **window_args
                )
                stats.records_input = len(records)

            stats.transformed_per_slice = slices is not None and slices.active
            if not records:
                # SkipJob leaves its reason on runtime_params; without one this is
                # just an empty slice. Steps that ran before a SkipJob (and the
                # records they skipped) are reported first, so both show.
                report_steps(applied, stats, pipeline_name)
                return await self._finish_dropped(
                    execution_id, job_id, stats, pipeline_name, runtime_params
                )

            logger.info(
                "Processing %d records",
                len(records),
                extra={"event": "job_processing", "records_in": len(records)},
            )
            report_steps(applied, stats, pipeline_name)

            plan_total = (
                plan.total if plan is not None else len(transformed_records) + len(remainder)
            )
            # Too long to send at the run's record rate limit: send a slice, park the rest.
            if slices is not None and slices.active:
                plan_total = slices.total
                more = await self._park_untransformed(job_id, stats, slices, plan, rate)
            elif resume is None or plan is None:
                if rate is None and stats.claim_token and seconds > 0 and transformed_records:
                    rate = await self._record_rate_now(
                        record_bucket_key(pipeline_name, execution_id), metadata, stats=stats
                    )
                transformed_records, more = await self._park_slice(
                    job_id,
                    stats,
                    destination,
                    transformed_records,
                    runtime_params,
                    remainder,
                    rate,
                )
            else:
                transformed_records, more = self._resume_slice(
                    stats, plan, resume, destination, records, transformed_records
                )
            stats.records_output = len(transformed_records)

            # Keep the original positions even if dedup or routing drops some records.
            offset = stats.parked_sent or 0
            window = records if plan is not None and not plan.untransformed else transformed_records
            # Worker-side per-record deduplication (enable_duplicate_records=False).
            # Nothing to send (transformations filtered everything) is not a duplicate.
            if job_payload.get("dedup_check", False) and transformed_records:
                job_params: Optional[Dict[str, Any]] = job_payload.get("job_params") or None
                with open_step("dedup", records_in=len(transformed_records)) as dedup:
                    claimed = await self._claim_or_wait(
                        stats,
                        pipeline,
                        pipeline_name,
                        job_id,
                        transformed_records,
                        job_params,
                        destination,
                        runtime_params,
                        claimed_for,
                    )
                    if claimed is None:
                        # Back in the queue: a running job holds some of its records.
                        dedup.set(waiting=True)
                        return True
                    kept, claimed_record_hashes, sent_before = claimed
                    stats.sent_by_earlier_run = sent_before
                    stats.records_deduplicated = len(transformed_records) - len(kept)
                    dedup.set(
                        records_out=len(kept), records_deduplicated=stats.records_deduplicated
                    )
                if not kept and more:
                    # This slice was sent by other jobs; the rest of the job still waits.
                    stats.records_output = 0
                    return await self._park(execution_id, job_id, stats, more, pipeline_name)
                if not kept and not self._sent_before(stats):
                    logger.info(
                        "Content already processed — deduplicated",
                        extra={"event": "job_deduplicated"},
                    )
                    stats.ending = metrics.JobOutcome.DEDUPLICATED
                    stats.success = True
                    stats.records_output = 0
                    stats.end_time = time.time()
                    # Its records were processed by another job, which asked for its own
                    # starts: asking again would start every child twice.
                    self._drop_starts(pipeline_name, "every record was already processed")
                    await self._update_job_in_db(execution_id, job_id, stats)
                    return True
                if stats.records_deduplicated:
                    logger.info(
                        "%d of %d records already processed — dropped",
                        stats.records_deduplicated,
                        len(transformed_records),
                        extra={
                            "event": "records_deduplicated",
                            "records_deduplicated": stats.records_deduplicated,
                        },
                    )
                    # define_destination saw every record, and a destination may have
                    # baked them in (an api_destination body is sent verbatim). Resolve
                    # it again against what is actually being sent. Not a record
                    # destination: each record's destination was built from that record
                    # alone, and routing again would report its skips twice. Nor a job
                    # parked whole: its destination was chosen for more than this slice.
                    in_slices = slices is not None and slices.active
                    parked_whole = (more is not None or plan is not None) and not in_slices
                    if kept and not parked_whole and not isinstance(destination, RecordDestination):
                        asked = StartBuffer(stats.start_depth)
                        skipped: Optional[SkipJob] = None
                        chosen: Any = None
                        try:
                            with (
                                pipeline_step("define_destination", pipeline_name),
                                origin_scope(ORIGIN_DEFINE_DESTINATION),
                                collect_starts(buffer=asked),
                                job_fetches(),
                            ):
                                # User code: off the loop, like the first call (job_runner).
                                chosen = as_destination(
                                    await call_hook(
                                        pipeline.define_destination, literal(kept), runtime_params
                                    )
                                )
                        except SkipJob as exc:
                            skipped = exc
                        if skipped is None:
                            # Its starts replace the first call's: whoever sent the dropped
                            # records asked for theirs. Not when that was a failed run of this
                            # job (its starts were dropped with it): the first call's stay.
                            job_starts = current_buffer()
                            if job_starts is not None and not sent_before:
                                job_starts.drop_origin(ORIGIN_DEFINE_DESTINATION)
                                job_starts.extend(asked.requests)
                            claimed_for[id(chosen)] = claimed_for.pop(id(destination), {})
                            first_choice, destination = destination, chosen
                            await first_choice.close()
                        elif in_slices:
                            # It saw what is left of one slice, not of the job: dropping the
                            # job would lose its later slices.
                            logger.info(
                                "define_destination would drop the %d records left of this slice "
                                "(%s); sending them to the destination it chose for the slice",
                                len(kept),
                                skipped,
                                extra={"event": "slice_drop_ignored", "records": len(kept)},
                            )
                        else:
                            # Not worth sending without the ones another job sent. They are
                            # not sent, so their claims go back.
                            await self._release_claims(
                                claimed_record_hashes, job_id, claim_token=stats.claim_token
                            )
                            note_job_dropped(pipeline, skipped, runtime_params)
                            return await self._finish_dropped(
                                execution_id, job_id, stats, pipeline_name, runtime_params
                            )
                transformed_records = kept
                stats.records_output = len(kept)

            stats.destination_type = destination_type(destination)
            if isinstance(destination, RecordDestination):
                stats.destinations = len(destination.destinations)

            if not transformed_records:
                # The transformations dropped every record (filters, on_error="skip"):
                # nothing is sent, as reflowfy test and the docs say. A batch
                # api_destination used to POST its body built from no records.
                if stats.records_deduplicated:
                    # A parked job's last slice that other jobs sent, or a job run again
                    # after it had sent everything: its work is done, its starts are its own.
                    logger.info(
                        "Nothing to send: every record left of the job was already sent",
                        extra={"event": "job_sent_nothing", "records_in": stats.records_input},
                    )
                else:
                    logger.info(
                        "Nothing to send: the transformations dropped all %d records",
                        stats.records_input,
                        extra={"event": "job_sent_nothing", "records_in": stats.records_input},
                    )
            else:
                # Last check before anything is written: a worker that stalled past its lease
                # (and whose job was requeued and claimed again, or cancelled) must not send
                # the job a second time. Its dedup claims are left alone: they are held by
                # job_id, which the delivery that owns the job now shares.
                if not await self._still_owns(job_id, stats):
                    stats.end_time = time.time()
                    return True

                with open_step("destination.health_check") as check, health_reasons() as reasons:
                    healthy = await destination.health_check()
                    if not healthy:
                        check.failed(DestinationUnhealthy.__name__)
                if not healthy:
                    unhealthy = unhealthy_message(reasons)
                    logger.error(unhealthy, extra={"event": "destination_unhealthy"})
                    raise DestinationUnhealthy(unhealthy)

                logger.debug(
                    "Sending %d records to destination",
                    len(transformed_records),
                    extra={"event": "destination_send"},
                )
                pacer = await self._pacer_for(
                    stats,
                    pipeline_name,
                    execution_id,
                    job_payload.get("metadata"),
                    lambda: tokens_for(destination, transformed_records),
                )
                dest_start = time.time()
                try:
                    progress = pacer.progress(window, offset, plan_total) if pacer else None
                    with open_step(
                        "destination.send",
                        destination=stats.destination_type,
                        records=len(transformed_records),
                    ):
                        observer = acknowledged if claimed_record_hashes else None
                        with acknowledged_scope(observer), delivering(job_id, offset):
                            async with delivery_scope(pacer, progress, pipeline=pipeline):
                                await destination.send_with_retry(
                                    transformed_records, runtime_params
                                )
                finally:
                    if pacer is not None:
                        self._report_pacing(stats, pacer, time.time() - dest_start)
                stats.destination_write_time = time.time() - dest_start
                if isinstance(destination, RecordDestination):
                    # Logged by the destination as each failed; kept on the job here.
                    stats.destinations_failed_optional = len(destination.failed_optional)
                    await self._release_failed_optional(
                        destination, claimed_for, claimed_record_hashes, job_id, sent_hashes, stats
                    )

            if more:
                stats.sent_hashes = claimed_record_hashes
                return await self._park(execution_id, job_id, stats, more, pipeline_name)

            stats.success = True
            stats.delivered_hashes = list(sent_hashes)
            stats.end_time = time.time()
            self._take_starts(stats)

            logger.info(
                "Job completed (%.2fs, %d records)",
                stats.end_time - stats.start_time,
                stats.records_output,
                extra={
                    "event": "job_completed",
                    "duration_ms": round((stats.end_time - stats.start_time) * 1000),
                    "records_in": stats.records_input,
                    "records_out": stats.records_output,
                    "destination_write_ms": round(stats.destination_write_time * 1000),
                },
            )

            if await self._update_job_in_db(execution_id, job_id, stats):
                self._report_starts(pipeline_name, stats)
            if not stats.success:
                self._drop_starts(pipeline_name, "the job's outcome could not be saved")

            return stats.success

        except RecordRateStopped as e:
            # /cancel (or a force-fail) ended the execution while this job waited for
            # record-rate tokens: its bucket is gone and nothing more may be sent.
            logger.info(
                "Execution ended while the job waited for its record rate limit; "
                "stopped after %d records",
                stats.record_rate_tokens,
                extra={"event": "record_rate_stopped", "tokens_taken": stats.record_rate_tokens},
            )
            stats.ending = metrics.JobOutcome.RECORD_RATE_STOPPED
            stats.records_output = min(stats.records_output, stats.record_rate_tokens)
            stats.error = mask_error_text(str(e))
            stats.end_time = time.time()
            if claimed_record_hashes:
                await self._release_claims(
                    claimed_record_hashes, job_id, sent_hashes, claim_token=stats.claim_token
                )
            self._drop_starts(pipeline_name, "its execution ended")
            await self._update_job_in_db(execution_id, job_id, stats)
            return True

        except (asyncio.CancelledError, GeneratorExit, ForcedExit):
            # The worker is stopping mid-job (a second SIGTERM, or its task cancelled), or
            # the job's code cancelled it (_run_job tells which). Release the claim so the
            # redelivered message runs again; left held, the redelivery was marked
            # deduplicated and the unwritten rest of the job was silently lost. (Not the
            # claims of what a destination acknowledged.)
            if claimed_record_hashes:
                # Shielded: a second cancel must not stop the release half way, and
                # must not replace the shutdown being re-raised below.
                try:
                    await asyncio.shield(
                        self._release_claims(
                            claimed_record_hashes,
                            job_id,
                            sent_hashes,
                            claim_token=stats.claim_token,
                        )
                    )
                except BaseException:
                    pass  # the original shutdown below is what matters
            raise

        except BaseException as e:
            # Any other BaseException too: raised by the pipeline's code, it must not take
            # the worker down.
            if claimed_record_hashes:
                await self._release_claims(
                    claimed_record_hashes, job_id, sent_hashes, claim_token=stats.claim_token
                )
            if not isinstance(e, Exception):
                e = UserCodeError(e)
            return await self._record_failure(
                job_payload, stats, execution_id, job_id, pipeline_name, e
            )

        finally:
            # Always release the per-job destination's resources (e.g. the
            # Kafka producer started during health_check/send). Without this,
            # every job leaks a broker connection and a background sender task.
            if destination is not None:
                try:
                    await await_user_code(destination.close())
                except Exception as close_err:
                    logger.warning(
                        "Failed to close destination: %s",
                        close_err,
                        extra={"event": "destination_close_error"},
                    )

    async def _finish_dropped(
        self,
        execution_id: str,
        job_id: str,
        stats: JobStats,
        pipeline_name: str,
        runtime_params: Dict[str, Any],
    ) -> bool:
        """End a job with nothing (more) to send: an empty slice, or a ``SkipJob``."""
        stats.skip_reason = runtime_params.get("skip_reason")
        if stats.skip_reason is not None:
            stats.ending = metrics.JobOutcome.SKIPPED
        if stats.skip_reason:
            log_job_dropped(logger, stats.skip_reason, runtime_params.get("skip_extra"))
        else:
            logger.info("No records to process", extra={"event": "job_empty"})
        stats.success = True
        stats.records_output = 0
        stats.end_time = time.time()
        if self._sent_before(stats):
            # Dropped after some of its records were sent: what they asked for stays.
            self._take_starts(stats)
        else:
            self._drop_starts(pipeline_name, "the job was dropped")
        if await self._update_job_in_db(execution_id, job_id, stats):
            self._report_starts(pipeline_name, stats)
        return True

    async def _record_failure(
        self,
        job_payload: Dict[str, Any],
        stats: "JobStats",
        execution_id: str,
        job_id: str,
        pipeline_name: str,
        e: Exception,
    ) -> bool:
        """Record why the job failed: ``failed``, or ``pending`` when job_retry retries it."""
        # Stored on the job and served by the API: a database error's traceback
        # repeats the statement's bound values, which error_message leaves out.
        tb_str = mask_error_text(traceback.format_exc())
        # Served by /executions/{id}/jobs as stats.error and shipped with the log: an
        # error quoting a database URL carried its password in clear in both.
        error_text = mask_error_text(str(e))
        logger.error(
            "Job failed: %s",
            error_text,
            exc_info=True,
            extra={
                "event": "job_failed",
                "error_type": failure_type(e),
                "failed_step": stats.failed_step,
            },
        )

        # Both the summary and the full traceback are kept on the job.
        stats.success = False
        stats.records_output = 0  # what it meant to send; what arrived is not known
        stats.error = error_text
        stats.error_type = failure_type(e)
        stats.error_traceback = tb_str
        stats.end_time = time.time()

        self._drop_starts(pipeline_name, "the job failed")

        if (stats.scheduler_url or stats.record_rate_limit) and stats.claim_token is None:
            # No ownership proof. Leave the row for lease recovery.
            return False
        # Failed, or back to pending when the pipeline's job_retry retries this error.
        await self._finish_failed_job(job_payload, execution_id, job_id, stats, e)

        return False
