"""What a worker records about one job: ``JobStats`` (stored as the job row's
``stats`` JSON) and how the applied steps land in it."""

import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import Any, Dict, List, Optional, cast

from reflowfy.execution.job_runner import (
    log_failed_records,
    log_skipped_records,
)
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.execution.transformation_runner import AppliedStep, add_pass
from reflowfy.observability import metrics
from reflowfy.observability.metrics import JobOutcome
from reflowfy.observability.logging import get_logger
from reflowfy.observability.tracing import decide_job_trace, job_spans_dropped
from reflowfy.core.record_steps import StepMode, count_skip_reason
from reflowfy.core.spans import OpenSpan
from reflowfy.core.start_buffer import StartRequest
from reflowfy.destinations.record import all_targets
from reflowfy.sources.step_fetch import add_fetches
from reflowfy.store.states import JobState
from reflowfy.worker.rate_budget import JobBudget
from reflowfy.worker.record_claims import RecordClaims

logger = get_logger("worker.executor")

#: The job row's state after each outcome a delivery writes on it. The others store nothing
#: of their own: the row is another delivery's, or the job went back to the queue as it was.
STORED_STATE: Dict[JobOutcome, str] = {
    JobOutcome.COMPLETED: JobState.COMPLETED,
    JobOutcome.SKIPPED: JobState.COMPLETED,
    JobOutcome.DEDUPLICATED: JobState.DEDUPLICATED,
    JobOutcome.PARKED: JobState.PENDING,
    JobOutcome.RETRY_SCHEDULED: JobState.PENDING,
    JobOutcome.RECORD_RATE_STOPPED: JobState.CANCELLED,
    JobOutcome.FAILED: JobState.FAILED,
}


@dataclass(frozen=True)
class Earlier:
    """What earlier deliveries left on the job's row, as this delivery's claim read it: while
    the claim holds, nobody else writes the row."""

    stats: Optional[Dict[str, Any]]
    at: datetime  # the database's time at the claim
    monotonic: float = field(default_factory=time.monotonic)

    @property
    def retries(self) -> int:
        """The ``job_retry`` retries used."""
        count: Any = (self.stats or {}).get("retry_count")
        return count if isinstance(count, int) and not isinstance(count, bool) else 0

    @property
    def error_history(self) -> List[Dict[str, str]]:
        history: Any = (self.stats or {}).get("error_history")
        if not isinstance(history, list):
            return []
        return [cast(Dict[str, str], h) for h in cast(List[Any], history) if isinstance(h, dict)]

    @property
    def dedup_waits(self) -> int:
        return int((self.stats or {}).get("dedup_waits") or 0)

    def time_now(self) -> str:
        """The database's time now (naive UTC, ISO), like ``completed_at``."""
        return (self.at + timedelta(seconds=time.monotonic() - self.monotonic)).isoformat()


class JobStats:
    """Statistics for a job execution."""

    def __init__(self) -> None:
        self.start_time = time.time()
        self.end_time: Optional[float] = None
        self.records_input = 0
        self.records_output = 0
        self.transformation_times: Dict[str, float] = {}
        # Each step the job ran, in order (step_entry): name, mode, records in and out,
        # milliseconds, and for a per-record step its concurrency and skip reasons. The
        # times above are keyed by name, so two steps of one name collapse; these do not.
        self.steps: List[Dict[str, Any]] = []
        self.destination_write_time: float = 0.0
        # When each step of this delivery began, how long it took and which one failed, the
        # fetch, the duplicate check and the send included: what a kept trace would show,
        # for every job. Filled live by core.spans.record_timeline.
        self.timeline: List[Dict[str, Any]] = []
        self.error: Optional[str] = None
        self.error_type: Optional[str] = None
        self.error_traceback: Optional[str] = None
        # This delivery's own work was done: what it sent counts, whatever becomes of the job.
        self.success = False
        # How the delivery ended when that was not plainly completed or failed. The last one
        # set is the one written, stored and counted.
        self.ending: Optional[JobOutcome] = None
        # Records dropped before the send because another job already sent them.
        self.records_deduplicated = 0
        # Times the job went back to the queue because a job still running held some of its
        # records (enable_duplicate_records=False).
        self.dedup_waits = 0
        # The delivery's dedup claims: some are settled as its row is written.
        self.claims: Optional[RecordClaims] = None
        # An earlier run of this job sent some of its records before it failed: a job left with
        # nothing to send is then no duplicate of another, and its child runs are its own.
        self.sent_by_earlier_run = False
        self.skip_reason: Optional[str] = None
        # Records dropped with SkipRecord, and why (reason -> count, bounded).
        self.records_skipped = 0
        self.record_skip_reasons: Dict[str, int] = {}
        # Records a step failed on and set aside (on_error="keep"), and those among them
        # still to be stored: they go with the row that says the others were sent.
        self.records_failed = 0
        self.kept: List[KeptRecord] = []
        # Distinct destinations a @destination(per_record=True) (or fan_out) sent this job's
        # records to, and how many of its optional ones failed without failing the job.
        self.destinations: Optional[int] = None
        # What the job sent to: the destination's class, or for a record destination
        # (fan_out, @destination(per_record=True)) the classes of the ones it chose.
        self.destination_type: Optional[str] = None
        self.destinations_failed_optional: Optional[int] = None
        # Step retries made inside this job (RetryConfig on a source, a transformation
        # or a destination): step name -> retries. Filled live by core.retry.count_retries.
        self.step_retries: Dict[str, int] = {}
        # Sources the pipeline's own code read (a lookup in a transformation or in
        # define_transformations): class -> calls, records, seconds. Filled live by
        # sources.step_fetch.count_fetches.
        self.source_fetches: Dict[str, Dict[str, Any]] = {}
        # job_retry (only for a pipeline that sets it): retries scheduled so far, and the
        # failures that led to them (type + short message, the last ERROR_HISTORY_MAX).
        self.retry_count: Optional[int] = None
        self.error_history: Optional[List[Dict[str, str]]] = None
        # When a failure is not final (RETRY_SCHEDULED): the wait until the retry.
        self.retry_in_seconds: Optional[float] = None
        # The job message carries a job_retry config: a run that ends any other way than
        # a failure keeps the retry count earlier runs left (else a job that needed
        # retries looks, after the fact, like one that worked first time).
        self.job_retry_enabled = False
        # The token this delivery's claim wrote to jobs.claimed_by (None: the job has no
        # row, or the claim failed open). Not stored: it fences this delivery's writes.
        self.claim_token: Optional[str] = None
        # What the claim found on the row (None: as claim_token).
        self.earlier: Optional[Earlier] = None
        # The job was taken from this delivery before it saved its outcome (lease
        # expired and another delivery claimed it, or it was cancelled / failed by the
        # lease sweep): the row is not ours to write, however this delivery ended.
        self.claim_lost = False
        # The outcome is on the job row: a timeout after it changes nothing.
        self.outcome_saved = False
        # The job could not be claimed (ClaimAbandoned): it did not run, nothing is counted.
        self.not_run = False
        # start_pipeline / pipeline_destination: the child runs to save with the job's
        # outcome (not stored here: the pipeline_starts rows are), the depth of this job's
        # execution, and {target: {"runs", "records"}} for the stats JSON.
        self.pipeline_starts: List[StartRequest] = []
        self.start_depth = 0
        self.started_pipelines: Dict[str, Dict[str, int]] = {}
        # The pipeline's record rate limit (records/min; None: none): the tokens this job's
        # sends took and the seconds they waited for them.
        self.record_rate_limit: Optional[float] = None
        self.record_rate_tokens = 0
        self.record_rate_sends = 0
        # Its budget, when the manager's rate scheduler hands the tokens out.
        self.budget: Optional[JobBudget] = None
        self.record_rate_carried = 0
        self.record_rate_wait_seconds = 0.0
        # Parking (worker/parking.py). ``parked_sent``: how many of a parked job's records
        # earlier deliveries sent (None: the job was not parked, this delivery runs it
        # from the start). When this one sent a slice and handed the job back (PARKED),
        # ``records_left`` of its records are still to send, the next delivery due in
        # ``resume_in_seconds``. ``record_rate_parks``: times the job was parked so far.
        self.parked_sent: Optional[int] = None
        self.records_left = 0
        self.resume_in_seconds = 0.0
        self.record_rate_parks = 0
        # This delivery's trace, and whether its spans were kept (exported) or dropped by
        # the sample (observability/tracing.py). None without tracing.
        self.trace_id: Optional[str] = None
        self.trace_kept: Optional[bool] = None
        # The job is transformed one slice at a time, as it is sent (``JobSlices``).
        self.transformed_per_slice = False
        # What the job row's saved plan becomes when this delivery parks (None: unchanged).
        self.parked_plan: Optional[Dict[str, Any]] = None
        # The row's stats before this delivery of a parked job (merged into what it saves).
        self.previous_stats: Optional[Dict[str, Any]] = None

    def claimed(
        self, token: str, parked_sent: Optional[int], saved: Any, database_time: datetime
    ) -> None:
        """This delivery has the job; the rest is what its row held."""
        self.claim_token = token
        self.parked_sent = parked_sent
        self.earlier = Earlier(
            cast(Dict[str, Any], saved) if isinstance(saved, dict) else None, database_time
        )
        if parked_sent is not None:
            # From the claim on: a delivery that fails before it has read the plan keeps what
            # the ones before it sent.
            self.previous_stats = self.earlier.stats

    def forget_kept(self) -> None:
        """The records set aside and not stored yet run again with the rest of the job."""
        self.records_failed -= len(self.kept)
        self.kept = []

    @property
    def must_own(self) -> bool:
        """Whether this delivery may not go on without proof that it holds the job: two of
        them sending would break the rate, or send a parked job's slice twice."""
        limited = self.budget is not None or bool(self.record_rate_limit)
        return limited or self.parked_sent is not None

    @property
    def outcome(self) -> JobOutcome:
        """The ``reflowfy_jobs_processed_total`` status label for this delivery.

        Finer than :attr:`stored_state`: a job dropped with ``SkipJob`` is stored
        ``completed`` but counted ``skipped``, and a delivery skipped because the job
        was cancelled or already claimed stores nothing at all.
        """
        return JobOutcome.SUPERSEDED if self.claim_lost else self._own_outcome

    @property
    def _own_outcome(self) -> JobOutcome:
        """How the delivery ended, whether or not it still had the job by then."""
        return self.ending or (JobOutcome.COMPLETED if self.success else JobOutcome.FAILED)

    @property
    def stored_state(self) -> str:
        """The job row's state once this run ends (see :attr:`outcome`). ``KeyError`` for an
        outcome that writes none."""
        return STORED_STATE[self._own_outcome]

    def to_dict(self) -> Dict[str, Any]:
        duration = self.end_time - self.start_time if self.end_time else 0

        return {
            "start_time": self.start_time,
            "end_time": self.end_time,
            "duration_seconds": round(duration, 3),
            "records_input": self.records_input,
            "records_output": self.records_output,
            "records_deduplicated": self.records_deduplicated,
            "throughput_records_per_second": (
                round(self.records_output / duration, 2) if duration > 0 else 0
            ),
            "transformation_times": self.transformation_times,
            # Only when a step ran (a job dropped or failed before its first has none).
            **({"steps": self.steps} if self.steps else {}),
            "destination_write_time": round(self.destination_write_time, 3),
            **({"timeline": self._timeline_so_far()} if self.timeline else {}),
            "error": self.error,
            "skip_reason": self.skip_reason,
            "records_skipped": self.records_skipped,
            "record_skip_reasons": self.record_skip_reasons,
            # Only when a step set records aside, so other jobs' stats keep their shape.
            **({"records_failed": self.records_failed} if self.records_failed else {}),
            "success": self.success,
            # The exception class of a failed job (never its message): what tells a
            # RecordValidationError or PermanentDestinationError apart from other failures.
            **({"error_type": self.error_type} if self.error_type else {}),
            # Only once the job had a destination (one that failed before it has none).
            **({"destination_type": self.destination_type} if self.destination_type else {}),
            # Only for a job that waited for another one's outcome.
            **({"dedup_waits": self.dedup_waits} if self.dedup_waits else {}),
            **({"sent_by_earlier_run": True} if self.sent_by_earlier_run else {}),
            # Only for a @destination(per_record=True), so other jobs' stats keep their shape.
            **({"destinations": self.destinations} if self.destinations is not None else {}),
            **(
                {"destinations_failed_optional": self.destinations_failed_optional}
                if self.destinations_failed_optional is not None
                else {}
            ),
            # Only when a step retried, so other jobs' stats keep their shape: a job that
            # succeeded after retries must not look like a first-time success.
            **({"step_retries": dict(self.step_retries)} if self.step_retries else {}),
            # Only when the pipeline's own code read a source.
            **({"source_fetches": dict(self.source_fetches)} if self.source_fetches else {}),
            # Only with job_retry, so other jobs' stats keep their shape.
            **({"retry_count": self.retry_count} if self.retry_count is not None else {}),
            **({"error_history": self.error_history} if self.error_history is not None else {}),
            **(
                {"retry_scheduled": True, "retry_in_seconds": self.retry_in_seconds}
                if self.ending is JobOutcome.RETRY_SCHEDULED
                else {}
            ),
            # Only under a record rate limit, so other jobs' stats keep their shape.
            **(
                {
                    "record_rate_limit": self.record_rate_limit,
                    "record_rate_tokens": self.record_rate_tokens,
                    "record_rate_sends": self.record_rate_sends,
                    "record_rate_carried": self.record_rate_carried,
                    **(
                        {
                            "record_rate_preallocated": self.budget.preallocated,
                            "record_rate_refills": self.budget.refills,
                        }
                        if self.budget is not None
                        else {}
                    ),
                    "record_rate_wait_seconds": round(self.record_rate_wait_seconds, 3),
                }
                if self.record_rate_limit is not None
                else {}
            ),
            # The run ended while the job waited for tokens: it stopped mid-send.
            **(
                {"record_rate_stopped": True}
                if self.ending is JobOutcome.RECORD_RATE_STOPPED
                else {}
            ),
            # Only for a job that was parked, so other jobs' stats keep their shape.
            **({"record_rate_parks": self.record_rate_parks} if self.record_rate_parks else {}),
            **({"transformed_per_slice": True} if self.transformed_per_slice else {}),
            **(
                {
                    "parked": True,
                    "records_left": self.records_left,
                    "resume_in_seconds": round(self.resume_in_seconds, 3),
                }
                if self.ending is JobOutcome.PARKED
                else {}
            ),
            # Only when the job started pipelines, so other jobs' stats keep their shape.
            **({"started_pipelines": self.started_pipelines} if self.started_pipelines else {}),
            # Only with tracing on: where the job's spans are, if they were kept.
            **(
                {"trace_id": self.trace_id, "trace_kept": bool(self.trace_kept)}
                if self.trace_id
                else {}
            ),
        }

    def _timeline_so_far(self) -> List[Dict[str, Any]]:
        """A copy of the timeline. A step that has not returned (the time limit gave up on
        it, or the job goes back to the queue inside it) ends here, and failed if the job did."""
        steps = [dict(step) for step in self.timeline]
        last = steps[-1]
        if "duration_ms" not in last:
            ran = ((self.end_time or time.time()) - self.start_time) * 1000
            last["duration_ms"] = round(max(0.0, ran - last["start_ms"]), 1)
            if self.failed:
                last["failed"] = True
        return steps

    @property
    def failed_step(self) -> Optional[str]:
        """The step the job failed in: one marked so, or still running (its code hangs)."""
        for step in self.timeline:
            if step.get("failed") or "duration_ms" not in step:
                return str(step["step"])
        return None

    @property
    def failed(self) -> bool:
        """Whether the job ended by an error. Stopped because its run was ended (a cancel
        while it waited for its record rate), it has a message but did not fail."""
        return not self.success and self.ending is not JobOutcome.RECORD_RATE_STOPPED

    def decide_trace(self) -> None:
        """Decide whether this job's trace is kept, and note it to be stored.

        Called as the outcome is written, so the row always carries the decision."""
        ended = self.end_time if self.end_time is not None else time.time()
        decided = decide_job_trace(failed=self.failed, seconds=ended - self.start_time)
        if decided is not None:
            self.trace_id, self.trace_kept = decided


def describe_outcome(span: OpenSpan, stats: JobStats) -> None:
    """Put a job's outcome on its root span, so a dropped or failed job reads as one."""
    span.set(
        outcome=stats.outcome,
        records_in=stats.records_input,
        records_out=stats.records_output,
        records_skipped=stats.records_skipped or None,
        spans_dropped=job_spans_dropped() or None,
    )
    if stats.failed and stats.error_type:  # none: not this delivery's
        span.failed(stats.error_type)


def report_steps(applied: List[AppliedStep], stats: "JobStats", pipeline_name: str) -> None:
    """Time, log and count each applied step; its skipped records go on ``stats``."""
    for step in applied:
        spent = stats.transformation_times.get(step.name, 0) + step.duration
        stats.transformation_times[step.name] = round(spent, 3)
        stats.steps.append(step_entry(step))
        logger.debug(
            "Applied transformation %s (%s, %.3fs, %d -> %d records)",
            step.name,
            step.mode if step.concurrency is None else f"{step.mode} x{step.concurrency}",
            step.duration,
            step.records_in,
            step.records_out,
            extra={
                "event": "transform_applied",
                "transformation": step.name,
                "mode": step.mode,
                "concurrency": step.concurrency,
                "records_in": step.records_in,
                "records_out": step.records_out,
            },
        )
        if step.records_skipped:
            stats.records_skipped += step.records_skipped
            for reason, times in (step.skip_reasons or {}).items():
                count_skip_reason(stats.record_skip_reasons, reason, times)
            log_skipped_records(logger, step)
            metrics.records_skipped_total.labels(
                pipeline=pipeline_name, transformation=step.name
            ).inc(step.records_skipped)
        if step.kept:
            stats.records_failed += len(step.kept)
            stats.kept.extend(step.kept)
            log_failed_records(logger, step)
            metrics.records_failed_total.labels(
                pipeline=pipeline_name, transformation=step.name
            ).inc(len(step.kept))


def add_steps(previous: List[Dict[str, Any]], now: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Two deliveries' ``stats["steps"]`` as one job's: ``add_pass`` on what the row keeps."""
    total = add_pass([_applied(entry) for entry in previous], [_applied(entry) for entry in now])
    return [step_entry(step) for step in total]


def _applied(entry: Dict[str, Any]) -> AppliedStep:
    """The step :func:`step_entry` kept."""
    return AppliedStep(
        name=entry["name"],
        duration=entry["duration_ms"] / 1000,
        records_in=entry["records_in"],
        records_out=entry["records_out"],
        mode=entry["mode"],
        concurrency=entry.get("concurrency"),
        skip_reasons=entry.get("skip_reasons"),
        records_failed=entry.get("records_failed", 0),
        blocked_seconds=entry.get("blocked_ms", 0) / 1000 or None,
    )


def step_entry(step: AppliedStep) -> Dict[str, Any]:
    """One step as the job's ``stats["steps"]`` keeps it: counts and time, never records.

    ``skip_reasons`` are the step's own (already bounded per step, see
    ``core.record_steps``); the job's ``record_skip_reasons`` adds every step's up.
    """
    entry: Dict[str, Any] = {
        "name": step.name,
        "mode": step.mode,
        "records_in": step.records_in,
        "records_out": step.records_out,
        "duration_ms": round(step.duration * 1000, 1),
    }
    if step.concurrency is not None:
        entry["concurrency"] = step.concurrency
    if step.skip_reasons:
        entry["skip_reasons"] = dict(step.skip_reasons)
    if step.records_failed:
        entry["records_failed"] = step.records_failed
    if step.blocked_seconds:
        entry["blocked_ms"] = round(step.blocked_seconds * 1000, 1)
    return entry


def destination_type(destination: Any) -> Optional[str]:
    """The class a job sent to; for a record destination (``fan_out``,
    ``@destination(per_record=True)``) the classes it routed to, sorted and joined
    (``"ApiDestination, KafkaDestination"``), or its own when it routed none. None without one:
    no record was left to send."""
    if destination is None:
        return None
    chosen = sorted({type(d).__name__ for d in all_targets(destination)})
    return ", ".join(chosen) or type(destination).__name__


class Merge(Enum):
    """How two deliveries of one parked job make one figure in the row's stats."""

    LATEST = auto()  # as this delivery says
    FIRST = auto()  # as the first delivery said
    SUM = auto()
    SUM_BY_KEY = auto()  # a dict of counts
    MAX = auto()  # a count of distinct things: two deliveries may count the same ones
    OWN_RULE = auto()  # in merge_parked_stats


#: Every key :meth:`JobStats.to_dict` can give. The steps ran over all the records in the
#: first delivery (its route included: the job runner routes every record before the job
#: parks); a resumed one only re-routes its window of records already routed, so adding its
#: steps would count them twice (a job transformed per slice has a rule of its own).
STATS: Dict[str, Merge] = {
    "start_time": Merge.FIRST,
    "end_time": Merge.LATEST,
    "duration_seconds": Merge.OWN_RULE,
    "throughput_records_per_second": Merge.OWN_RULE,
    "records_input": Merge.FIRST,
    "records_output": Merge.SUM,
    "records_deduplicated": Merge.SUM,
    "records_skipped": Merge.SUM,
    "records_failed": Merge.SUM,
    "record_skip_reasons": Merge.SUM_BY_KEY,
    "transformation_times": Merge.FIRST,
    "steps": Merge.FIRST,
    "transformed_per_slice": Merge.OWN_RULE,
    "destination_write_time": Merge.SUM,
    "timeline": Merge.LATEST,
    "error": Merge.LATEST,
    "error_type": Merge.LATEST,
    "success": Merge.LATEST,
    "skip_reason": Merge.FIRST,
    "destination_type": Merge.LATEST,
    "destinations": Merge.MAX,
    "destinations_failed_optional": Merge.MAX,
    "dedup_waits": Merge.LATEST,  # these three count on from the row's
    "retry_count": Merge.LATEST,
    "record_rate_parks": Merge.LATEST,
    "sent_by_earlier_run": Merge.OWN_RULE,
    "step_retries": Merge.SUM_BY_KEY,
    "source_fetches": Merge.OWN_RULE,
    "error_history": Merge.LATEST,
    "retry_scheduled": Merge.LATEST,
    "retry_in_seconds": Merge.LATEST,
    "record_rate_limit": Merge.OWN_RULE,
    "record_rate_tokens": Merge.SUM,
    "record_rate_sends": Merge.SUM,
    "record_rate_carried": Merge.SUM,
    "record_rate_preallocated": Merge.SUM,
    "record_rate_refills": Merge.SUM,
    "record_rate_wait_seconds": Merge.SUM,
    "record_rate_stopped": Merge.LATEST,
    "parked": Merge.LATEST,
    "records_left": Merge.LATEST,
    "resume_in_seconds": Merge.LATEST,
    "started_pipelines": Merge.LATEST,
    "trace_id": Merge.OWN_RULE,
    "trace_kept": Merge.OWN_RULE,
}


def _keys(rule: Merge) -> List[str]:
    return [key for key, merge in STATS.items() if merge is rule]


def _without_failed_slice(now: Dict[str, Any], *, once: bool) -> Dict[str, Any]:
    """The stats of a parked job's failed delivery, less what its retry will count again.

    The retry sends the slice, so its output and duplicates are counted then. Skips: those
    of work done once, by this delivery (``once``), are kept (the check of the fetched
    records; every step's, unless the job is transformed per slice; the route's, unless it
    routed only a window).
    """
    steps = cast(List[Dict[str, Any]], now.get("steps") or [])
    per_slice = bool(now.get("transformed_per_slice"))
    again: List[Dict[str, Any]] = []
    left = now.get("records_input") or 0
    for step in steps:
        whole = (
            step.get("mode") == StepMode.VALIDATE
            if per_slice
            else step.get("mode") != StepMode.ROUTE or (step.get("records_in") or 0) >= left
        )
        if not (once and whole):
            again.append(step)
        left = step.get("records_out") or 0
    reasons: Dict[str, int] = dict(now.get("record_skip_reasons") or {})
    for step in again:
        for reason, count in cast(Dict[str, int], step.get("skip_reasons") or {}).items():
            reasons[reason] = reasons.get(reason, 0) - count
    reasons = {reason: count for reason, count in reasons.items() if count > 0}
    kept = {**now, "records_output": 0, "records_deduplicated": 0}
    kept["records_skipped"] = sum(reasons.values())
    kept["record_skip_reasons"] = reasons
    if per_slice:
        kept["steps"] = [step for step in steps if step not in again]
    return kept


def merge_parked_stats(previous: Optional[Dict[str, Any]], now: Dict[str, Any]) -> Dict[str, Any]:
    """The stats of a parked job's deliveries so far, as one job's (the row's ``stats``).

    ``previous`` is what the row held before this delivery (None or not a dict: this is
    the first). Counts are summed, the first delivery's fetch and transformation figures
    and steps kept (later ones neither fetch nor transform, unless the job is transformed
    per slice: then the times and steps add up), skip reasons and step retries added
    up, and the duration and throughput recomputed over the whole job.
    """
    was_per_slice = isinstance(previous, dict) and bool(previous.get("transformed_per_slice"))
    # This delivery ran the steps over all the records it had, and saved what they made.
    went_whole = was_per_slice and not now.get("transformed_per_slice") and bool(now.get("steps"))
    if not now.get("success", True):
        now = _without_failed_slice(now, once=went_whole or not isinstance(previous, dict))
    if not isinstance(previous, dict):
        return now
    merged = dict(now)
    if was_per_slice and not went_whole:
        merged["transformed_per_slice"] = True
    for key in _keys(Merge.SUM):
        if key in previous or key in now:
            total = (previous.get(key) or 0) + (now.get(key) or 0)
            merged[key] = round(total, 3) if isinstance(total, float) else total
    for key in _keys(Merge.FIRST):
        if previous.get(key) is not None:
            merged[key] = previous[key]
    for key in _keys(Merge.MAX):
        if key in previous or key in now:
            merged[key] = max(previous.get(key) or 0, now.get(key) or 0)
    if merged.get("record_rate_limit") is None and "record_rate_limit" in previous:
        # Lifted since: the job was still held back by it, which its waits are counted by.
        merged["record_rate_limit"] = previous["record_rate_limit"]
    if previous.get("sent_by_earlier_run"):
        merged["sent_by_earlier_run"] = True
    if previous.get("trace_kept") and not now.get("trace_kept"):
        # Each delivery is a trace of its own: point at one that can be opened.
        merged.update(trace_id=previous.get("trace_id"), trace_kept=True)
    added = _keys(Merge.SUM_BY_KEY)
    if now.get("transformed_per_slice") or went_whole:
        # Every delivery transformed its own slice, or, going over to the whole job, all
        # that was left of it.
        added.append("transformation_times")
        steps = add_steps(previous.get("steps") or [], now.get("steps") or [])
        if steps:
            merged["steps"] = steps
    for key in added:
        summed: Dict[str, float] = dict(previous.get(key) or {})
        current: Dict[str, float] = now.get(key) or {}
        for name, value in current.items():
            total = summed.get(name, 0) + value
            summed[name] = round(total, 3) if isinstance(total, float) else total
        if summed:
            merged[key] = summed
    fetches = add_fetches(previous.get("source_fetches") or {}, now.get("source_fetches") or {})
    if fetches:
        merged["source_fetches"] = fetches
    end = merged.get("end_time") or merged.get("start_time") or 0
    duration = max(0.0, end - (merged.get("start_time") or end))
    merged["duration_seconds"] = round(duration, 3)
    merged["throughput_records_per_second"] = (
        round(merged.get("records_output", 0) / duration, 2) if duration > 0 else 0
    )
    return merged
