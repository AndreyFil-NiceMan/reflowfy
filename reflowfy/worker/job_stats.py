"""What a worker records about one job: ``JobStats`` (stored as the job row's
``stats`` JSON) and how the applied steps land in it."""

import time
from typing import Any, Dict, List, Optional


from reflowfy.execution.job_runner import (
    log_skipped_records,
)
from reflowfy.execution.transformation_runner import AppliedStep
from reflowfy.observability import metrics
from reflowfy.observability.metrics import JobOutcome
from reflowfy.observability.logging import get_logger
from reflowfy.core.record_steps import count_skip_reason
from reflowfy.core.start_buffer import StartRequest
from reflowfy.destinations.record import RecordDestination
from reflowfy.store.states import JobState

logger = get_logger("worker.executor")


class JobStats:
    """Statistics for a job execution."""

    def __init__(self) -> None:
        """Initialize job statistics."""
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
        self.error: Optional[str] = None
        self.error_type: Optional[str] = None
        self.error_traceback: Optional[str] = None
        self.success = False
        self.deduplicated = False
        # Records dropped before the send because another job already sent them.
        self.records_deduplicated = 0
        self.skip_reason: Optional[str] = None
        # Records dropped with SkipRecord, and why (reason -> count, bounded).
        self.records_skipped = 0
        self.record_skip_reasons: Dict[str, int] = {}
        # Another delivery of this job already claimed it; this message was skipped.
        self.redelivered = False
        # The execution was cancelled before this job started; the message was skipped.
        self.cancelled = False
        # The execution was paused before this job started: the job went back to pending
        # unstarted (resume sends it again) and the message was skipped.
        self.paused = False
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
        # job_retry (only for a pipeline that sets it): retries scheduled so far, and the
        # failures that led to them (type + short message, the last ERROR_HISTORY_MAX).
        self.retry_count: Optional[int] = None
        self.error_history: Optional[List[Dict[str, str]]] = None
        # This failure was not final: the job went back to pending to be retried.
        self.retry_scheduled = False
        self.retry_in_seconds: Optional[float] = None
        # The job message carries a job_retry config: a run that ends any other way than
        # a failure keeps the retry count earlier runs left (else a job that needed
        # retries looks, after the fact, like one that worked first time).
        self.job_retry_enabled = False
        # The token this delivery's claim wrote to jobs.claimed_by (None: the job has no
        # row, or the claim failed open). Not stored: it fences this delivery's writes.
        self.claim_token: Optional[str] = None
        # The job was taken from this delivery before it saved its outcome (lease
        # expired and another delivery claimed it, or it was cancelled / failed by the
        # lease sweep): the row is not ours to write.
        self.claim_lost = False
        # start_pipeline / pipeline_destination: the child runs to save with the job's
        # outcome (not stored here: the pipeline_starts rows are), the depth of this job's
        # execution, and {target: {"runs", "records"}} for the stats JSON.
        self.pipeline_starts: List[StartRequest] = []
        self.start_depth = 0
        self.started_pipelines: Dict[str, Dict[str, int]] = {}
        # The pipeline's record rate limit (records/min; None: none): the tokens this job's
        # sends took and the seconds they waited for them. Stopped: the execution ended
        # while it waited, so it stopped sending and ends cancelled.
        self.record_rate_limit: Optional[float] = None
        self.record_rate_tokens = 0
        self.record_rate_sends = 0
        self.record_rate_carried = 0
        self.record_rate_wait_seconds = 0.0
        self.record_rate_stopped = False
        # Parking (worker/parking.py). ``parked_sent``: how many of a parked job's records
        # earlier deliveries sent (None: the job was not parked, this delivery runs it
        # from the start). ``parked``: this delivery sent a slice and handed the job back,
        # ``records_left`` of its records still to send, the next delivery due in
        # ``resume_in_seconds``. ``record_rate_parks``: times the job was parked so far.
        self.parked_sent: Optional[int] = None
        self.parked = False
        self.records_left = 0
        self.resume_in_seconds = 0.0
        self.record_rate_parks = 0
        # The row's stats before this delivery of a parked job (merged into what it saves).
        self.previous_stats: Optional[Dict[str, Any]] = None

    @property
    def outcome(self) -> JobOutcome:
        """The ``reflowfy_jobs_processed_total`` status label for this delivery.

        Finer than :attr:`stored_state`: a job dropped with ``SkipJob`` is stored
        ``completed`` but counted ``skipped``, and a delivery skipped because the job
        was cancelled or already claimed stores nothing at all.
        """
        if self.record_rate_stopped:
            return JobOutcome.RECORD_RATE_STOPPED
        if self.cancelled:
            return JobOutcome.CANCELLED
        if self.paused:
            return JobOutcome.PAUSED
        if self.claim_lost:
            return JobOutcome.SUPERSEDED
        if self.parked:
            return JobOutcome.PARKED
        if self.retry_scheduled:
            return JobOutcome.RETRY_SCHEDULED
        if self.redelivered:
            return JobOutcome.REDELIVERED
        if self.deduplicated:
            return JobOutcome.DEDUPLICATED
        if self.skip_reason is not None:
            return JobOutcome.SKIPPED
        return JobOutcome.COMPLETED if self.success else JobOutcome.FAILED

    @property
    def stored_state(self) -> str:
        """The job row's state once this run ends (see :attr:`outcome`)."""
        if self.retry_scheduled or self.parked:
            return JobState.PENDING
        if self.record_rate_stopped:
            return JobState.CANCELLED
        if self.deduplicated:
            return JobState.DEDUPLICATED
        return JobState.COMPLETED if self.success else JobState.FAILED

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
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
            "error": self.error,
            "skip_reason": self.skip_reason,
            "records_skipped": self.records_skipped,
            "record_skip_reasons": self.record_skip_reasons,
            "success": self.success,
            # The exception class of a failed job (never its message): what tells a
            # RecordValidationError or PermanentDestinationError apart from other failures.
            **({"error_type": self.error_type} if self.error_type else {}),
            # Only once the job had a destination (one that failed before it has none).
            **({"destination_type": self.destination_type} if self.destination_type else {}),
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
            # Only with job_retry, so other jobs' stats keep their shape.
            **({"retry_count": self.retry_count} if self.retry_count is not None else {}),
            **({"error_history": self.error_history} if self.error_history is not None else {}),
            **(
                {"retry_scheduled": True, "retry_in_seconds": self.retry_in_seconds}
                if self.retry_scheduled
                else {}
            ),
            # Only under a record rate limit, so other jobs' stats keep their shape.
            **(
                {
                    "record_rate_limit": self.record_rate_limit,
                    "record_rate_tokens": self.record_rate_tokens,
                    "record_rate_sends": self.record_rate_sends,
                    "record_rate_carried": self.record_rate_carried,
                    "record_rate_wait_seconds": round(self.record_rate_wait_seconds, 3),
                }
                if self.record_rate_limit is not None
                else {}
            ),
            # The run ended while the job waited for tokens: it stopped mid-send.
            **({"record_rate_stopped": True} if self.record_rate_stopped else {}),
            # Only for a job that was parked, so other jobs' stats keep their shape.
            **({"record_rate_parks": self.record_rate_parks} if self.record_rate_parks else {}),
            **(
                {
                    "parked": True,
                    "records_left": self.records_left,
                    "resume_in_seconds": round(self.resume_in_seconds, 3),
                }
                if self.parked
                else {}
            ),
            # Only when the job started pipelines, so other jobs' stats keep their shape.
            **({"started_pipelines": self.started_pipelines} if self.started_pipelines else {}),
        }


def report_steps(applied: List[AppliedStep], stats: "JobStats", pipeline_name: str) -> None:
    """Time, log and count each applied step; its skipped records go on ``stats``."""
    for step in applied:
        stats.transformation_times[step.name] = round(step.duration, 3)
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
    return entry


def destination_type(destination: Any) -> str:
    """The class a job sent to; for a record destination (``fan_out``,
    ``@destination(per_record=True)``) the classes it routed to, sorted and joined
    (``"ApiDestination, KafkaDestination"``), or its own when it routed none."""
    if isinstance(destination, RecordDestination):
        chosen = sorted({type(d).__name__ for d in destination.destinations})
        if chosen:
            return ", ".join(chosen)
    return type(destination).__name__


# What a parked job's deliveries add up (summed into the row's stats); every other field
# is the latest delivery's, but for the ones the first delivery alone knows (below).
_SUMMED = (
    "records_output",
    "records_deduplicated",
    "records_skipped",
    "destination_write_time",
    "record_rate_tokens",
    "record_rate_sends",
    "record_rate_carried",
    "record_rate_wait_seconds",
)
_FIRST = ("start_time", "records_input", "transformation_times", "skip_reason")


def _merged_steps(
    previous: Optional[List[Dict[str, Any]]], now: Optional[List[Dict[str, Any]]]
) -> List[Dict[str, Any]]:
    """The steps of a parked job's deliveries as one job's: the earlier deliveries' list,
    each later step added into the earlier entry of its name and mode (a resumed delivery
    reports only its route, or nothing: it neither fetches nor transforms), records and
    time summed. A step no earlier delivery had is appended."""
    merged: List[Dict[str, Any]] = [dict(entry) for entry in previous or []]
    matched: set[int] = set()
    for step in now or []:
        at = next(
            (
                i
                for i, entry in enumerate(merged)
                if i not in matched
                and (entry.get("name"), entry.get("mode")) == (step.get("name"), step.get("mode"))
            ),
            None,
        )
        if at is None:
            merged.append(dict(step))
            matched.add(len(merged) - 1)
            continue
        matched.add(at)
        entry = merged[at]
        for key in ("records_in", "records_out"):
            entry[key] = (entry.get(key) or 0) + (step.get(key) or 0)
        entry["duration_ms"] = round(
            (entry.get("duration_ms") or 0) + (step.get("duration_ms") or 0), 1
        )
        reasons: Dict[str, int] = dict(entry.get("skip_reasons") or {})
        added: Dict[str, int] = step.get("skip_reasons") or {}
        for reason, times in added.items():
            reasons[reason] = reasons.get(reason, 0) + times
        if reasons:
            entry["skip_reasons"] = reasons
    return merged


def merge_parked_stats(previous: Optional[Dict[str, Any]], now: Dict[str, Any]) -> Dict[str, Any]:
    """The stats of a parked job's deliveries so far, as one job's (the row's ``stats``).

    ``previous`` is what the row held before this delivery (None or not a dict: this is
    the first). Counts are summed, the first delivery's fetch and transformation figures
    kept (later ones neither fetch nor transform), steps, skip reasons and step retries
    added up, and the duration and throughput recomputed over the whole job.
    """
    if not isinstance(previous, dict):
        return now
    merged = dict(now)
    if not now.get("success", True):
        # A failed delivery's slice did not arrive: it is not output (the retry sends it).
        now = {**now, "records_output": 0}
    for key in _SUMMED:
        if key in previous or key in now:
            total = (previous.get(key) or 0) + (now.get(key) or 0)
            merged[key] = round(total, 3) if isinstance(total, float) else total
    for key in _FIRST:
        if key in previous:
            merged[key] = previous[key]
    steps = _merged_steps(previous.get("steps"), now.get("steps"))
    if steps:
        merged["steps"] = steps
    for key in ("record_skip_reasons", "step_retries"):
        summed: Dict[str, int] = dict(previous.get(key) or {})
        current: Dict[str, int] = now.get(key) or {}
        for name, times in current.items():
            summed[name] = summed.get(name, 0) + times
        if summed:
            merged[key] = summed
    end = merged.get("end_time") or merged.get("start_time") or 0
    duration = max(0.0, end - (merged.get("start_time") or end))
    merged["duration_seconds"] = round(duration, 3)
    merged["throughput_records_per_second"] = (
        round(merged.get("records_output", 0) / duration, 2) if duration > 0 else 0
    )
    return merged
