"""OpenTelemetry tracing: init, which traces are kept, and W3C context across Kafka.

A job is one trace (``core/spans.py``). Whether it is worth keeping is known only when
the job ends, so it is not an OpenTelemetry ``Sampler`` (asked when a span starts) that
decides: every job's spans are recorded, held by :class:`JobSpanBuffer`, and exported
when the job failed, was slow, or falls in the sample — otherwise dropped. A failed
job therefore always has its trace. The decision is stored on the job
(``stats.trace_id`` / ``stats.trace_kept``), so a reader knows whether to look for one.
"""

import logging
import math
import os
import threading
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.propagate import extract, inject
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor
from opentelemetry.sdk.trace.sampling import (
    Decision,
    ParentBased,
    Sampler,
    SamplingResult,
    TraceIdRatioBased,
)
from opentelemetry.trace import Link, SpanContext, SpanKind, StatusCode
from opentelemetry.trace.span import TraceState
from opentelemetry.util.types import Attributes

from reflowfy.core.spans import JOB_KIND, ROOT_KIND
from reflowfy.observability.access_log import redact_path

logger = logging.getLogger(__name__)

_provider: Optional[Any] = None
_buffer: Optional["JobSpanBuffer"] = None

#: Requests no trace is made for: the probes, hit every few seconds by every kubelet
#: and scraper, and the live event stream, whose span would last as long as a console is
#: open. Anchored: ``/system/health`` is a real route, and so the query is matched too.
UNTRACED_URLS = r"^https?://[^/]+/(health|metrics|events)/?(\?.*)?$"


def _number(name: str, default: float) -> float:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        value = math.nan
    if math.isfinite(value):
        return value
    logger.warning(
        "%s is not a number; using %s",
        name,
        default,
        extra={"event": "tracing_setting_invalid", "setting": name},
    )
    return default


def _ratio(name: str, default: float) -> float:
    return min(1.0, max(0.0, _number(name, default)))


def _standard_ratio() -> float:
    """The share of traces the standard ``OTEL_TRACES_SAMPLER`` settings keep."""
    name = os.getenv("OTEL_TRACES_SAMPLER", "").strip().lower()
    if name.endswith("traceidratio"):
        return _ratio("OTEL_TRACES_SAMPLER_ARG", 1.0)
    return 0.0 if name.endswith("always_off") else 1.0


class TraceSettings(NamedTuple):
    """Which jobs' traces are kept."""

    #: The share of ordinary jobs whose trace is kept (``REFLOWFY_TRACE_SAMPLE_RATIO``;
    #: unset, what the standard ``OTEL_TRACES_SAMPLER`` / ``_ARG`` say, which used to
    #: decide for jobs too).
    sample_ratio: float
    #: Every failed job's trace is kept (``REFLOWFY_TRACE_KEEP_ERRORS``).
    keep_errors: bool = True
    #: A job at least this long is kept (``REFLOWFY_TRACE_SLOW_JOB_SECONDS``; None: off).
    slow_job_seconds: Optional[float] = None
    #: Spans held for one job; the rest are dropped and counted on its root span. The
    #: job's steps are always held, and as many failed spans again.
    max_buffered_spans: int = 500

    @classmethod
    def from_env(cls) -> "TraceSettings":
        slow = _number("REFLOWFY_TRACE_SLOW_JOB_SECONDS", 0.0)
        return cls(
            sample_ratio=_ratio("REFLOWFY_TRACE_SAMPLE_RATIO", _standard_ratio()),
            keep_errors=os.getenv("REFLOWFY_TRACE_KEEP_ERRORS", "true").strip().lower()
            not in ("false", "0", "no"),
            slow_job_seconds=slow if slow > 0 else None,
            max_buffered_spans=max(1, int(_number("REFLOWFY_TRACE_MAX_BUFFERED_SPANS", 500))),
        )

    def keeps(self, trace_id: int, failed: bool, seconds: float) -> bool:
        """Whether a job's trace is kept. The sample goes by the trace id, so every
        process (and a second look at the same job) agrees."""
        if failed and self.keep_errors:
            return True
        if self.slow_job_seconds is not None and seconds >= self.slow_job_seconds:
            return True
        return (trace_id & TraceIdRatioBased.TRACE_ID_LIMIT) < TraceIdRatioBased(
            self.sample_ratio
        ).bound


class _Job:
    __slots__ = ("root", "spans", "others", "failures", "dropped", "kept")

    def __init__(self, root: int) -> None:
        self.root = root
        self.spans: List[ReadableSpan] = []
        self.others = 0
        self.failures = 0
        self.dropped = 0
        self.kept: Optional[bool] = None

    def hold(self, span: ReadableSpan, limit: int) -> None:
        """Hold a finished span, unless ``limit`` others are held already.

        A step ends after everything inside it and a failure after what went well, so a
        plain limit dropped exactly those two: a step of the job is always held (there
        are as many as the pipeline has), and failed spans have a limit of their own."""
        if span.parent is None or span.parent.span_id != self.root:
            failed = span.status.status_code is StatusCode.ERROR
            if (self.failures if failed else self.others) >= limit:
                self.dropped += 1
                return
            if failed:
                self.failures += 1
            else:
                self.others += 1
        self.spans.append(span)


class JobSpanBuffer(SpanProcessor):
    """Holds each job's finished spans until its root span ends, then exports all of
    them or none (:meth:`TraceSettings.keeps`). Spans of no job pass straight through, and
    so does one that ends after its job did (the user's own, in a thread left behind)."""

    def __init__(self, export: SpanProcessor, settings: TraceSettings) -> None:
        self._export = export
        self.settings = settings
        self._jobs: Dict[int, _Job] = {}
        self._lock = threading.Lock()

    def on_start(self, span: Span, parent_context: Optional[Context] = None) -> None:
        if (span.attributes or {}).get(ROOT_KIND) == JOB_KIND:
            context = span.get_span_context()
            with self._lock:
                self._jobs[context.trace_id] = _Job(context.span_id)
        self._export.on_start(span, parent_context)

    def on_end(self, span: ReadableSpan) -> None:
        context = span.get_span_context()
        with self._lock:
            job = self._jobs.get(context.trace_id) if context is not None else None
            if job is None or context is None:
                held: Optional[List[ReadableSpan]] = [span]
            elif context.span_id != job.root:
                job.hold(span, self.settings.max_buffered_spans)
                held = None
            else:
                del self._jobs[context.trace_id]
                kept = job.kept
                if kept is None:
                    # A delivery that wrote no outcome did no work worth timing.
                    failed = span.status.status_code is StatusCode.ERROR
                    kept = self.settings.keeps(context.trace_id, failed, 0.0)
                held = [*job.spans, span] if kept else []
        for finished in held or ():
            self._export.on_end(finished)

    def decide(self, trace_id: int, failed: bool, seconds: float) -> Optional[bool]:
        """Decide whether the job of ``trace_id`` keeps its trace (None: not a job's).

        Asked again for the same job (its outcome is written again), a trace once kept
        stays kept: a job that failed after it looked done keeps its trace."""
        with self._lock:
            job = self._jobs.get(trace_id)
            if job is None:
                return None
            job.kept = bool(job.kept) or self.settings.keeps(trace_id, failed, seconds)
            return job.kept

    def dropped(self, trace_id: int) -> int:
        """Spans of the job left out so far because it had too many."""
        with self._lock:
            job = self._jobs.get(trace_id)
            return job.dropped if job is not None else 0

    def shutdown(self) -> None:
        self._export.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self._export.force_flush(timeout_millis)


class _RootSampler(Sampler):
    """A job's and a plan's root span are always recorded (the buffer decides about a
    job when it ends); any other root span follows the configured sampler."""

    def __init__(self, others: Sampler) -> None:
        self._others = others

    def should_sample(
        self,
        parent_context: Optional[Context],
        trace_id: int,
        name: str,
        kind: Optional[SpanKind] = None,
        attributes: Attributes = None,
        links: Optional[Sequence[Link]] = None,
        trace_state: Optional[TraceState] = None,
    ) -> SamplingResult:
        if attributes and attributes.get(ROOT_KIND):
            return SamplingResult(Decision.RECORD_AND_SAMPLE, attributes, trace_state)
        return self._others.should_sample(
            parent_context, trace_id, name, kind, attributes, links, trace_state
        )

    def get_description(self) -> str:
        return f"ReflowfyRoots({self._others.get_description()})"


def sampler() -> Sampler:
    """Request spans follow the standard ``OTEL_TRACES_SAMPLER*`` settings."""
    return ParentBased(root=_RootSampler(TraceIdRatioBased(_standard_ratio())))


def init_tracing(service_name: str = "reflowfy") -> None:
    """Configure the global tracer to export OTLP (to a collector, or Elastic APM).

    No-op when OTEL_EXPORTER_OTLP_ENDPOINT is blank (tracing disabled).
    """
    global _provider, _buffer
    if _provider is not None or not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    settings = TraceSettings.from_env()
    provider = TracerProvider(
        resource=Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", service_name)}),
        sampler=sampler(),
    )
    _buffer = JobSpanBuffer(BatchSpanProcessor(OTLPSpanExporter()), settings)
    provider.add_span_processor(_buffer)
    trace.set_tracer_provider(provider)
    _provider = provider
    # Log lines carry trace.id / span.id from the log record factory
    # (observability.context), not from opentelemetry-instrumentation-logging, whose
    # otelTraceID / otelSpanID fields are not the ECS names Kibana correlates on.
    logger.info(
        "Tracing on: job traces kept for failures=%s, slow>=%s s, and %.0f%% of the rest",
        settings.keep_errors,
        settings.slow_job_seconds,
        settings.sample_ratio * 100,
        extra={
            "event": "tracing_enabled",
            "sample_ratio": settings.sample_ratio,
            "keep_errors": settings.keep_errors,
            "slow_job_seconds": settings.slow_job_seconds,
        },
    )


def shutdown_tracing() -> None:
    """Send the spans still queued, then stop exporting (a service's shutdown).

    The batch exporter sends every 5 s, and the SDK's own flush is an ``atexit`` hook:
    uvicorn ends its process by re-raising the signal, which runs none.
    """
    global _provider, _buffer
    provider, _provider, _buffer = _provider, None, None
    if provider is None:
        return
    try:
        provider.shutdown()
    except Exception:
        logger.warning(
            "Spans still queued could not be sent", exc_info=True, extra={"event": "tracing_error"}
        )
        return
    # Not "sent": the exporter logs a collector that refused them, it does not raise.
    logger.info("Tracing stopped; queued spans exported", extra={"event": "tracing_flushed"})


def decide_job_trace(failed: bool, seconds: float) -> Optional[Tuple[str, bool]]:
    """Decide whether the job being run keeps its trace: ``(trace id, kept)``.

    None without tracing, or outside a job's trace."""
    buffer = _buffer
    context = trace.get_current_span().get_span_context()
    if buffer is None:
        return None
    kept = buffer.decide(context.trace_id, failed, seconds)
    if kept is None:
        return None
    return format(context.trace_id, "032x"), kept


def job_spans_dropped() -> int:
    """Spans the job being run lost to the buffer's cap (0 without tracing)."""
    buffer = _buffer
    if buffer is None:
        return 0
    return buffer.dropped(trace.get_current_span().get_span_context().trace_id)


def flush_tracing(timeout_ms: int = 5000) -> None:
    """Send the spans still buffered, for a process that ends without its exit handlers."""
    flush = getattr(trace.get_tracer_provider(), "force_flush", None)  # none when disabled
    if flush is not None:
        flush(timeout_ms)


def hide_query_values(span: Any, scope: Dict[str, Any]) -> None:
    """Keep out of a request's span what the access log hides of its query string
    (credentials, the run's reason): the instrumentation copies the query as it came."""
    attributes: Mapping[str, Any] = getattr(span, "attributes", None) or {}  # none: not recorded
    raw = "?" + scope.get("query_string", b"").decode("latin-1")
    # Not from http.url itself: its query is unquoted, so a value's own & would split it.
    query = redact_path(raw)
    if query == raw:
        return
    for name in ("http.url", "http.target", "url.full"):
        if "?" in str(attributes.get(name)):
            span.set_attribute(name, str(attributes[name]).partition("?")[0] + query)
    if "url.query" in attributes:
        span.set_attribute("url.query", query[1:])


def instrument_fastapi(app: Any) -> None:
    """Auto-instrument a FastAPI app (no-op if tracing disabled or lib missing).

    ``/health``, ``/metrics`` and ``/events`` make no span, unless the standard
    ``OTEL_PYTHON[_FASTAPI]_EXCLUDED_URLS`` say which requests to leave out instead.
    """
    if not os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return
    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        theirs = os.getenv("OTEL_PYTHON_FASTAPI_EXCLUDED_URLS") or os.getenv(
            "OTEL_PYTHON_EXCLUDED_URLS"
        )
        excluded = None if theirs else UNTRACED_URLS
        FastAPIInstrumentor.instrument_app(
            app, excluded_urls=excluded, server_request_hook=hide_query_values
        )
    except ImportError:
        pass  # optional package: requests are not traced
    except Exception:
        logging.getLogger(__name__).warning(
            "FastAPI tracing not enabled", exc_info=True, extra={"event": "tracing_error"}
        )


def inject_trace_context(carrier: Dict[str, Any]) -> None:
    """Inject the current span's W3C traceparent into a dict carrier (job metadata)."""
    inject(carrier)


def linked_span(carrier: Optional[Dict[str, Any]]) -> Optional[SpanContext]:
    """The span a carrier (job metadata) names: the plan a job follows from."""
    context = trace.get_current_span(extract(carrier or {})).get_span_context()
    return context if context.is_valid else None
