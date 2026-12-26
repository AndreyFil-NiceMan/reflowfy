"""Spans for the steps of one job: fetch, validation, each transformation, routing,
dedup and every send.

A job is one trace: the worker's ``process_job`` span is its root and the steps here
are its children, so a job reads as a waterfall from its source to each destination.
With no tracer configured (``reflowfy test``, a unit test, a deployment without an
OTLP endpoint) every span is OpenTelemetry's no-op one and nothing is recorded.

What a span may carry: names, modes, counts, durations, an error's type, and where a
destination writes (a topic, a host). Never a record, a parameter's value, a
credential, a message key, a full URL or an error's message (it can quote any of
them). Per-record happenings (a retry, a record's failure) are span *events*, at most
:data:`MAX_EVENTS` per span; the rest are counted in ``reflowfy.events_dropped``.

A trace may be off, or not kept, so the steps are also written down for the job row:
:func:`record_timeline`.
"""

import asyncio
import logging
import os
import sys
import time
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, Dict, Generator, List, Mapping, Optional

from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.trace import Span, SpanContext, Status, StatusCode, Tracer

from reflowfy.core.exceptions import SkipJob, failure_type
from reflowfy.core.record_rate import RecordRateStopped

logger = logging.getLogger(__name__)

#: Events kept on one span; a per-record step over a large job would add thousands.
MAX_EVENTS = 20
TRACER_NAME = "reflowfy"
#: What the framework's own attributes start with; the job's trace is read back without it.
ATTRIBUTE_PREFIX = "reflowfy."
#: Set on a root span the framework always records: a job's (``job``), a plan's (``plan``).
ROOT_KIND = f"{ATTRIBUTE_PREFIX}kind"
JOB_KIND = "job"
PLAN_KIND = "plan"
#: Steps kept in a job's timeline, the last one always: one transformed per slice can run
#: its steps many times.
MAX_TIMELINE = 50


class _Timeline:
    """The steps of one job as they run, one at a time; a span inside a step is part of it."""

    def __init__(self, steps: List[Dict[str, Any]]) -> None:
        self.steps = steps
        self.running: Optional[Dict[str, Any]] = None
        self._began = time.perf_counter()

    def _now_ms(self) -> float:
        return round((time.perf_counter() - self._began) * 1000, 1)

    def begin(self, name: str) -> Optional[Dict[str, Any]]:
        if self.running is not None:
            return None
        if len(self.steps) == MAX_TIMELINE:
            self.steps.pop()
        self.running = {"step": name, "start_ms": self._now_ms()}
        self.steps.append(self.running)
        return self.running

    def end(self, step: Dict[str, Any], failed: bool) -> None:
        self.running = None
        step["duration_ms"] = round(self._now_ms() - step["start_ms"], 1)
        if failed:
            step["failed"] = True


_timeline: ContextVar[Optional[_Timeline]] = ContextVar("reflowfy_timeline", default=None)


@contextmanager
def record_timeline(into: List[Dict[str, Any]]) -> Generator[None, None, None]:
    """Write each step opened inside this block down in ``into``, tracing on or off.

    One entry per step, in order: ``step`` (the span's name), ``start_ms`` from the start
    of the block, ``duration_ms`` (missing while it runs), its record counts, the ``mode`` a
    transformation ran in (``skipped``: declined, it did not run) and, for the
    step an error ended, ``failed``.
    """
    token = _timeline.set(_Timeline(into))
    try:
        yield
    finally:
        _timeline.reset(token)


def _tracer() -> Tracer:
    return trace.get_tracer(TRACER_NAME)


def steps_enabled() -> bool:
    """Whether step spans are made (``REFLOWFY_TRACE_STEPS``, on unless ``false``/``0``)."""
    return os.getenv("REFLOWFY_TRACE_STEPS", "true").strip().lower() not in ("false", "0", "no")


def set_attributes(span: Span, attributes: Mapping[str, Any]) -> None:
    """Set ``reflowfy.<key>`` for each value that is set (None is left out)."""
    for key, value in attributes.items():
        if value is not None:
            span.set_attribute(f"{ATTRIBUTE_PREFIX}{key}", value)


def mark_failed(span: Span, error: BaseException) -> None:
    """Mark ``span`` as failed by ``error``: its status and the error's type.

    ``SkipJob`` is a decision of the pipeline, and ``RecordRateStopped`` says the run
    was ended while the job waited to send: not failures. Nor is ``CancelledError``: a
    send cut short because another one failed or was stopped. The span says which it was
    and keeps its status.
    """
    if isinstance(error, (SkipJob, RecordRateStopped, asyncio.CancelledError)):
        span.set_attribute(f"{ATTRIBUTE_PREFIX}stopped_by", type(error).__name__)
        return
    _set_failed(span, failure_type(error))


def _set_failed(span: Span, error_type: str) -> None:
    span.set_status(Status(StatusCode.ERROR))
    span.set_attribute("exception.type", error_type)


class OpenSpan:
    """A span that is current from when it is opened until :meth:`close`.

    A ``with`` block closes it. Code whose body is already a ``try`` with its own
    handlers opens it before the ``try`` and closes it in the ``finally``, where
    :meth:`close` finds the error on its way out.
    """

    def __init__(self, span: Span, step: Optional[str] = None) -> None:
        self.span = span
        self._timeline = _timeline.get() if step is not None else None
        self._entry = self._timeline.begin(step) if self._timeline and step else None
        self._token: Optional[Any] = otel_context.attach(trace.set_span_in_context(span))
        # An error a caller is already handling is not this span's.
        self._handled = sys.exc_info()[1]
        self._failed = False

    def __enter__(self) -> "OpenSpan":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def set(self, **attributes: Any) -> None:
        set_attributes(self.span, attributes)
        if self._entry is not None:
            told = {k: attributes.get(k) for k in ("mode", "records_in", "records_out")}
            self._entry.update({k: v for k, v in told.items() if v is not None})

    def failed(self, error_type: str) -> None:
        """Mark the span failed by an error that was already handled inside it."""
        _set_failed(self.span, error_type)
        self._failed = True

    def follows(self, other: Optional[SpanContext]) -> None:
        """Link to the span this one follows from (None: nothing)."""
        if other is not None:
            self.span.add_link(other)

    def close(self, **attributes: Any) -> None:
        """End the span (once). Called while an error propagates, it is marked failed."""
        if self._token is None:
            return
        token, self._token = self._token, None
        self.set(**attributes)
        error = sys.exc_info()[1]
        if error is not None and error is not self._handled:
            mark_failed(self.span, error)
            # A step of the job that was cancelled is the one a time limit ended.
            self._failed = not isinstance(error, (SkipJob, RecordRateStopped))
        if self._timeline is not None and self._entry is not None:
            self._timeline.end(self._entry, self._failed)
        otel_context.detach(token)
        self.span.end()


def open_step(name: str, **attributes: Any) -> OpenSpan:
    """Open the span of one step of the job being run; ``reflowfy.<key>`` attributes."""
    if steps_enabled():
        span = _tracer().start_span(name)
    else:
        # What runs inside still belongs to the span around it (its log lines' ids).
        span = trace.NonRecordingSpan(trace.get_current_span().get_span_context())
    step = OpenSpan(span, name)
    step.set(**attributes)
    return step


def open_root(name: str, kind: str, **attributes: Any) -> OpenSpan:
    """Open a span that starts a trace of its own: a job's ``process_job``, a run's
    ``plan``. It has no parent whatever span is current (a job run in the manager's
    process must not join a request's trace); :meth:`OpenSpan.follows` links it to one.
    """
    span = _tracer().start_span(name, context=otel_context.Context(), attributes={ROOT_KIND: kind})
    set_attributes(span, attributes)
    return OpenSpan(span)


def annotate(describe: Callable[[], Mapping[str, Any]]) -> None:
    """Set the ``reflowfy.<key>`` attributes ``describe`` returns on the current span.

    ``describe`` may be the user's code (a destination's ``span_target``): it is called
    only for a span that is recorded, and an error in it leaves the span without them."""
    span = trace.get_current_span()
    if not span.is_recording():
        return
    try:
        set_attributes(span, describe())
    except Exception:
        logger.warning("Span not described", exc_info=True, extra={"event": "span_not_described"})


def add_event(name: str, **attributes: Any) -> None:
    """Add an event to the current span, at most :data:`MAX_EVENTS` of them.

    For what happens per record (a retry, a failure): its position and an error's
    type, never a value. Past the cap the span counts what was left out.
    """
    span = trace.get_current_span()  # one that is not recorded ignores what it is given
    events: Any = getattr(span, "events", ())
    if len(events) < MAX_EVENTS:
        span.add_event(name, {k: v for k, v in attributes.items() if v is not None})
        return
    kept: Any = getattr(span, "attributes", None) or {}
    dropped = f"{ATTRIBUTE_PREFIX}events_dropped"
    span.set_attribute(dropped, int(kept.get(dropped, 0)) + 1)
