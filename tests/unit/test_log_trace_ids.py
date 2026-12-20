"""Log lines carry the current span's ECS ``trace.id`` / ``span.id``.

They used to carry ``otelTraceID`` / ``otelSpanID`` (opentelemetry-instrumentation-
logging), names Kibana does not correlate on, so a line could not be found from its
trace. The ids are taken when the record is made, in the caller's context: the
Elasticsearch handler formats on a thread of its own, where no span is current.
"""

import json
import logging
import threading
from typing import List

import pytest
from opentelemetry.sdk.trace import TracerProvider

from reflowfy.observability import context as context_mod
from reflowfy.observability.context import log_context
from reflowfy.observability.logging import ECSJSONFormatter, setup_logging


class _Keep(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture
def kept(monkeypatch):
    monkeypatch.setenv("LOG_DESTINATION", "stdout")
    logger = setup_logging("test")  # installs the record factory, no log_context needed
    handler = _Keep()
    logger.addHandler(handler)
    yield handler
    logger.removeHandler(handler)


def _line(record: logging.LogRecord) -> dict:
    return json.loads(ECSJSONFormatter("test").format(record))


def test_a_line_inside_a_span_carries_its_ecs_ids(kept):
    tracer = TracerProvider().get_tracer("t")
    with tracer.start_as_current_span("job") as span:
        logging.getLogger("reflowfy.test").info("inside")
    ids = span.get_span_context()

    line = _line(kept.records[-1])
    assert line["trace.id"] == format(ids.trace_id, "032x")
    assert line["span.id"] == format(ids.span_id, "016x")
    assert len(line["trace.id"]) == 32 and len(line["span.id"]) == 16
    assert not any(key.startswith("otel") for key in line)


def test_a_line_outside_any_span_carries_none(kept):
    logging.getLogger("reflowfy.test").info("outside")
    line = _line(kept.records[-1])
    assert "trace.id" not in line and "span.id" not in line


def test_the_ids_sit_beside_the_bound_context(kept):
    tracer = TracerProvider().get_tracer("t")
    with log_context(execution_id="e1", job_id="j1"), tracer.start_as_current_span("job"):
        logging.getLogger("reflowfy.test").info("both", extra={"job_id": "own"})

    line = _line(kept.records[-1])
    assert (line["execution_id"], line["job_id"]) == ("e1", "own")
    assert "trace.id" in line and "span.id" in line


def test_a_record_formatted_on_another_thread_keeps_the_callers_ids(kept):
    """What the Elasticsearch handler does: it formats records from its queue."""
    tracer = TracerProvider().get_tracer("t")
    with tracer.start_as_current_span("job") as span:
        logging.getLogger("reflowfy.test").info("queued")
    record = kept.records[-1]
    lines: List[dict] = []
    formatter = threading.Thread(target=lambda: lines.append(_line(record)))
    formatter.start()
    formatter.join()

    assert lines[0]["trace.id"] == format(span.get_span_context().trace_id, "032x")


def test_the_factory_is_installed_once(monkeypatch):
    monkeypatch.setenv("LOG_DESTINATION", "stdout")
    setup_logging("test")
    factory = logging.getLogRecordFactory()
    setup_logging("test")
    context_mod.install_context_filter()
    assert logging.getLogRecordFactory() is factory
