"""init_tracing / instrument_fastapi: on with an OTLP endpoint, inert without one.

The OTel globals (the tracer provider) are process-wide and
set-once, so every test stubs the pieces init_tracing would install rather than
installing them for real.
"""

import re
import sys
from typing import Any, Dict, List

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import opentelemetry.exporter.otlp.proto.http.trace_exporter as otlp_exporter
import opentelemetry.instrumentation.fastapi as otel_fastapi
import opentelemetry.sdk.trace.export as sdk_export
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from reflowfy.core import spans
from reflowfy.observability import process, tracing
from test_worker_executor_paths import capture_logs


class _FakeExporter:
    def __init__(self) -> None:
        self.created = True


class _FakeProcessor:
    def __init__(self, exporter: Any) -> None:
        self.exporter = exporter

    def on_start(self, *args: Any, **kwargs: Any) -> None:
        pass

    def on_end(self, *args: Any, **kwargs: Any) -> None:
        pass

    def shutdown(self) -> None:
        pass

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


@pytest.fixture
def otel(monkeypatch) -> Dict[str, List[Any]]:
    """Stub exporter, processor and provider install."""
    seen: Dict[str, List[Any]] = {"providers": []}

    monkeypatch.setattr(tracing, "_provider", None)
    monkeypatch.setattr(tracing, "_buffer", None)
    monkeypatch.setattr(otlp_exporter, "OTLPSpanExporter", _FakeExporter)
    monkeypatch.setattr(sdk_export, "BatchSpanProcessor", _FakeProcessor)
    monkeypatch.setattr(tracing.trace, "set_tracer_provider", seen["providers"].append)
    return seen


class TestInitTracing:
    def test_disabled_without_endpoint(self, monkeypatch, otel):
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
        tracing.init_tracing("api")
        assert otel["providers"] == []
        assert tracing._provider is None

    def test_blank_endpoint_counts_as_disabled(self, monkeypatch, otel):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
        tracing.init_tracing("api")
        assert otel["providers"] == []

    def test_enabled_installs_provider_named_after_service(self, monkeypatch, otel):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        monkeypatch.delenv("OTEL_SERVICE_NAME", raising=False)

        tracing.init_tracing("worker")

        assert len(otel["providers"]) == 1
        provider = otel["providers"][0]
        assert provider.resource.attributes["service.name"] == "worker"
        processors = provider._active_span_processor._span_processors
        [buffer] = processors  # each job's spans wait there for the job's outcome
        assert isinstance(buffer, tracing.JobSpanBuffer)
        assert isinstance(buffer._export, _FakeProcessor)
        assert isinstance(buffer._export.exporter, _FakeExporter)
        assert tracing._provider is provider

    def test_otel_service_name_env_wins(self, monkeypatch, otel):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        monkeypatch.setenv("OTEL_SERVICE_NAME", "custom-name")
        tracing.init_tracing("api")
        assert otel["providers"][0].resource.attributes["service.name"] == "custom-name"

    def test_second_call_is_a_no_op(self, monkeypatch, otel):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        tracing.init_tracing("api")
        tracing.init_tracing("api")
        assert len(otel["providers"]) == 1


class TestShutdownTracing:
    def test_sends_what_is_queued_once(self, monkeypatch, otel):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        tracing.init_tracing("api")
        stopped: List[str] = []
        monkeypatch.setattr(otel["providers"][0], "shutdown", lambda: stopped.append("sent"))
        with capture_logs("reflowfy.observability.tracing") as logs:
            tracing.shutdown_tracing()
            tracing.shutdown_tracing()
        assert stopped == ["sent"] and logs == ["Tracing stopped; queued spans exported"]
        assert tracing._provider is None

    def test_a_kept_jobs_spans_arrive_though_the_exporter_was_not_due(self, monkeypatch):
        arrived = InMemorySpanExporter()
        waiting = BatchSpanProcessor(arrived, schedule_delay_millis=600_000)
        buffer = tracing.JobSpanBuffer(waiting, tracing.TraceSettings(sample_ratio=1.0))
        provider = TracerProvider()
        provider.add_span_processor(buffer)
        monkeypatch.setattr(tracing, "_provider", provider)
        monkeypatch.setattr(tracing, "_buffer", buffer)
        monkeypatch.setattr(spans, "_tracer", lambda: provider.get_tracer("t"))
        with spans.open_root("process_job", spans.JOB_KIND), spans.open_step("dedup"):
            pass
        assert arrived.get_finished_spans() == ()
        tracing.shutdown_tracing()
        assert [s.name for s in arrived.get_finished_spans()] == ["dedup", "process_job"]

    def test_a_collector_that_is_gone_does_not_stop_the_shutdown(self, monkeypatch, otel):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        tracing.init_tracing("api")

        def refused() -> None:
            raise ConnectionError("collector gone")

        monkeypatch.setattr(otel["providers"][0], "shutdown", refused)
        with capture_logs("reflowfy.observability.tracing") as logs:
            tracing.shutdown_tracing()
        assert logs == ["Spans still queued could not be sent"]

    def test_the_api_starts_it_after_logging_and_flushes_when_it_stops(self, monkeypatch):
        import reflowfy.api.app as api_app

        order: List[str] = []
        monkeypatch.setattr(api_app, "discover_and_load_pipelines", lambda: None)
        monkeypatch.setattr(process, "setup_logging", lambda **_: order.append("logging"))
        monkeypatch.setattr(process, "init_tracing", lambda **k: order.append(k["service_name"]))
        monkeypatch.setattr(api_app, "shutdown_tracing", lambda: order.append("flushed"))
        with TestClient(api_app.create_app()):
            order.append("served")
        assert order == ["logging", "api", "served", "flushed"]


def test_leaving_sends_the_spans_then_the_logs_and_ends_the_process(monkeypatch) -> None:
    calls: List[Any] = []
    monkeypatch.setattr(process, "flush_tracing", lambda: calls.append("spans"))
    monkeypatch.setattr(process.logging, "shutdown", lambda: calls.append("logs"))
    monkeypatch.setattr(process.os, "_exit", calls.append)
    process.leave(1)
    assert calls == ["spans", "logs", 1]


class TestInstrumentFastapi:
    @pytest.fixture
    def instrumented(self, monkeypatch) -> List[Any]:
        apps: List[Any] = []
        monkeypatch.setattr(
            otel_fastapi.FastAPIInstrumentor,
            "instrument_app",
            staticmethod(
                lambda app, **kwargs: apps.append(
                    (app, kwargs["excluded_urls"], kwargs["server_request_hook"])
                )
            ),
        )
        return apps

    def test_no_op_without_endpoint(self, monkeypatch, instrumented):
        monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
        tracing.instrument_fastapi(FastAPI())
        assert instrumented == []

    def test_instruments_app_when_enabled(self, monkeypatch, instrumented):
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        app = FastAPI()
        monkeypatch.delenv("OTEL_PYTHON_FASTAPI_EXCLUDED_URLS", raising=False)
        tracing.instrument_fastapi(app)
        # Probes make no span; the standard variable replaces what is left out.
        monkeypatch.setenv("OTEL_PYTHON_FASTAPI_EXCLUDED_URLS", "ready")
        tracing.instrument_fastapi(app)
        monkeypatch.delenv("OTEL_PYTHON_FASTAPI_EXCLUDED_URLS")
        monkeypatch.setenv("OTEL_PYTHON_EXCLUDED_URLS", "ready")
        tracing.instrument_fastapi(app)
        hook = tracing.hide_query_values
        assert instrumented == [
            (app, tracing.UNTRACED_URLS, hook),
            (app, None, hook),
            (app, None, hook),
        ]

    @pytest.mark.parametrize(
        "path, probe",
        [
            ("/health", True),
            ("/metrics", True),
            ("/system/health", False),
            ("/health/x", False),
        ],
    )
    def test_only_the_probes_are_left_out(self, path, probe):
        assert bool(re.search(tracing.UNTRACED_URLS, f"http://api:8001{path}")) is probe

    @pytest.mark.parametrize(
        "path, stream",
        [
            ("/events", True),
            ("/events?execution=e", True),
            ("/events/x", False),
            ("/x/events", False),
        ],
    )
    def test_the_event_stream_is_left_out(self, path, stream):
        assert bool(re.search(tracing.UNTRACED_URLS, f"http://api:8001{path}")) is stream

    def test_a_requests_span_hides_what_the_access_log_hides(self):
        raw = "run_reason=for%20Dana%20%26%20co&n=7"
        shown = "run_reason=***&n=7"
        unquoted = "run_reason=for Dana & co&n=7"
        with TracerProvider().get_tracer("t").start_as_current_span("r") as span:
            span.set_attributes(
                {
                    "http.url": f"http://h/run?{unquoted}",
                    "http.target": "/run",
                    "url.query": raw,
                }
            )
            tracing.hide_query_values(span, {"query_string": raw.encode()})
            assert dict(span.attributes or {}) == {
                "http.url": f"http://h/run?{shown}",
                "http.target": "/run",
                "url.query": shown,
            }
            span.set_attribute("http.url", "http://h/run?n=7")
            tracing.hide_query_values(span, {"query_string": b"n=7"})
            assert (span.attributes or {})["http.url"] == "http://h/run?n=7"
        # Not recorded: it has no attributes to write over.
        tracing.hide_query_values(tracing.trace.INVALID_SPAN, {"query_string": raw.encode()})

    def test_instrumentation_error_is_swallowed(self, monkeypatch):
        def boom(app: Any, **_: Any) -> None:
            raise RuntimeError("instrumentation unavailable")

        monkeypatch.setattr(otel_fastapi.FastAPIInstrumentor, "instrument_app", staticmethod(boom))
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        tracing.instrument_fastapi(FastAPI())  # must not raise

    def test_an_instrumentation_that_does_not_import_is_logged(self, monkeypatch, caplog):
        """It was passed over in silence, and no request was traced."""
        monkeypatch.setitem(sys.modules, "opentelemetry.instrumentation.fastapi", None)
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://apm:4318")
        tracing.instrument_fastapi(FastAPI())
        assert [getattr(line, "event", None) for line in caplog.records] == ["tracing_error"]


def test_flush_sends_the_buffered_spans_and_does_nothing_when_tracing_is_off(monkeypatch) -> None:
    waited: List[int] = []

    class _Provider:
        def force_flush(self, timeout_millis: int) -> bool:
            waited.append(timeout_millis)
            return True

    monkeypatch.setattr(tracing.trace, "get_tracer_provider", _Provider)
    tracing.flush_tracing()
    monkeypatch.setattr(tracing.trace, "get_tracer_provider", object)
    tracing.flush_tracing()

    assert waited == [5000]
