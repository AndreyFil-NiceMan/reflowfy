"""Unit tests for the observability layer: logging, elastic handler, context, tracing."""

import json
import logging
import sys

import pytest
import time


from reflowfy.observability import metrics as m
from reflowfy.observability.context import log_context
from reflowfy.observability.elastic_handler import ElasticLogHandler
from reflowfy.observability.logging import ECSJSONFormatter, TextFormatter, setup_logging


def _record(msg="hi"):
    return logging.LogRecord("reflowfy", logging.INFO, __file__, 1, msg, (), None)


# --- ECS formatter + setup_logging ---


def test_ecs_formatter_emits_expected_fields():
    rec = _record("hello")
    rec.execution_id = "exec-1"
    rec.pipeline_name = "p1"
    out = json.loads(ECSJSONFormatter(service_name="worker", environment="production").format(rec))
    assert out["message"] == "hello"
    assert out["log.level"] == "info"
    assert out["service.name"] == "worker"
    assert out["service.environment"] == "production"
    assert out["execution_id"] == "exec-1"
    assert out["pipeline_name"] == "p1"
    assert "@timestamp" in out


def test_an_exception_quoting_a_url_is_logged_without_its_password():
    # The worker's "Job failed" line shipped a database URL's password with exc_info.
    try:
        raise RuntimeError("refused postgresql://u:SEKRET1@db/x")
    except RuntimeError:
        rec = logging.LogRecord(
            "reflowfy", logging.ERROR, __file__, 1, "failed", (), sys.exc_info()
        )
    out = json.loads(ECSJSONFormatter().format(rec))
    assert out["error.message"] == "refused postgresql://u:***@db/x"
    assert "SEKRET1" not in out["error.stack_trace"] and "u:***@db" in out["error.stack_trace"]
    text = TextFormatter().format(rec)
    assert "SEKRET1" not in text and "u:***@db" in text


@pytest.mark.parametrize("formatter", [ECSJSONFormatter, TextFormatter])
@pytest.mark.parametrize(
    "message, args, kept",
    [
        ("refused: %s", (ValueError("bad postgresql://u:SEKRET1@db/x"),), "u:***@db/x"),
        ("refused: bad postgresql://u:SEKRET1@db/x", (), "u:***@db/x"),
        ("failed: %s", (RuntimeError("no table\n[parameters: ('SEKRET1',)]"),), "no table"),
        ("%(n)s jobs", ({"n": 3},), "3 jobs"),
        ("%(e)s", ({"e": RuntimeError("no table\n[parameters: ('SEKRET1',)]")},), "no table"),
    ],
)
def test_the_message_itself_quotes_no_password(formatter, message, args, kept):
    # `logger.warning("...: %s", exc)` was written as it is; only exc_info was masked.
    rec = logging.LogRecord("reflowfy", logging.WARNING, __file__, 1, message, args, None)
    line = formatter().format(rec)
    assert "SEKRET1" not in line and kept in line


def test_the_fields_of_a_line_quote_no_password():
    # `skip_reason` beside a masked message still held it.
    rec = _record("Job dropped")
    rec.skip_reason = "db down: postgresql://u:SEKRET1@db/x"
    rec.tried = [{"url": "https://h/x?api_key=SEKRET1"}]
    rec.cause = RuntimeError("no table\n[parameters: ('SEKRET1',)]")
    line = ECSJSONFormatter().format(rec)
    out = json.loads(line)
    assert "SEKRET1" not in line and out["cause"] == "no table"
    assert out["skip_reason"] == "db down: postgresql://u:***@db/x"


def test_the_fields_a_text_line_shows_quote_no_password():
    rec = _record("Job dropped")
    rec.tried = "postgresql://u:SEKRET1@db/x"
    rec.cause = RuntimeError("no table\n[parameters: ('SEKRET1',)]")
    rec._text_fields = ("tried", "cause")
    assert TextFormatter().format(rec).endswith("tried=postgresql://u:***@db/x cause=no table]")


def test_ecs_formatter_keeps_a_scalar_named_like_an_ecs_object_as_a_label():
    """extra={"service": "api"} beside service.name made Elasticsearch reject the
    document ("object mapping for [service] tried to parse field [service] as object"),
    so the line never arrived."""
    rec = _record("auth on")
    rec.service = "api"
    rec.host = "h1"
    out = json.loads(ECSJSONFormatter(service_name="api").format(rec))
    assert "service" not in out and "host" not in out
    assert out["labels.service"] == "api"
    assert out["labels.host"] == "h1"
    assert out["service.name"] == "api"


def test_setup_logging_is_idempotent(monkeypatch):
    monkeypatch.setenv("LOG_DESTINATION", "stdout")
    a = setup_logging(service_name="worker")
    n = len(a.handlers)
    b = setup_logging(service_name="worker")
    assert len(b.handlers) == n  # no duplicate handlers


def test_log_destination_stdout_has_no_elastic(monkeypatch):
    monkeypatch.setenv("LOG_DESTINATION", "stdout")
    logger = setup_logging(service_name="api")
    assert not any(isinstance(h, ElasticLogHandler) for h in logger.handlers)


def test_elastic_without_url_falls_back_to_stdout(monkeypatch):
    """LOG_DESTINATION=elastic but no URL must NOT black-hole logs."""
    monkeypatch.setenv("LOG_DESTINATION", "elastic")
    monkeypatch.delenv("ELASTIC_LOG_URL", raising=False)
    logger = setup_logging(service_name="api")
    assert not any(isinstance(h, ElasticLogHandler) for h in logger.handlers)
    assert any(isinstance(h, logging.StreamHandler) for h in logger.handlers)


def test_unknown_destination_falls_back_to_stdout(monkeypatch):
    """A typo'd LOG_DESTINATION must still attach a handler, not drop all logs."""
    monkeypatch.setenv("LOG_DESTINATION", "elstic")  # typo
    logger = setup_logging(service_name="api")
    assert any(isinstance(h, logging.StreamHandler) for h in logger.handlers)


def test_unknown_level_warns_and_logs_at_info(monkeypatch, capsys):
    """LOG_LEVEL=VERBOSE ran at INFO without a word."""
    monkeypatch.setenv("LOG_DESTINATION", "stdout")
    monkeypatch.setenv("LOG_JSON", "false")
    monkeypatch.setenv("LOG_LEVEL", "VERBOSE")
    assert setup_logging(service_name="api").level == logging.INFO
    assert "Unrecognized LOG_LEVEL='VERBOSE'" in capsys.readouterr().out
    for value, level in ((" debug ", logging.DEBUG), ("", logging.INFO)):
        monkeypatch.setenv("LOG_LEVEL", value)
        assert setup_logging(service_name="api").level == level
        assert "Unrecognized" not in capsys.readouterr().out


def test_a_blank_environment_is_local(monkeypatch, capsys):
    """The scaffolded .env leaves ENVIRONMENT blank."""
    monkeypatch.setenv("LOG_DESTINATION", "stdout")
    monkeypatch.setenv("LOG_JSON", "true")
    monkeypatch.setenv("ENVIRONMENT", "")
    setup_logging(service_name="api").warning("hi")
    assert json.loads(capsys.readouterr().out)["service.environment"] == "local"


# --- ElasticLogHandler ---


def test_bulk_flush_ships_batched_docs(monkeypatch):
    shipped = []

    def fake_bulk(client, actions, **kw):
        acts = list(actions)
        shipped.extend(acts)
        return (len(acts), [])

    monkeypatch.setattr("reflowfy.observability.elastic_handler.helpers.bulk", fake_bulk)
    h = ElasticLogHandler(
        service_name="worker",
        client=object(),
        flush_docs=3,
        flush_seconds=0.2,
        queue_max=100,
    )
    h.setFormatter(ECSJSONFormatter("worker"))
    for i in range(3):
        h.emit(_record(f"m{i}"))
    time.sleep(0.6)
    h.close()
    assert len(shipped) == 3


def test_close_ships_lines_still_queued(monkeypatch):
    """A short-lived process (`reflowfy test`) closes the handler before the
    shipper thread has picked its lines up; none may be lost."""
    shipped = []

    def fake_bulk(client, actions, **kw):
        acts = list(actions)
        shipped.append(len(acts))
        return (len(acts), [])

    monkeypatch.setattr("reflowfy.observability.elastic_handler.helpers.bulk", fake_bulk)
    h = ElasticLogHandler(
        service_name="cli",
        client=object(),
        flush_docs=2,
        flush_seconds=10,
        queue_max=100,
    )
    h.setFormatter(ECSJSONFormatter("cli"))
    for i in range(5):
        h.emit(_record(f"m{i}"))
    h.close()
    assert sum(shipped) == 5
    assert max(shipped) <= 2  # still in flush_docs-sized bulks


def test_close_is_registered_to_run_at_exit(monkeypatch):
    registered = []
    monkeypatch.setattr("reflowfy.observability.elastic_handler.atexit.register", registered.append)
    h = ElasticLogHandler(service_name="cli", client=object())
    try:
        assert registered == [h.close]
    finally:
        h.close()


_SHIP_AND_EXIT = """
import os
from reflowfy.observability.logging import get_logger, setup_logging
setup_logging("cli")
for i in range(int(os.environ["N_LINES"])):
    get_logger("pipelines.p").info("line %d", i, extra={"event": "probe"})
"""


def test_a_process_that_exits_at_once_ships_every_line(tmp_path):
    """The real exit path, in a real process: urllib3's exit hooks must not get to
    the client's pool before the handler ships its tail (`reflowfy test` sent
    Elasticsearch only what had been flushed before its last second)."""
    import os
    import subprocess
    import sys
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    received = []

    class FakeElastic(BaseHTTPRequestHandler):
        def _reply(self, body):
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("X-Elastic-Product", "Elasticsearch")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_PUT(self):  # the client sends _bulk as PUT
            lines = self.rfile.read(int(self.headers["Content-Length"])).splitlines()
            docs = [json.loads(line) for line in lines[1::2]]
            received.extend(docs)
            self._reply({"errors": False, "items": [{"index": {"status": 201}} for _ in docs]})

        do_POST = do_PUT

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), FakeElastic)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = {
        **os.environ,
        "LOG_DESTINATION": "elastic",
        "ELASTIC_LOG_URL": f"http://127.0.0.1:{server.server_port}",
        "N_LINES": "50",
        "NO_PROXY": "127.0.0.1",
    }
    try:
        proc = subprocess.run(
            [sys.executable, "-c", _SHIP_AND_EXIT],
            env=env,
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        server.shutdown()
    assert proc.returncode == 0, proc.stderr
    assert [d["message"] for d in received] == [f"line {i}" for i in range(50)]


def test_doc_level_rejections_are_counted(monkeypatch):
    """ES accepting the request but rejecting docs must NOT be silently lost."""

    def fake_bulk(client, actions, **kw):
        acts = list(actions)
        # simulate ES rejecting every doc (e.g. data-stream template conflict)
        return (0, [{"index": {"status": 400, "error": "boom"}} for _ in acts])

    monkeypatch.setattr("reflowfy.observability.elastic_handler.helpers.bulk", fake_bulk)
    before = m.logs_dropped_total._value.get()
    h = ElasticLogHandler(
        service_name="worker",
        client=object(),
        flush_docs=2,
        flush_seconds=0.2,
        queue_max=100,
    )
    h.setFormatter(ECSJSONFormatter("worker"))
    for i in range(2):
        h.emit(_record(f"m{i}"))
    time.sleep(0.6)
    h.close()
    assert m.logs_dropped_total._value.get() - before >= 2


def test_build_client_selects_auth(monkeypatch):
    """username/password -> basic_auth; nothing set -> no auth."""
    calls = {}

    def fake_es(url, **kw):
        calls.clear()
        calls.update(kw)
        return object()

    monkeypatch.setattr("reflowfy.observability.elastic_handler.Elasticsearch", fake_es)
    monkeypatch.setenv("ELASTIC_LOG_URL", "http://es:9200")

    # username + password -> basic_auth
    monkeypatch.setenv("ELASTIC_LOG_USERNAME", "elastic")
    monkeypatch.setenv("ELASTIC_LOG_PASSWORD", "secret")
    h = ElasticLogHandler(service_name="t")
    assert calls.get("basic_auth") == ("elastic", "secret")
    h.close()

    # no credentials -> no auth kwargs
    monkeypatch.delenv("ELASTIC_LOG_USERNAME", raising=False)
    monkeypatch.delenv("ELASTIC_LOG_PASSWORD", raising=False)
    h = ElasticLogHandler(service_name="t")
    assert "basic_auth" not in calls
    h.close()


def test_tls_verification_off_by_default(monkeypatch):
    """TLS verification is disabled unless ELASTIC_LOG_VERIFY_CERTS=true."""
    calls = {}

    def fake_es(url, **kw):
        calls.clear()
        calls.update(kw)
        return object()

    monkeypatch.setattr("reflowfy.observability.elastic_handler.Elasticsearch", fake_es)
    monkeypatch.setenv("ELASTIC_LOG_URL", "https://es:9200")

    # default: verification off
    monkeypatch.delenv("ELASTIC_LOG_VERIFY_CERTS", raising=False)
    ElasticLogHandler(service_name="t").close()
    assert calls.get("verify_certs") is False

    # opt back in
    monkeypatch.setenv("ELASTIC_LOG_VERIFY_CERTS", "true")
    ElasticLogHandler(service_name="t").close()
    assert "verify_certs" not in calls


def test_http_url_omits_tls_kwargs(monkeypatch):
    """TLS options on an http:// URL would crash the ES client, so skip them."""
    calls = {}

    def fake_es(url, **kw):
        calls.clear()
        calls.update(kw)
        return object()

    monkeypatch.setattr("reflowfy.observability.elastic_handler.Elasticsearch", fake_es)
    monkeypatch.setenv("ELASTIC_LOG_URL", "http://es:9200")
    monkeypatch.delenv("ELASTIC_LOG_VERIFY_CERTS", raising=False)

    ElasticLogHandler(service_name="t").close()
    assert "verify_certs" not in calls
    assert "ssl_show_warn" not in calls


def test_queue_full_drops_oldest_and_counts(monkeypatch):
    monkeypatch.setattr(
        "reflowfy.observability.elastic_handler.helpers.bulk",
        lambda *a, **k: (0, []),
    )
    before = m.logs_dropped_total._value.get()
    h = ElasticLogHandler(
        service_name="worker",
        client=object(),
        flush_docs=10_000,
        flush_seconds=10,
        queue_max=2,
    )
    h._paused = True  # don't drain, force the queue to fill
    h.setFormatter(ECSJSONFormatter("worker"))
    for i in range(5):
        h.emit(_record(f"m{i}"))
    dropped = m.logs_dropped_total._value.get() - before
    h.close()
    assert dropped >= 3


# --- context binding ---


def test_log_context_injects_and_clears():
    records = []

    class Cap(logging.Handler):
        def emit(self, r):
            records.append(r)

    log = logging.getLogger("reflowfy.ctxtest")
    log.addHandler(Cap())
    log.setLevel(logging.INFO)
    with log_context(execution_id="e9", job_id="j9"):
        log.info("inside")
    log.info("outside")
    assert getattr(records[0], "execution_id") == "e9"
    assert getattr(records[0], "job_id") == "j9"
    assert getattr(records[1], "execution_id", None) is None


def test_extra_may_repeat_a_bound_context_field():
    """``extra=`` naming a field log_context already bound used to raise
    "Attempt to overwrite 'pipeline_name' in LogRecord" and fail the run that logged."""
    records = []

    class Cap(logging.Handler):
        def emit(self, r):
            records.append(r)

    log = logging.getLogger("reflowfy.ctxtest.extra")
    log.addHandler(Cap())
    log.setLevel(logging.INFO)
    with log_context(pipeline_name="bound", execution_id="e1"):
        log.warning("explicit wins", extra={"pipeline_name": "explicit", "event": "x"})
        log.info("context only")
    assert getattr(records[0], "pipeline_name") == "explicit"
    assert getattr(records[0], "execution_id") == "e1"
    assert getattr(records[1], "pipeline_name") == "bound"
    # The context fields are real attributes of the record, as before.
    assert records[1].__dict__["execution_id"] == "e1"
    with pytest.raises(KeyError):
        # A LogRecord's own attributes are still protected.
        with log_context(execution_id="e2"):
            log.info("x", extra={"message": "no"})


# --- trace propagation ---


def test_traceparent_roundtrips_through_metadata():
    from opentelemetry.sdk.trace import TracerProvider

    from reflowfy.observability.tracing import inject_trace_context, linked_span

    # A tracer of its own: a global provider cannot be removed, and traces later tests.
    tracer = TracerProvider().get_tracer("t")
    meta: dict = {}
    with tracer.start_as_current_span("dispatch") as span:
        inject_trace_context(meta)
    linked = linked_span(meta)
    assert linked is not None and linked.span_id == span.get_span_context().span_id
    # A job message with no trace, or a malformed one, links to nothing.
    assert linked_span(None) is None and linked_span({"traceparent": "junk"}) is None


def test_build_job_payload_carries_traceparent(monkeypatch):
    from opentelemetry.sdk.trace import TracerProvider

    from reflowfy.reflow_manager import pipeline_runner as pr

    # A tracer of its own: a global provider cannot be removed, and traces later tests.
    tracer = TracerProvider().get_tracer("t")
    monkeypatch.setattr(pr.SourceFactory, "serialize", lambda s, **_: {"type": "x", "config": {}})
    with tracer.start_as_current_span("run"):
        payload = pr.build_job_payload("e", "j", "p", object(), {"foo": 1})
    assert "traceparent" in payload["metadata"]
    assert payload["metadata"]["foo"] == 1


# --- metrics wiring ---


def test_metrics_endpoint_exposes_counter():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from prometheus_client import make_asgi_app

    app = FastAPI()
    app.mount("/metrics", make_asgi_app())
    m.jobs_processed_total.labels(pipeline="p1", status="completed").inc()
    body = TestClient(app).get("/metrics").text
    assert "reflowfy_jobs_processed_total" in body


def test_record_job_metrics_increments():
    from reflowfy.worker.executor import WorkerExecutor
    from reflowfy.worker.job_stats import JobStats

    before = m.jobs_processed_total.labels(pipeline="p1", status="completed")._value.get()
    stats = JobStats()
    stats.success, stats.records_output = True, 3
    WorkerExecutor.record_job_metrics("p1", stats)
    after = m.jobs_processed_total.labels(pipeline="p1", status="completed")._value.get()
    assert after == before + 1
    assert m.records_processed_total.labels(pipeline="p1")._value.get() >= 3


def test_record_job_metrics_skips_records_on_failure():
    """A failed job must not inflate records_processed_total."""
    from reflowfy.worker.executor import WorkerExecutor
    from reflowfy.worker.job_stats import JobStats

    before = m.records_processed_total.labels(pipeline="pf")._value.get()
    stats = JobStats()
    stats.error_type, stats.records_output = "ValueError", 7
    WorkerExecutor.record_job_metrics("pf", stats)
    after = m.records_processed_total.labels(pipeline="pf")._value.get()
    assert after == before  # no records counted for a failed job


# --- hermetic fields, event names, context binding ---


def _fmt(rec, **kw):
    return json.loads(ECSJSONFormatter(**kw).format(rec))


def test_formatter_emits_every_extra_field_not_just_an_allowlist():
    rec = _record()
    rec.schedule_name = "nightly"  # was silently dropped before
    rec.jobs_total = 7
    out = _fmt(rec)
    assert out["schedule_name"] == "nightly"
    assert out["jobs_total"] == 7


def test_formatter_maps_event_and_uses_record_time():
    rec = _record()
    rec.event = "job_completed"
    rec.created = 0
    out = _fmt(rec)
    assert out["event.action"] == "job_completed"
    assert out["@timestamp"].startswith("1970-01-01")
    for key in ("service.version", "host.name", "process.pid", "log.origin.function"):
        assert key in out


def test_formatter_survives_unserializable_extra():
    rec = _record()
    rec.blob = object()
    assert "blob" in _fmt(rec)


def test_formatter_adds_error_fields():
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        rec = logging.LogRecord("r", logging.ERROR, __file__, 1, "x", (), sys.exc_info())
    out = _fmt(rec)
    assert out["error.type"] == "ValueError"
    assert out["error.message"] == "boom"
    assert "error.stack_trace" in out


def test_text_formatter_shows_context():
    from reflowfy.observability.logging import TextFormatter

    rec = _record("hello")
    rec.execution_id = "e1"
    rec.event = "x"
    assert TextFormatter().format(rec).endswith("[execution_id=e1 event=x]")
    assert "[" not in TextFormatter().format(_record("plain"))


def test_text_format_leaves_out_what_is_the_same_for_the_whole_run():
    from reflowfy.observability.logging import TextFormatter

    text = TextFormatter()
    text.leave_out = {"execution_id": None, "pipeline_name": "orders"}
    rec = _record("hello")
    rec.execution_id, rec.pipeline_name, rec.event = "e1", "orders", "x"
    assert text.format(rec).endswith("hello [event=x]")
    rec.pipeline_name = "started_by_orders"
    assert text.format(rec).endswith("[pipeline_name=started_by_orders event=x]")


def test_bind_log_context_sync_async_and_kwargs():
    import asyncio

    from reflowfy.observability.context import _ctx, bind_log_context

    def get_log_context() -> dict:
        return dict(_ctx.get())

    @bind_log_context("execution_id", "pipeline_name", "missing")
    def sync(execution_id, pipeline_name=None):
        return get_log_context()

    @bind_log_context("execution_id")
    async def asy(execution_id):
        return get_log_context()

    assert sync("e1", pipeline_name="p") == {"execution_id": "e1", "pipeline_name": "p"}
    assert asyncio.run(asy(execution_id="e2")) == {"execution_id": "e2"}
    assert get_log_context() == {}


def test_entry_point_modules_log_under_the_reflowfy_logger():
    """`python -m reflowfy.x.app` makes __name__ "__main__"; a logger named after it
    is outside the 'reflowfy' logger, so its lines never got the JSON formatter or
    reached Elasticsearch."""
    import ast
    from pathlib import Path

    root = Path(__file__).parents[2] / "reflowfy"
    for rel in ("reflow_manager/app.py", "api/app.py", "worker/main.py"):
        for node in ast.parse((root / rel).read_text()).body:
            if (
                isinstance(node, ast.Assign)
                and getattr(node.targets[0], "id", None) == "logger"
                and isinstance(node.value, ast.Call)
            ):
                arg = node.value.args[0]
                assert isinstance(arg, ast.Constant) and arg.value.startswith("reflowfy."), rel
                break
        else:
            raise AssertionError(f"no module-level logger in {rel}")


# --- pod identity ---

_K8S_VARS = ("KUBERNETES_SERVICE_HOST", "POD_NAME", "POD_NAMESPACE", "NODE_NAME", "HOSTNAME")


def _clean_k8s(monkeypatch):
    for var in _K8S_VARS:
        monkeypatch.delenv(var, raising=False)


def test_pod_fields_come_from_the_downward_api(monkeypatch):
    _clean_k8s(monkeypatch)
    monkeypatch.setenv("POD_NAME", "worker-7d9f-abcde")
    monkeypatch.setenv("POD_NAMESPACE", "reflowfy-prod")
    monkeypatch.setenv("NODE_NAME", "node-3")
    out = _fmt(_record())
    assert out["kubernetes.pod.name"] == "worker-7d9f-abcde"
    assert out["kubernetes.namespace"] == "reflowfy-prod"
    assert out["kubernetes.node.name"] == "node-3"


def test_pod_name_falls_back_to_hostname_inside_kubernetes(monkeypatch):
    _clean_k8s(monkeypatch)
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    monkeypatch.setenv("HOSTNAME", "manager-5c8d-xyz12")
    out = _fmt(_record())
    assert out["kubernetes.pod.name"] == "manager-5c8d-xyz12"
    assert "kubernetes.namespace" not in out


def test_no_pod_fields_outside_kubernetes(monkeypatch):
    """A docker-compose container id must not pose as a pod name."""
    _clean_k8s(monkeypatch)
    monkeypatch.setenv("HOSTNAME", "3f2a9c1d4e5b")
    out = _fmt(_record())
    assert not [k for k in out if k.startswith("kubernetes.")]
    assert out["host.name"] == "3f2a9c1d4e5b"


def test_chart_passes_the_pod_identity_to_every_service():
    """One shared helper feeds the api, the manager and the workers."""
    from pathlib import Path

    templates = Path(__file__).parents[2] / "reflowfy/helm/reflowfy/templates"
    helper = (templates / "_helpers.tpl").read_text()
    start = helper.index('define "reflowfy.observability.env"')
    end = helper.find('{{- define "', start + 1)
    block = helper[start : end if end != -1 else len(helper)]
    for var, path in (
        ("POD_NAME", "metadata.name"),
        ("POD_NAMESPACE", "metadata.namespace"),
        ("NODE_NAME", "spec.nodeName"),
    ):
        assert f"name: {var}" in block and f"fieldPath: {path}" in block
    for service in ("api.yaml", "reflow-manager.yaml", "worker.yaml"):
        assert 'include "reflowfy.observability.env"' in (templates / service).read_text()


def test_close_under_the_logging_lock_does_not_wait_on_a_shipper_mid_flush(monkeypatch):
    """uvicorn.run calls logging.config.dictConfig, which closes our handler while
    holding logging's module lock. A shipper mid-bulk needs that lock (urllib3 logs at
    debug), so joining it there waited out the whole join timeout: the API took ~6.4 s
    to serve after every start. Reproduced here as dictConfig does it (close() under the
    lock), without dictConfig itself, which would shut down every handler of the process."""
    import threading

    flushing = threading.Event()
    shipped = []
    probe = logging.getLogger("reflowfy-test.urllib3-like")

    def fake_bulk(client, actions, **kw):
        acts = list(actions)
        flushing.set()
        time.sleep(0.2)  # let the test take the module lock first
        probe.manager._clear_cache()  # force isEnabledFor to take the lock
        probe.isEnabledFor(logging.DEBUG)
        shipped.extend(acts)
        return (len(acts), [])

    monkeypatch.setattr("reflowfy.observability.elastic_handler.helpers.bulk", fake_bulk)
    h = ElasticLogHandler(
        service_name="api",
        client=object(),
        flush_docs=1,
        flush_seconds=0.05,
        queue_max=100,
    )
    h.setFormatter(ECSJSONFormatter("api"))
    try:
        h.emit(_record("starting"))
        assert flushing.wait(2)
        h.emit(_record("tail"))  # still queued when the handler is closed
        started = time.monotonic()
        with logging._lock:
            h.close()
        assert time.monotonic() - started < 2
        h._thread.join(timeout=5)  # the shipper finishes once the lock is free...
        assert not h._thread.is_alive()
        assert len(shipped) == 2  # ...and ships the tail
    finally:
        h._stop.set()


def test_the_lock_probe_sees_only_this_threads_hold():
    """The fix rests on logging._lock being an RLock with _is_owned (CPython). If a Python
    upgrade changes that, the probe would quietly say False and the 5 s wait come back:
    fail here instead."""
    import threading

    from reflowfy.observability.elastic_handler import _holds_logging_lock

    assert not _holds_logging_lock()
    with logging._lock:
        assert _holds_logging_lock()
        seen = []
        other = threading.Thread(target=lambda: seen.append(_holds_logging_lock()))
        other.start()
        other.join()
        assert seen == [False]
