"""Review 32 B: the health-probe claims of docs/features/user-testing-fixes.toml, checked
end to end in unit scope.

- an unreachable ``api_destination``'s health check logs ``scheme://host:port`` only;
- a Kafka destination whose consumer lag is over the threshold puts that reason in the
  ``health_reasons`` scope;
- the reason a real probe gives reaches the job's error, in the worker (stats.error) and
  in ``reflowfy test`` (``--json``'s batch error): it used to be "Destination health check
  failed" alone, the cause in a warning line.
"""

import json
import logging
import sys
from typing import Any, Callable, Dict, Iterator, List, Optional

import httpx
import pytest
from typer.testing import CliRunner

from reflowfy import AbstractPipeline, RuntimeParams
from reflowfy.cli.commands import test as test_cmd
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.core.health import health_reasons, unhealthy_message
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.api import ApiDestination, api_destination
from reflowfy.destinations.kafka import kafka_destination
from reflowfy.sources.mock import MockSource
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats

Handler = Callable[[httpx.Request], httpx.Response]

SINK_URL = "https://sink.test/in"
#: What the probe's answer adds to the job's error (the destination's HEAD got a 503).
PROBE_REASON = "API destination: HEAD https://sink.test answered HTTP 503"


@pytest.fixture
def transport(monkeypatch: pytest.MonkeyPatch) -> Callable[[Handler], List[httpx.Request]]:
    """Every httpx.AsyncClient built from now on answers through ``handler``."""
    real = httpx.AsyncClient

    def install(handler: Handler) -> List[httpx.Request]:
        seen: List[httpx.Request] = []

        def recording(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return handler(request)

        mock = httpx.MockTransport(recording)

        def client(**kwargs: Any) -> httpx.AsyncClient:
            return real(transport=mock, **kwargs)

        monkeypatch.setattr(httpx, "AsyncClient", client)
        return seen

    return install


def _unhealthy(request: httpx.Request) -> httpx.Response:
    return httpx.Response(503)


def _probed_once_more_at_once(destination: ApiDestination) -> ApiDestination:
    """No second's wait before the probe's one retry."""
    destination.health_retry_delay = 0.0
    return destination


# ---------------------------------------------------------------------------
# An unreachable API destination's health check names scheme://host:port only
# ---------------------------------------------------------------------------


async def test_an_unreachable_destinations_health_log_names_scheme_host_and_port_only(
    transport: Callable[[Handler], List[httpx.Request]], caplog: pytest.LogCaptureFixture
) -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    transport(refuse)
    destination = _probed_once_more_at_once(
        api_destination(url="https://user:R32BSECRET@api.example.com:8443/users/{id}?t=R32BTOK")
    )

    with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.api"):
        with health_reasons() as reasons:
            assert await destination.health_check() is False

    lines = [r for r in caplog.records if getattr(r, "event", None) == "health_check_failed"]
    assert lines, caplog.text
    for line in lines:
        assert line.getMessage() == (
            "API destination https://api.example.com:8443 health check failed: "
            "ConnectError: refused"
        )
    assert reasons == ["API destination https://api.example.com:8443: ConnectError: refused"]
    for hidden in ("R32BSECRET", "R32BTOK", "users", "user:"):
        assert hidden not in caplog.text
        assert hidden not in unhealthy_message(reasons)


# ---------------------------------------------------------------------------
# Kafka consumer lag over the threshold is the reason the job gets
# ---------------------------------------------------------------------------


async def test_kafka_lag_over_the_threshold_is_the_reason_the_job_gets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    destination = kafka_destination(
        bootstrap_servers="broker.test:9092",
        topic="out",
        lag_health_check_enabled=True,
        consumer_group_id="downstream",
        lag_threshold=10,
    )

    async def producer() -> object:
        return object()

    async def lag(group: str) -> int:
        assert group == "downstream"
        return 500

    monkeypatch.setattr(destination, "_get_producer", producer)
    monkeypatch.setattr(destination, "_get_consumer_lag", lag)

    with health_reasons() as reasons:
        assert await destination.health_check() is False

    # The lag check only logged a warning; the job said "Destination health check failed".
    assert reasons == ["Kafka destination: lag 500 of group 'downstream' exceeds 10"]
    assert unhealthy_message(reasons) == (
        "Destination health check failed: "
        "Kafka destination: lag 500 of group 'downstream' exceeds 10"
    )


# ---------------------------------------------------------------------------
# The probe's reason reaches the job's error: the worker
# ---------------------------------------------------------------------------


class _ProbedPipeline:
    """What the worker looks a pipeline up for: no steps, a real api_destination."""

    name = "unit_r32b_probed"

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        return _probed_once_more_at_once(api_destination(url=SINK_URL, body={"n": len(records)}))


async def test_the_workers_job_error_names_what_the_probe_saw(
    monkeypatch: pytest.MonkeyPatch, transport: Callable[[Handler], List[httpx.Request]]
) -> None:
    seen = transport(_unhealthy)
    pipeline = _ProbedPipeline()
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipeline if name == pipeline.name else None
    )
    worker = WorkerExecutor(database_url="postgresql://x/y")
    updates: List[JobStats] = []

    async def record(execution_id: str, job_id: str, stats: JobStats) -> None:
        updates.append(stats)

    monkeypatch.setattr(worker, "_update_job_in_db", record)
    payload = {
        "schema_version": 2,
        "execution_id": "e-r32b",
        "job_id": "j-r32b",
        "pipeline_name": pipeline.name,
        "source": {"type": "StaticSource", "config": {"records": [{"id": 1}, {"id": 2}]}},
        "metadata": {"runtime_params": {}},
    }

    assert await worker.execute_job(payload) is False

    (stats,) = updates
    assert stats.error == f"Destination health check failed: {PROBE_REASON}"
    assert [r.method for r in seen] == ["HEAD", "HEAD"]  # probed, retried once, never sent


# ---------------------------------------------------------------------------
# The probe's reason reaches the job's error: reflowfy test
# ---------------------------------------------------------------------------


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> Iterator[None]:
    """An isolated registry, cwd and sys.path; discovery and logging set-up stubbed."""
    saved = dict(pipeline_registry._pipelines)
    saved_failures = dict(pipeline_registry._failures)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setenv("LOG_JSON", "false")
    monkeypatch.setattr(test_cmd, "setup_logging", lambda service_name="cli": None)
    monkeypatch.setattr(
        "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", lambda *a, **k: None
    )
    monkeypatch.setattr(console, "_width", 250)
    monkeypatch.setattr(console, "quiet", False)
    try:
        yield
    finally:
        pipeline_registry._pipelines.clear()
        pipeline_registry._pipelines.update(saved)
        pipeline_registry._failures.clear()
        pipeline_registry._failures.update(saved_failures)


def test_reflowfy_tests_job_error_names_what_the_probe_saw(
    cli_env: None, transport: Callable[[Handler], List[httpx.Request]]
) -> None:
    seen = transport(_unhealthy)

    class R32bProbedCli(AbstractPipeline[RuntimeParams]):
        name = "unit_r32b_probed_cli"

        def define_source(self, runtime_params: RuntimeParams) -> Any:
            return MockSource(data=[{"id": 1}, {"id": 2}])

        def define_transformations(self, records: List[Any], runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: List[Any], runtime_params: Any) -> Any:
            return _probed_once_more_at_once(api_destination(url=SINK_URL, body={"n": 2}))

    assert pipeline_registry.get(R32bProbedCli.name) is not None
    result = CliRunner().invoke(app, ["test", R32bProbedCli.name, "--no-input", "--json"])

    assert result.exit_code == 1, result.output
    payload: Dict[str, Any] = json.loads(result.stdout)
    error: Optional[Dict[str, Any]] = payload["batches"][0]["error"]
    assert error is not None
    assert error["message"] == f"Destination health check failed: {PROBE_REASON}"
    assert [r.method for r in seen] == ["HEAD", "HEAD"]  # nothing was POSTed
