"""E2E: the round-9 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round9_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. the public API forwards ``GET /executions/{id}/errors`` and ``POST
   /executions/{id}/retry-failed[?error_contains=]`` to the manager (the manager's 404 is
   passed on); a per-record ``api_destination`` refuses a dict or a nested list as a
   filled query value (``ValueError``, the job fails, not retried) and
   ``api_destination(method="GET", body=...)`` is refused when built (4bef31f);
2. a literal header of an ``id_based_api_source`` (whose ``headers`` are a declared secret
   field) is hidden in ``/executions/{id}/jobs`` while ``Accept``/``User-Agent`` are
   shown, and planning logs ``literal_secret_serialized`` for it (a421aa3);
3. a ``ConnectionError`` / ``SourceError`` raised from ``define_destination`` is the job's
   ``error_type``, its ``error_history`` types and the ``error_type`` label of
   ``reflowfy_jobs_failed_total``, not ``PipelineError`` (1fafa9a);
4. a ``@transformation`` and a ``BaseTransformation`` subclass declared inside
   ``define_transformations`` run as two steps (the hook runs again before the second),
   not "already registered" (8c4c8d9);
5. ``retry_config=3`` (``TypeError``) and ``compression_type="brotli"`` (``ValueError``)
   fail the job when ``define_destination`` builds the destination, not retried
   (6fae0fe);
6. an optional ``fan_out`` destination whose health check fails is not sent to: the job
   completes, ``destinations_failed_optional`` is 1 and ``destination_optional_failed``
   says "its health check failed" (d3e4855);
7. this round's pipelines load with no problem reported.

2 and 6 read the services' logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round5_fixes.py`` does. The ``reflowfy.testing``
and CLI fixes of this round are in ``tests/e2e/cli/test_round9_cli.py``.

Not here: the API's 409 for ``retry-failed`` on a paused execution (passed on like the
404, same code path; pausing a one-job local run before it ends is a race) — unit-tested
in ``tests/unit/test_api_execution_routes.py``.
"""

import os
import re
import time
import uuid
from typing import Any, Dict, Iterator, List, Optional

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
WORKER_METRICS_URL = os.getenv("E2E_WORKER_METRICS_URL", "http://localhost:9102/metrics")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
R9_PIPELINES = (
    "e2e_r9_query",
    "e2e_r9_fail_once",
    "e2e_r9_secret_headers",
    "e2e_r9_hook_error",
    "e2e_r9_local_steps",
    "e2e_r9_bad_build",
    "e2e_r9_optional_unhealthy",
)
LITERAL_HEADER = "r9-literal-header-value"
REDACTED = "***"


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        assert http.get("/health").status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params}
    resp = manager.post("/run", json=body)
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _one_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline; its execution id, stats and job row, the job in ``state``."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == state, stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == state, job
    return execution_id, stats, job


def _log_line(event: str, timeout: float = 40, **match: str) -> Dict[str, Any]:
    """The first log line with ``event.action == event`` and the given fields, as shipped
    to the stack's Elasticsearch (the handler ships in batches, so it is polled)."""
    filters: List[Dict[str, Any]] = [{"match_phrase": {"event.action": event}}]
    filters += [{"match_phrase": {key: value}} for key, value in match.items()]
    deadline = time.time() + timeout
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": {"bool": {"filter": filters}}, "size": 1}
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log matching {match} at {ELASTICSEARCH_URL}"
    return dict(hits[0]["_source"])


def _failed_metric(pipeline: str, error_type: str) -> Optional[float]:
    """``reflowfy_jobs_failed_total`` for ``pipeline`` and ``error_type``, summed over the
    manager and, when one is up, the worker (the job fails in whichever ran it); None when
    neither has the series."""
    texts = [httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=10).text]
    try:
        texts.append(httpx.get(WORKER_METRICS_URL, timeout=5.0).text)
    except httpx.HTTPError:
        pass  # local mode: no worker
    series = re.compile(
        r"^reflowfy_jobs_failed_total\{(?=[^}]*pipeline=\"" + re.escape(pipeline) + r"\")"
        r"(?=[^}]*error_type=\"" + re.escape(error_type) + r"\")[^}]*\}\s+([0-9.e+]+)$",
        re.MULTILINE,
    )
    found = [float(m.group(1)) for text in texts for m in series.finditer(text)]
    return sum(found) if found else None


# ---------------------------------------------------------------------------
# 1. the API forwards /errors and /retry-failed; api_destination query values and GET body
# ---------------------------------------------------------------------------


class TestApiForwardsErrorsAndRetry:
    def test_errors_are_served_by_the_api_as_by_the_manager(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("errors")
        execution_id, _, job = _one_job(manager, "e2e_r9_fail_once", {"run": run}, "failed")

        response = api.get(f"/executions/{execution_id}/errors")

        # The API answered 404: only the manager served the route a failed run points at.
        assert response.status_code == 200, response.text
        errors = response.json()
        assert [e["job_id"] for e in errors] == [job["job_id"]], errors
        assert "503" in (errors[0]["error_message"] or ""), errors
        direct = manager.get(f"/executions/{execution_id}/errors").json()
        assert errors == direct

    def test_the_managers_404_is_passed_on(self, api: httpx.Client) -> None:
        missing = str(uuid.uuid4())

        errors = api.get(f"/executions/{missing}/errors")
        retry = api.post(f"/executions/{missing}/retry-failed")

        # The manager's own answer, naming the execution: a route the API did not have
        # answered FastAPI's bare {"detail": "Not Found"}.
        for answer in (errors, retry):
            assert answer.status_code == 404, answer.text
            assert answer.json()["detail"] == f"Execution '{missing}' not found", answer.text

    def test_retry_failed_through_the_api_requeues_and_completes_the_run(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("retry")
        execution_id, _, _ = _one_job(manager, "e2e_r9_fail_once", {"run": run}, "failed")

        # error_contains that matches no job requeues nothing and leaves the run failed.
        unmatched = api.post(
            f"/executions/{execution_id}/retry-failed",
            params={"error_contains": "no job failed with this text"},
        )
        assert unmatched.status_code == 200, unmatched.text
        assert unmatched.json() == {"execution_id": execution_id, "requeued": 0}
        assert _stats(manager, execution_id)["state"] == "failed"

        # Forced: a history not synced yet is a 409, and no part of this test.
        retried = api.post(
            f"/executions/{execution_id}/retry-failed",
            params={"force": "true", "error_contains": "503"},
        )

        assert retried.status_code == 200, retried.text
        assert retried.json() == {"execution_id": execution_id, "requeued": 1}
        stats = _wait(manager, execution_id)
        assert stats["state"] == "completed", stats
        # The mock answered 503 to the first request only: the retry delivered it.
        assert [r["status"] for r in _gaps(run, "retry")] == [503, 200]
        assert api.get(f"/executions/{execution_id}/errors").json() == []


class TestApiDestinationQueryValues:
    @pytest.mark.parametrize(
        "scenario,kind",
        [("dict", "dict"), ("nested", "list")],
    )
    def test_a_container_query_value_fails_the_job_unretried(
        self, manager: httpx.Client, scenario: str, kind: str
    ) -> None:
        run = _run_key(f"q{scenario}")

        _, _, job = _one_job(manager, "e2e_r9_query", {"run": run, "scenario": scenario}, "failed")

        # It was sent as v={'major': 1} (the Python repr) and the job completed.
        message = job["error_message"] or ""
        assert f"api_destination: params['v'] on record 1 of 1 is a {kind}" in message, job
        assert "a query parameter is a scalar or a list of scalars" in message, job
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["error_type"] == "ValueError", stats
        assert stats["retry_count"] == 0, stats  # job_retry never retries a ValueError
        assert "step_retries" not in stats, stats  # nor the destination's retry_config
        assert _gaps(run, "query") == []

    def test_a_scalar_query_value_sends(self, manager: httpx.Client) -> None:
        run = _run_key("qok")

        _one_job(manager, "e2e_r9_query", {"run": run}, "completed")

        assert [r["body"]["version"] for r in _gaps(run, "query")] == ["v1"]

    def test_a_get_with_a_body_fails_when_built(self, manager: httpx.Client) -> None:
        run = _run_key("getbody")

        _, _, job = _one_job(
            manager, "e2e_r9_query", {"run": run, "scenario": "get_body"}, "failed"
        )

        # The body was sent with a GET, which many servers drop.
        message = job["error_message"] or ""
        assert "define_destination of pipeline 'e2e_r9_query' raised ValueError" in message, job
        assert "api_destination: method=GET sends no body" in message, job
        assert job["stats"]["retry_count"] == 0, job["stats"]
        assert _gaps(run, "query") == []


# ---------------------------------------------------------------------------
# 2. a declared secret mapping hides every header value but the public ones
# ---------------------------------------------------------------------------


class TestSecretHeaders:
    def test_a_literal_header_is_hidden_in_the_job_rows_and_logged(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("headers")

        _, _, job = _one_job(manager, "e2e_r9_secret_headers", {"run": run}, "completed")

        # X-R9-Key (not credential-named) was shown in every route returning the job.
        headers = job["job_payload"]["source"]["config"]["headers"]
        assert headers == {
            "X-R9-Key": REDACTED,
            "Accept": "application/json",
            "User-Agent": "reflowfy-e2e-r9",
        }, headers
        response = manager.get(f"/executions/{job['execution_id']}/jobs")
        assert LITERAL_HEADER not in response.text
        # The source still sent it: the records arrived (the mock answers {"data": user}).
        assert sorted(r["body"]["data"]["id"] for r in _gaps(run, "src")) == [1, 2]
        # Once per pipeline/source/field per manager process, whichever run planned first.
        line = _log_line(
            "literal_secret_serialized", pipeline_name="e2e_r9_secret_headers", field="headers"
        )
        assert LITERAL_HEADER not in str(line), line


# ---------------------------------------------------------------------------
# 3. a hook's error is counted under its own type
# ---------------------------------------------------------------------------


class TestFailureType:
    @pytest.mark.parametrize(
        "scenario,error_type,text",
        [
            ("connection", "ConnectionError", "r9 sink unreachable"),
            ("source", "SourceError", "r9 lookup table unavailable"),
        ],
    )
    def test_a_define_destination_error_is_counted_under_its_own_type(
        self, manager: httpx.Client, scenario: str, error_type: str, text: str
    ) -> None:
        run = _run_key(f"hook{scenario}")
        before = _failed_metric("e2e_r9_hook_error", error_type) or 0.0

        _, _, job = _one_job(
            manager, "e2e_r9_hook_error", {"run": run, "scenario": scenario}, "failed"
        )

        # error_type, error_history and the counter all said PipelineError.
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["error_type"] == error_type, stats
        assert [e["type"] for e in stats["error_history"]] == [error_type, error_type], stats
        assert stats["retry_count"] == 1, stats  # in job_retry's retry_on, so retried once
        message = job["error_message"] or ""
        assert f"define_destination of pipeline 'e2e_r9_hook_error' raised {error_type}" in (
            message
        ), job  # the message still names the step
        assert text in message, job
        after = _failed_metric("e2e_r9_hook_error", error_type)
        assert after is not None and after >= before + 1, (before, after)
        assert _failed_metric("e2e_r9_hook_error", "PipelineError") is None


# ---------------------------------------------------------------------------
# 4. transformations declared inside define_transformations
# ---------------------------------------------------------------------------


class TestLocalTransformations:
    def test_steps_declared_in_the_hook_run_again_with_this_runs_values(
        self, manager: httpx.Client
    ) -> None:
        for tag in ("first", "second"):
            run = _run_key(f"local{tag}")

            _, _, job = _one_job(
                manager, "e2e_r9_local_steps", {"run": run, "tag": tag}, "completed"
            )

            # The second step's resolution failed the job: "Transformation
            # 'e2e_r9_local_stamp' is already registered".
            received = _gaps(run, "local")
            bodies = sorted(
                (r["body"]["id"], r["body"]["tag"], r["body"]["steps"]) for r in received
            )
            assert bodies == [(1, tag, 2), (2, tag, 2)], bodies
            assert job["stats"]["records_output"] == 2, job["stats"]


# ---------------------------------------------------------------------------
# 5. retry_config / compression_type refused when built
# ---------------------------------------------------------------------------


class TestDestinationBuildChecks:
    @pytest.mark.parametrize(
        "scenario,error_type,expected",
        [
            (
                "retry_config",
                "TypeError",
                "ApiDestination: retry_config must be a RetryConfig (e.g. "
                "RetryConfig(max_attempts=3)) or None, got int",
            ),
            (
                "compression",
                "ValueError",
                "kafka_destination: compression_type must be one of gzip, snappy, lz4, zstd "
                "or None, got 'brotli'",
            ),
        ],
    )
    def test_a_bad_option_fails_the_job_in_define_destination(
        self, manager: httpx.Client, scenario: str, error_type: str, expected: str
    ) -> None:
        run = _run_key(scenario)

        _, _, job = _one_job(
            manager, "e2e_r9_bad_build", {"run": run, "scenario": scenario}, "failed"
        )

        # retry_config=3 failed the first send with an AttributeError; 'brotli' failed at
        # send with a bare "Invalid compression type!".
        message = job["error_message"] or ""
        assert f"define_destination of pipeline 'e2e_r9_bad_build' raised {error_type}" in (
            message
        ), job
        assert expected in message, job
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["error_type"] == error_type, stats
        assert stats["retry_count"] == 0, stats  # never_retry: a bug fails the same way
        assert _gaps(run, "build") == []

    def test_valid_options_send(self, manager: httpx.Client) -> None:
        run = _run_key("buildok")

        _one_job(manager, "e2e_r9_bad_build", {"run": run}, "completed")

        assert [r["body"]["id"] for r in _gaps(run, "build")] == [1]


# ---------------------------------------------------------------------------
# 6. an optional destination that failed its health check is not sent to
# ---------------------------------------------------------------------------


class TestOptionalUnhealthy:
    def test_it_is_skipped_counted_and_logged_and_the_job_completes(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("optional")

        execution_id, stats, job = _one_job(
            manager, "e2e_r9_optional_unhealthy", {"run": run}, "completed"
        )

        # It was sent to anyway (the mock's POST answers 200) and not counted as failed.
        assert _gaps(run, "opt") == []
        assert sorted(r["body"]["id"] for r in _gaps(run, "main")) == [1, 2]
        job_stats: Dict[str, Any] = job["stats"] or {}
        assert job_stats["destinations"] == 2, job_stats
        assert job_stats["destinations_failed_optional"] == 1, job_stats
        assert stats["jobs_failed"] == 0, stats
        line = _log_line("destination_optional_failed", execution_id=execution_id)
        assert "its health check failed, so it was not sent to" in line["message"], line
        assert line["records"] == 2, line
        unhealthy = _log_line("destination_optional_unhealthy", execution_id=execution_id)
        assert "not sending to it" in unhealthy["message"], unhealthy


# ---------------------------------------------------------------------------
# 7. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R9_PIPELINES) <= names, sorted(set(R9_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round9_fixes" in line or "e2e_r9" in line]
    assert problems == [], problems
