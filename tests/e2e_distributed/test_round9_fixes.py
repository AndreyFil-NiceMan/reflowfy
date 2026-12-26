"""The round-9 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round9_fixes_pipelines.py``.

1. the public API forwards ``GET /executions/{id}/errors`` and ``POST
   /executions/{id}/retry-failed[?error_contains=]`` (the manager's 404 passed on): a run
   whose job the sink refused once is retried through the API and its record arrives
   once; a worker's per-record ``api_destination`` refuses a dict or a nested list as a
   query value (``ValueError``, not retried) and a GET with a body when built (4bef31f);
2. a literal header of an ``id_based_api_source`` is hidden in the job rows the manager
   returns, the public ones shown (a421aa3);
3. a ``ConnectionError`` / ``SourceError`` from ``define_destination`` on a worker is the
   job's ``error_type`` and its ``error_history`` types, not ``PipelineError`` (1fafa9a);
4. a ``@transformation`` and a ``BaseTransformation`` declared inside
   ``define_transformations`` run as two steps on a worker (8c4c8d9);
5. ``retry_config=3`` and ``compression_type="brotli"`` fail the worker's job in
   ``define_destination``, not retried (6fae0fe);
6. an optional ``fan_out`` destination whose health check fails is not sent to: the job
   completes with ``destinations_failed_optional == 1`` (d3e4855);
7. this round's pipelines load on the API with no problem reported.

Not here: ``reflowfy_jobs_failed_total{error_type}`` (3) — the stack exposes the metrics
of one worker of six, so which one ran the job is chance; ``tests/e2e/test_round9_fixes.py``
reads it in local mode (and over Kafka with the distributed override). The
``literal_secret_serialized`` and ``destination_optional_failed`` logs (2, 6): the
distributed stack's services log to stdout only. The ``reflowfy.testing`` / CLI fixes
(75ed62c, ab22635, ea3a0d2) run in no service.
"""

import os
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
TERMINAL = ("completed", "failed", "cancelled")
R9_PIPELINES = (
    "dist_r9_query",
    "dist_r9_fail_once",
    "dist_r9_secret_headers",
    "dist_r9_hook_error",
    "dist_r9_local_steps",
    "dist_r9_bad_build",
    "dist_r9_optional_unhealthy",
)
LITERAL_HEADER = "dist-r9-literal-header-value"

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline on the workers; its execution id, stats and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, stats, job


# --------------------------------------------------------------------------------
# 1. the API forwards /errors and /retry-failed; api_destination query values, GET body
# --------------------------------------------------------------------------------


class TestApiForwardsErrorsAndRetry:
    def test_a_failed_run_is_read_and_retried_through_the_api(
        self, manager: Manager, api: httpx.Client, sink: Sink, channel: str, params: Params
    ) -> None:
        sink.rules(channel, record_fail_once_ids=[1])
        execution, _, job = _one_job(manager, "dist_r9_fail_once", params(), "failed")

        # The API answered 404 for both: only the manager served them.
        errors = api.get(f"/executions/{execution}/errors")
        assert errors.status_code == 200, errors.text
        assert [e["job_id"] for e in errors.json()] == [job["job_id"]], errors.text
        assert errors.json() == manager.errors(execution)
        assert "503" in (errors.json()[0]["error_message"] or ""), errors.text

        unmatched = api.post(
            f"/executions/{execution}/retry-failed",
            params={"error_contains": "no job failed with this text"},
        )
        assert unmatched.status_code == 200, unmatched.text
        assert unmatched.json() == {"execution_id": execution, "requeued": 0}
        assert manager.stats(execution)["state"] == "failed"

        # Forced: a history not synced yet is a 409, and no part of this test.
        retried = api.post(
            f"/executions/{execution}/retry-failed",
            params={"force": "true", "error_contains": "503"},
        )

        assert retried.status_code == 200, retried.text
        assert retried.json() == {"execution_id": execution, "requeued": 1}
        stats = manager.wait(execution, states=TERMINAL, timeout=180)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, [1])
        assert api.get(f"/executions/{execution}/errors").json() == []

    def test_the_managers_404_is_passed_on(self, api: httpx.Client) -> None:
        missing = str(uuid.uuid4())

        errors = api.get(f"/executions/{missing}/errors")
        retry = api.post(f"/executions/{missing}/retry-failed")

        # The manager's own answer, naming the execution: a route the API did not have
        # answered FastAPI's bare {"detail": "Not Found"}.
        for answer in (errors, retry):
            assert answer.status_code == 404, answer.text
            assert answer.json()["detail"] == f"Execution '{missing}' not found", answer.text


class TestApiDestinationQueryValues:
    @pytest.mark.parametrize("scenario,kind", [("dict", "dict"), ("nested", "list")])
    def test_a_container_query_value_fails_the_workers_job_unretried(
        self, manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, kind: str
    ) -> None:
        _, _, job = _one_job(manager, "dist_r9_query", params(scenario=scenario), "failed")

        # It was sent as v={'major': 1} (the Python repr) and the job completed.
        message = job["error_message"] or ""
        assert f"api_destination: params['v'] on record 1 of 1 is a {kind}" in message, job
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["error_type"] == "ValueError", stats
        assert stats["retry_count"] == 0, stats
        assert "step_retries" not in stats, stats
        assert sink.ids(channel) == []

    def test_a_scalar_query_value_is_sent(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ) -> None:
        _one_job(manager, "dist_r9_query", params(), "completed")

        assert_exactly_once(sink, channel, [1])
        (batch,) = sink.batches(channel)
        assert batch["meta"]["query"] == {"v": ["v1"]}, batch

    def test_a_get_with_a_body_fails_when_built(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ) -> None:
        _, _, job = _one_job(manager, "dist_r9_query", params(scenario="get_body"), "failed")

        message = job["error_message"] or ""
        assert "define_destination of pipeline 'dist_r9_query' raised ValueError" in message, job
        assert "api_destination: method=GET sends no body" in message, job
        assert job["stats"]["retry_count"] == 0, job["stats"]
        assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. a declared secret mapping hides every header value but the public ones
# --------------------------------------------------------------------------------


def test_a_literal_source_header_is_hidden_in_the_job_rows(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution, _, job = _one_job(manager, "dist_r9_secret_headers", params(), "completed")

    # X-R9-Key (not credential-named) was shown in every route returning the job.
    headers = job["job_payload"]["source"]["config"]["headers"]
    assert headers == {
        "X-R9-Key": "***",
        "Accept": "application/json",
        "User-Agent": "reflowfy-dist-r9",
    }, headers
    assert LITERAL_HEADER not in manager.http.get(f"/executions/{execution}/jobs").text
    # The worker's source still sent it: the users were fetched and delivered.
    assert_exactly_once(sink, channel, [1, 2])


# --------------------------------------------------------------------------------
# 3. a hook's error is counted under its own type
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,error_type,text",
    [
        ("connection", "ConnectionError", "dist r9 sink unreachable"),
        ("source", "SourceError", "dist r9 lookup table unavailable"),
    ],
)
def test_a_define_destination_error_is_the_jobs_error_type(
    manager: Manager, params: Params, scenario: str, error_type: str, text: str
) -> None:
    _, _, job = _one_job(manager, "dist_r9_hook_error", params(scenario=scenario), "failed")

    # Both said PipelineError, whatever had failed.
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == error_type, stats
    assert [e["type"] for e in stats["error_history"]] == [error_type, error_type], stats
    assert stats["retry_count"] == 1, stats
    message = job["error_message"] or ""
    assert f"define_destination of pipeline 'dist_r9_hook_error' raised {error_type}" in (
        message
    ), job
    assert text in message, job


# --------------------------------------------------------------------------------
# 4. transformations declared inside define_transformations
# --------------------------------------------------------------------------------


def test_steps_declared_in_the_hook_run_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    tags = ("first", "second")
    try:
        for tag in tags:
            _one_job(manager, "dist_r9_local_steps", params(tag=tag), "completed")

            # The second step's resolution failed the job: "already registered".
            assert_exactly_once(sink, f"{channel}.{tag}.2", [1, 2])
    finally:
        for tag in tags:
            sink.reset(f"{channel}.{tag}.2")


# --------------------------------------------------------------------------------
# 5. retry_config / compression_type refused when built
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,error_type,expected",
    [
        ("retry_config", "TypeError", "ApiDestination: retry_config must be a RetryConfig"),
        (
            "compression",
            "ValueError",
            "kafka_destination: compression_type must be one of gzip, snappy, lz4, zstd "
            "or None, got 'brotli'",
        ),
    ],
)
def test_a_bad_destination_option_fails_the_workers_job_when_built(
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    scenario: str,
    error_type: str,
    expected: str,
) -> None:
    _, _, job = _one_job(manager, "dist_r9_bad_build", params(scenario=scenario), "failed")

    message = job["error_message"] or ""
    assert f"define_destination of pipeline 'dist_r9_bad_build' raised {error_type}" in (
        message
    ), job
    assert expected in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == error_type, stats
    assert stats["retry_count"] == 0, stats
    assert sink.ids(channel) == []


def test_valid_destination_options_deliver(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _one_job(manager, "dist_r9_bad_build", params(), "completed")

    assert_exactly_once(sink, channel, [1])


# --------------------------------------------------------------------------------
# 6. an optional destination that failed its health check is not sent to
# --------------------------------------------------------------------------------


def test_an_unhealthy_optional_destination_is_not_sent_to(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    try:
        _, stats, job = _one_job(manager, "dist_r9_optional_unhealthy", params(), "completed")

        # It was sent to anyway (the sink's POST accepts it) and not counted as failed.
        assert sink.ids(f"{channel}.opt") == []
        assert_exactly_once(sink, channel, [1, 2])
        job_stats: Dict[str, Any] = job["stats"] or {}
        assert job_stats["destinations"] == 2, job_stats
        assert job_stats["destinations_failed_optional"] == 1, job_stats
        assert stats["jobs_failed"] == 0, stats
    finally:
        sink.reset(f"{channel}.opt")


# --------------------------------------------------------------------------------
# 7. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R9_PIPELINES) <= names, sorted(set(R9_PIPELINES) - names)
    problems: List[str] = [
        line for line in body["problems"] if "round9_fixes" in line or "dist_r9" in line
    ]
    assert problems == [], problems
