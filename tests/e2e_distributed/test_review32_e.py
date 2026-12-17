"""Distributed checks for behaviours the coverage map claimed with no e2e_dist test of
their own, over Kafka and real workers.

1. ``PATCH /executions/{id}/state`` (force-fail, cancel) answers with the job counters
   read from the jobs table while workers run the jobs (``dist_r2_counters``);
2. a run that ends with a job neither finished nor pending says
   ``Only X of M jobs finished``: a job of the paused run is ended ``cancelled`` in the
   deployment's Postgres (``E2E_DIST_DATABASE_URL``, the local stack's by default), as a
   worker's ``record_rate_stopped`` ends one, and the run is resumed;
3. both OpenAPI documents (the manager's and the public API's, ``E2E_DIST_API_URL``)
   declare the bearer scheme and mark ``/health`` and ``/metrics`` as needing no token;
4. through the public API's run route (``dist_r32e_api_params``): with no JSON body the
   list parameter's declared default reaches the worker, and a mixed
   ``Literal["auto", 1, 2]`` given as ``?level=2`` reaches it as the int.

Pipelines: ``pipelines/dist_round2_fixes_pipelines.py`` (``dist_r2_counters``) and
``pipelines/dist_review32_e_pipelines.py``.
"""

import os
import time
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e_distributed.helpers import (
    Manager,
    Sink,
    assert_exactly_once,
    wait_until_nothing_in_flight,
)

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
TERMINAL = ("completed", "failed", "cancelled")
COUNTERS = "dist_r2_counters"
API_PARAMS = "dist_r32e_api_params"

Params = Callable[..., Dict[str, Any]]


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


# --------------------------------------------------------------------------------
# 1. PATCH /executions/{id}/state answers with live counts
# --------------------------------------------------------------------------------


def test_a_force_fail_answers_with_the_jobs_the_workers_completed(
    manager: Manager, params: Params
) -> None:
    execution = manager.run(COUNTERS, params(), rate_limit=60)
    try:
        before = manager.wait_jobs(execution, at_least=2, timeout=90)

        response = manager.http.patch(
            f"/executions/{execution}/state",
            json={"state": "failed", "error_message": "r32e force-fail"},
        )

        assert response.status_code == 200, response.text
        body = response.json()
        assert (body["state"], body["error_message"]) == ("failed", "r32e force-fail")
        # The row's own counter is written at drive-loop checkpoints only (0 while running).
        assert body["jobs_completed"] >= before["jobs_completed"] >= 2, (body, before)
    finally:
        manager.post(f"/executions/{execution}/cancel")  # 409 once it has ended


def test_a_cancel_through_the_state_route_answers_with_the_jobs_the_workers_completed(
    manager: Manager, params: Params
) -> None:
    execution = manager.run(COUNTERS, params(), rate_limit=60)
    try:
        before = manager.wait_jobs(execution, at_least=2, timeout=90)

        response = manager.http.patch(f"/executions/{execution}/state", json={"state": "cancelled"})

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["state"] == "cancelled"
        assert body["jobs_completed"] >= before["jobs_completed"] >= 2, (body, before)
    finally:
        manager.post(f"/executions/{execution}/cancel")


# --------------------------------------------------------------------------------
# 2. "Only X of M jobs finished"
# --------------------------------------------------------------------------------


def _cancel_one_pending_job(execution: str) -> str:
    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as connection:
            job_id = connection.execute(
                text(
                    "UPDATE jobs SET state = 'cancelled' WHERE job_id = ("
                    " SELECT job_id FROM jobs WHERE execution_id = :id AND state = 'pending'"
                    " ORDER BY job_id LIMIT 1) AND state = 'pending' RETURNING job_id"
                ),
                {"id": execution},
            ).scalar()
    finally:
        engine.dispose()
    assert job_id, f"no pending job of {execution} to end"
    return str(job_id)


def test_a_run_that_ends_with_a_job_neither_finished_nor_pending_says_only_x_of_m_finished(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run(COUNTERS, params(jobs=8), rate_limit=60)
    try:
        manager.wait_jobs(execution, at_least=1, timeout=90)
        paused = manager.post(f"/executions/{execution}/pause")
        assert paused.status_code == 200, paused.text
        states = wait_until_nothing_in_flight(manager, execution)
        assert states.get("pending"), states

        cancelled_job = _cancel_one_pending_job(execution)

        resumed = manager.post(f"/executions/{execution}/resume")
        assert resumed.status_code == 200, resumed.text
        manager.http.patch(f"/executions/{execution}/rate-limit", json={"rate_limit": 0})
        stats = manager.wait(execution, states=TERMINAL, timeout=180)
    finally:
        manager.post(f"/executions/{execution}/cancel")  # 409 once it has ended

    assert stats["state"] == "failed", stats
    assert (stats["total_jobs"], stats["jobs_completed"], stats["jobs_failed"]) == (8, 7, 0)
    assert stats["error_message"] == (
        f"Only 7 of 8 jobs finished; see /executions/{execution}/stats"
    ), stats
    cancelled = [j["job_id"] for j in manager.jobs(execution) if j["state"] == "cancelled"]
    assert cancelled == [cancelled_job]
    assert len(sink.ids(channel)) == 7  # every other job delivered its record, once
    assert len(set(sink.ids(channel))) == 7


# --------------------------------------------------------------------------------
# 3. the bearer scheme, and /health and /metrics open, in both OpenAPI documents
# --------------------------------------------------------------------------------


def test_both_openapi_documents_declare_the_bearer_scheme_with_health_and_metrics_open(
    manager: Manager, api: httpx.Client
) -> None:
    for client, guarded in ((manager.http, "/executions"), (api, "/pipelines")):
        schema = client.get("/openapi.json").json()
        scheme = schema["components"]["securitySchemes"]["bearerAuth"]
        assert (scheme["type"], scheme["scheme"]) == ("http", "bearer"), scheme
        assert schema["security"] == [{"bearerAuth": []}]
        for path in ("/health", "/metrics"):
            operations = schema["paths"][path]
            assert operations and all(op["security"] == [] for op in operations.values()), (
                path,
                operations,
            )
        assert "security" not in schema["paths"][guarded]["get"], schema["paths"][guarded]


# --------------------------------------------------------------------------------
# 4. the API run route: a list default with no body, a mixed Literal from the query
# --------------------------------------------------------------------------------


def test_a_run_with_no_json_body_gets_the_list_default_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    response = api.post(_run_path(api, API_PARAMS), params=params())

    assert response.status_code == 200, response.text
    stats = manager.wait(str(response.json()["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    # A list default (Param(default=["a"])) was dropped when no body was sent.
    assert stats["runtime_params"]["tags"] == ["a"], stats["runtime_params"]
    assert_exactly_once(sink, channel, [1])
    (batch,) = sink.batches(channel)
    assert batch["meta"]["tags"] == ["a"], batch


def test_a_mixed_literal_int_choice_from_the_query_string_reaches_the_worker_as_the_int(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    response = api.post(_run_path(api, API_PARAMS), params=params(level="2"))

    # "2" is not the choice 2 to pydantic: every int choice of a mixed Literal was a 422.
    assert response.status_code == 200, response.text
    stats = manager.wait(str(response.json()["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    (batch,) = sink.batches(channel)
    assert (batch["meta"]["level"], batch["meta"]["level_type"]) == (2, "int"), batch


def test_a_value_that_is_no_mixed_choice_is_a_422_and_runs_nothing(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    response = api.post(_run_path(api, API_PARAMS), params=params(level="3"))

    assert response.status_code == 422, response.text
    time.sleep(2)
    assert sink.ids(channel) == []
