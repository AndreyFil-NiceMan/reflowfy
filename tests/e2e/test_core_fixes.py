"""E2E: the core and connector fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/core_fixes_pipelines.py``. They send to the mock
API's ``/gaps/{run}/{name}`` and ``/items/{run}/{id}``, per-test keys, so no test here
reads the shared ``/webhook``.

- the API's ``GET /pipelines`` reports the project's ``problems`` (none here);
- a ``TypedRecord`` subclass as ``record_type`` checks the ``data`` type: the bad order
  is skipped and counted on the job;
- ``/run`` refuses a list parameter given as broken JSON (422); records returned by
  ``define_source`` fail the run naming ``define_source``; an option typo fails the job
  with "did you mean";
- ``api_destination`` sends non-ASCII header values (static, templated, from a function)
  and refuses an unknown ``auth_type``;
- an ``sql_source`` query ending ``;  -- comment`` plans and runs (probe and windows).
"""

import os
import time
import uuid
from typing import Any, Dict, List

import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 90
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager(check_reflow_manager):
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return resp.json()["execution_id"]


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish in {MAX_WAIT}s")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    return manager.get(f"/executions/{execution_id}/jobs").json()


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"]


def _items(run: str) -> List[Dict[str, Any]]:
    return httpx.get(f"{MOCK_URL}/items/{run}", timeout=10).json()["received"]


# ---------------------------------------------------------------------------
# CORE-1: the project's problems are listed, not just missing pipelines
# ---------------------------------------------------------------------------


class TestPipelineProblems:
    def test_the_api_lists_no_problems_for_a_healthy_project(self, manager):
        body = httpx.get(f"{API_URL}/pipelines", timeout=30).json()

        assert body["problems"] == []
        names = {p["name"] for p in body["pipelines"]}
        assert {"e2e_core_typed_subclass", "e2e_core_planning"} <= names


# ---------------------------------------------------------------------------
# CORE-2: record_type a TypedRecord subclass
# ---------------------------------------------------------------------------


class TestTypedRecordSubclass:
    def test_the_record_whose_data_breaks_the_type_is_skipped_and_counted(self, manager):
        run = _run_key("typed")

        execution_id = _start(manager, "e2e_core_typed_subclass", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        sent = _gaps(run, "typed")
        assert sorted(r["body"]["data"]["id"] for r in sent) == [1, 3]
        assert {r["body"]["data"]["id"]: r["body"]["tax"] for r in sent} == {1: 2.0, 3: 1.0}
        (job,) = _jobs(manager, execution_id)
        assert job["stats"]["records_input"] == 3
        assert job["stats"]["records_skipped"] == 1
        assert job["stats"]["record_skip_reasons"] == {"invalid data.id: int_type": 1}


# ---------------------------------------------------------------------------
# CORE-3: params and planning errors
# ---------------------------------------------------------------------------


class TestParamsAndPlanningErrors:
    def test_run_refuses_a_list_parameter_given_as_broken_json(self, manager):
        run = _run_key("broken-list")
        resp = manager.post(
            "/run",
            json={
                "pipeline_name": "e2e_core_planning",
                "runtime_params": {"run": run, "items": '[{"a": 1}, {"b"'},
            },
        )

        assert resp.status_code == 422, resp.text
        assert "Parameter 'items' must be array, got str" in resp.json()["detail"]
        assert _gaps(run, "planning") == []

    def test_run_accepts_the_same_parameter_as_a_list(self, manager):
        run = _run_key("good-list")
        params = {"run": run, "items": [{"a": 1}, {"b": 2}]}

        stats = _wait(manager, _start(manager, "e2e_core_planning", params))

        assert stats["state"] == "completed", stats
        assert sorted(r["body"]["value"] for r in _gaps(run, "planning")) == [2, 4]

    def test_records_returned_by_define_source_fail_the_run_naming_it(self, manager):
        run = _run_key("records-source")
        params = {"run": run, "scenario": "records_from_define_source"}

        stats = _wait(manager, _start(manager, "e2e_core_planning", params))

        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert "CorePlanning.define_source returned a list holding dict" in message, stats
        assert "mock_source(data=records)" in message
        assert _gaps(run, "planning") == []

    def test_an_option_typo_fails_the_job_saying_what_was_meant(self, manager):
        run = _run_key("typo")
        params = {"run": run, "scenario": "option_typo"}

        execution_id = _start(manager, "e2e_core_planning", params)
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        assert "did you mean 'facotr' → 'factor'?" in (job["error_message"] or ""), job
        assert _gaps(run, "planning") == []


# ---------------------------------------------------------------------------
# CORE-4: connectors
# ---------------------------------------------------------------------------


class TestApiDestinationHeaders:
    def test_static_and_templated_non_ascii_headers_arrive_as_utf8(self, manager):
        run = _run_key("utf8")

        stats = _wait(manager, _start(manager, "e2e_core_utf8_headers", {"run": run}))

        assert stats["state"] == "completed", stats
        headers = {r["item_id"]: r["headers"] for r in _items(run)}
        assert headers == {
            "1": {"x-static": "café", "x-city": "Zürich"},
            "2": {"x-static": "café", "x-city": "Kraków"},
        }

    def test_a_headers_function_value_arrives_as_utf8(self, manager):
        run = _run_key("utf8fn")
        params = {"run": run, "scenario": "function"}

        stats = _wait(manager, _start(manager, "e2e_core_utf8_headers", params))

        assert stats["state"] == "completed", stats
        owners = {r["item_id"]: r["headers"]["x-owner"] for r in _items(run)}
        assert owners == {"1": "José 1", "2": "José 2"}

    def test_an_unknown_auth_type_fails_the_job_before_any_request(self, manager):
        run = _run_key("auth")
        params = {"run": run, "scenario": "bad_auth"}

        execution_id = _start(manager, "e2e_core_utf8_headers", params)
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        assert "unknown auth_type 'oauth'" in (job["error_message"] or ""), job
        assert _items(run) == []


class TestSqlTrailingComment:
    def test_a_comment_after_the_semicolon_plans_and_runs(self, manager):
        run = _run_key("sqlc")

        stats = _wait(manager, _start(manager, "e2e_core_sql_comment", {"run": run}))

        assert stats["state"] == "completed", stats
        sent = _gaps(run, "sqlc")
        assert len(sent) == 5
        assert all(r["body"]["data"]["status"] == "active" for r in sent)

    def test_id_column_windows_wrap_a_query_ending_in_a_comment(self, manager):
        run = _run_key("sqlcsplit")

        stats = _wait(manager, _start(manager, "e2e_core_sql_comment", {"run": run, "split": True}))

        assert stats["state"] == "completed", stats
        assert stats["jobs_failed"] == 0
        sent = _gaps(run, "sqlc")
        assert sent and all(r["body"]["data"]["status"] == "active" for r in sent)
        ids = [r["body"]["data"]["id"] for r in sent]
        assert len(ids) == len(set(ids))
