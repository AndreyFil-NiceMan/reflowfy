"""E2E: a mistake in a pipeline's code fails its run with an error naming the hook.

Pipelines: ``tests/e2e/test_pipelines/declaration_checks_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/out``, one key per test.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
TERMINAL = ("completed", "failed", "cancelled")
MISTAKES = [
    ("should_apply", "should_apply_transformation returned None"),
    ("start", "called from define_transformations"),
    ("flat_key", "('amount' is under record['data']"),
]


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30) as client:
        yield client


@pytest.fixture
def run() -> str:
    return f"ac-{uuid.uuid4().hex[:8]}"


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + 120
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish: {stats}")


def _run(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    response = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert response.status_code == 202, response.text
    return _wait(manager, str(response.json()["execution_id"]))


def _sent_ids(run: str) -> List[Any]:
    requests = httpx.get(f"{MOCK_URL}/gaps/{run}/out", timeout=10).json()["requests"]
    return [request["body"]["id"] for request in requests]


def test_the_pipeline_without_a_mistake_completes(manager: httpx.Client, run: str) -> None:
    assert _run(manager, "e2e_ac_mistakes", {"run": run})["state"] == "completed"
    assert _sent_ids(run) == [1]


@pytest.mark.parametrize("scenario, expected", MISTAKES)
def test_a_mistake_fails_the_job_naming_it(
    manager: httpx.Client, run: str, scenario: str, expected: str
) -> None:
    stats = _run(manager, "e2e_ac_mistakes", {"run": run, "scenario": scenario})
    assert stats["state"] == "failed", stats
    (job,) = manager.get(f"/executions/{stats['execution_id']}/jobs").json()
    assert expected in job["error_message"], job
    assert "SEKRET-ac" not in job["error_message"]
    assert stats["child_pipelines"]["runs"] == []
    assert _sent_ids(run) == []


def test_a_value_a_per_record_step_refuses_gets_no_hint_about_keys(
    manager: httpx.Client, run: str
) -> None:
    stats = _run(manager, "e2e_ac_mistakes", {"run": run, "scenario": "bad_value"})
    assert stats["state"] == "failed", stats
    (job,) = manager.get(f"/executions/{stats['execution_id']}/jobs").json()
    message = job["error_message"]
    assert "e2e_ac_amount" in message and "ValueError: amount is not a number" in message, job
    assert "record['data']" not in message, job


def test_a_framework_key_as_a_job_param_fails_the_run_naming_it(
    manager: httpx.Client, run: str
) -> None:
    stats = _run(manager, "e2e_ac_mistakes", {"run": run, "scenario": "job_param"})
    assert stats["state"] == "failed", stats
    assert "a job's params set 'batch_id'" in stats["error_message"], stats


def test_a_changed_default_does_not_reach_the_next_run(manager: httpx.Client, run: str) -> None:
    for _ in range(2):
        assert _run(manager, "e2e_ac_defaults", {"run": run})["state"] == "completed"
    assert _sent_ids(run) == ["ab", "ab"]


def test_a_parameter_with_a_default_is_optional_on_the_api_route(
    manager: httpx.Client, run: str
) -> None:
    with httpx.Client(base_url=API_URL, timeout=60) as api:
        listed = api.get("/pipelines").json()["pipelines"]
        path = next(p["run_path"] for p in listed if p["name"] == "e2e_ac_typed_list")
        response = api.post(path, params={"run": run})
    assert response.status_code < 300, response.text
    stats = _wait(manager, str(response.json()["execution_id"]))
    assert stats["state"] == "completed", stats
    assert _sent_ids(run) == [9]
