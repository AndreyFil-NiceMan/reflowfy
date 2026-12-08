"""E2E: a job starts another pipeline (start_pipeline, pipeline_destination).

The parent's stats list the child run (``child_pipelines``); the child runs to completion
with the records the parent pushed, in jobs of its ``records_per_job``.

Prerequisites: ReflowManager on localhost:8002 with tests/e2e/test_pipelines loaded.
"""

import os
import time
from typing import Any, Dict, List

import httpx
import pytest

from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")


@pytest.fixture(scope="module")
def client(check_reflow_manager: Any) -> Any:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


def _run(client: httpx.Client, pipeline: str) -> str:
    response = client.post("/run", json={"pipeline_name": pipeline, "runtime_params": {}})
    if response.status_code == 404:
        pytest.skip(f"{pipeline} not registered")
    assert response.status_code == 202, response.text
    execution_id: str = response.json()["execution_id"]
    return execution_id


def _wait(client: httpx.Client, execution_id: str, max_wait: float = 120) -> Dict[str, Any]:
    deadline = time.time() + max_wait
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = client.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish: {stats}")


def _children(client: httpx.Client, execution_id: str, max_wait: float = 60) -> List[Any]:
    """The parent's child runs, once each has been started by the manager's poller."""
    deadline = time.time() + max_wait
    runs: List[Any] = []
    while time.time() < deadline:
        runs = client.get(f"/executions/{execution_id}/stats").json()["child_pipelines"]["runs"]
        if runs and all(run["status"] != "pending" for run in runs):
            return runs
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"children of {execution_id} not started: {runs}")


def test_start_pipeline_starts_the_child_with_the_records(client: httpx.Client) -> None:
    parent = _run(client, "e2e_start_parent")
    assert _wait(client, parent)["state"] == "completed"

    runs = {r["pipeline_name"]: r for r in _children(client, parent)}
    assert sorted(runs) == ["e2e_start_child", "e2e_start_plain_child"]  # each exactly once
    run = runs["e2e_start_child"]
    assert run["status"] == "started"
    assert run["records"] == 5
    assert run["params"] == {"tag": "from_parent"}
    assert run["depth"] == 1

    child = _wait(client, run["execution_id"])
    assert child["state"] == "completed"
    assert child["parent_execution_id"] == parent
    assert child["depth"] == 1
    assert child["total_jobs"] == 3  # 5 records, 2 per job
    assert child["runtime_params"]["tag"] == "from_parent"

    plain = runs["e2e_start_plain_child"]
    assert plain["status"] == "started"
    assert plain["records"] is None  # not a PushPipeline: params only
    assert plain["params"] == {"region": "eu", "count": 4}
    plain_child = _wait(client, plain["execution_id"])
    assert plain_child["state"] == "completed"
    assert plain_child["parent_execution_id"] == parent
    assert plain_child["runtime_params"]["region"] == "eu"
    assert plain_child["jobs_failed"] == 0

    # Nothing started twice: the parent's one job asked once per target.
    again = client.get(f"/executions/{parent}/stats").json()["child_pipelines"]
    assert again["counts"] == {"started": 2}


def test_a_push_pipeline_class_as_the_destination(client: httpx.Client) -> None:
    parent = _run(client, "e2e_start_via_destination")
    assert _wait(client, parent)["state"] == "completed"

    runs = _children(client, parent)
    assert [(r["pipeline_name"], r["records"]) for r in runs] == [("e2e_start_child", 4)]
    child = _wait(client, runs[0]["execution_id"])
    assert child["state"] == "completed"
    assert child["total_jobs"] == 2


def test_a_call_that_can_never_run_fails_the_job(client: httpx.Client) -> None:
    parent = _run(client, "e2e_start_bad_call")
    stats = _wait(client, parent)

    assert stats["state"] == "failed"
    assert stats["jobs_failed"] == 1
    assert stats["child_pipelines"] == {"counts": {}, "runs": []}
