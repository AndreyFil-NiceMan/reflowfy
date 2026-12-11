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


def test_a_job_asking_for_more_than_the_record_limit_fails_and_starts_nothing(
    client: httpx.Client,
) -> None:
    """PIPELINE_START_MAX_RECORDS (10 000): 10 001 records in one call fail the job."""
    parent = _run(client, "e2e_start_too_many")
    stats = _wait(client, parent)

    assert stats["state"] == "failed"
    assert stats["jobs_failed"] == 1
    assert stats["child_pipelines"] == {"counts": {}, "runs": []}


def test_a_pipeline_that_starts_itself_stops_at_the_depth_limit(client: httpx.Client) -> None:
    """PIPELINE_START_MAX_DEPTH (10): each run starts the next until the call is refused."""
    response = client.post(
        "/run",
        json={"pipeline_name": "e2e_start_loop", "runtime_params": {"records": [{"seed": 1}]}},
    )
    if response.status_code == 404:
        pytest.skip("e2e_start_loop not registered")
    assert response.status_code == 202, response.text

    chain = [_wait(client, response.json()["execution_id"], max_wait=180)]
    while chain[-1]["state"] == "completed":
        assert len(chain) <= 12, "the chain did not stop"
        runs = _children(client, chain[-1]["execution_id"], max_wait=90)
        chain.append(_wait(client, runs[0]["execution_id"], max_wait=180))

    # Depth 0 .. 9 start the next one; the run at depth 10 asks for an 11th and its job fails.
    assert [s["state"] for s in chain] == ["completed"] * 10 + ["failed"]
    assert chain[-1]["child_pipelines"] == {"counts": {}, "runs": []}


def test_production_merges_the_calls_of_one_job_into_one_run(client: httpx.Client) -> None:
    """Six per-record calls (inside a step with a timeout) in one job: one child run."""
    parent = _run(client, "e2e_start_per_record")
    assert _wait(client, parent)["state"] == "completed"

    runs = _children(client, parent)
    assert [(r["pipeline_name"], r["records"]) for r in runs] == [("e2e_start_child", 6)]
    assert _wait(client, runs[0]["execution_id"])["state"] == "completed"


def test_reflowfy_test_runs_each_call_where_it_was_made() -> None:
    """The same pipeline through `reflowfy test`: a child run at each call, and a note
    that production merges them."""
    from reflowfy.cli.commands.preview_report import TestOptions
    from reflowfy.cli.commands.test import run_pipeline_test
    from reflowfy.core.registry import pipeline_registry
    from tests.e2e.test_pipelines import start_pipeline_pipelines  # registers them

    assert start_pipeline_pipelines.E2EStartPerRecord.name == "e2e_start_per_record"
    pipeline = pipeline_registry.get("e2e_start_per_record")
    assert pipeline is not None

    [report] = run_pipeline_test(pipeline, {}, TestOptions(follow_starts=True))

    assert report.tree_ok, report.error
    assert [(c.request.pipeline, c.depth, c.request.record_count) for c in report.children] == [
        ("e2e_start_child", 1, 1)
    ] * 6
    assert all(c.reports[0].fetched == 1 for c in report.children)
    assert report.start_notes == [
        "e2e_start_child: ran 6 run(s) with 6 records at the calls; production starts 1 run "
        "with 6 records (it merges requests with the same "
        "params, and drops those of a failed attempt)"
    ]
