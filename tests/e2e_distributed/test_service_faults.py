"""Distributed E2E: the medium and low faults of the 2026-12-23 bug hunt, over Kafka and real
workers. The pipelines are those of ``tests/e2e/test_service_faults.py``
(``tests/e2e/test_pipelines/service_faults_pipelines.py``)."""

import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.clickhouse_history import DATABASE, query
from tests.e2e.silent_faults import Runs

from .helpers import Manager
from .test_silent_faults import API_URL, MANAGER_URL, MOCK_URL


@pytest.fixture
def runs(manager: Manager) -> Iterator[Runs]:
    made = Runs(MANAGER_URL, MOCK_URL, f"dist-service-{uuid.uuid4().hex[:8]}")
    yield made
    made.manager.close()


def _records(runs: Runs, count: int = 14) -> List[Dict[str, Any]]:
    return [{"id": f"{runs.run}-{i}", "urgent": i == 0} for i in range(count)]


def _sent(runs: Runs) -> List[int]:
    return [len(runs.received(record["id"])) for record in _records(runs)]


def test_values_are_written_as_text_of_a_url(runs: Runs):
    record: Dict[str, Any] = {"id": "a", "ok": True, "gone": None, "query": {"page": 2}}
    stats = runs.finish("e2e_service_send", how="text", records=[record])
    assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
    [request] = runs.received("a")
    assert request["query"] == {
        "v": "true",
        "whole": "true",
        "partial": "is-true",
        "none": "n-",
        "page": "2",
    }


def test_a_destination_that_is_down_has_an_error_type_of_its_own(runs: Runs):
    stats = runs.finish("e2e_service_send", how="unhealthy", records=[{"id": 1}])
    [job] = runs.jobs(stats["execution_id"])
    assert (job["state"], job["stats"]["error_type"]) == ("failed", "DestinationUnhealthy"), job
    assert runs.received("dest") == []


@pytest.mark.parametrize("how", ["exit", "async_exit", "own_timeout"])
def test_a_steps_own_error_fails_the_job_and_leaves_the_worker_running(runs: Runs, how: str):
    stats = runs.finish("e2e_service_steps", how=how, records=[{"id": 1}])
    [job] = runs.jobs(stats["execution_id"])
    assert (job["state"], job["attempts"]) == ("failed", 1), job
    after = runs.finish("e2e_service_sources", kind="closed")
    assert after["state"] == "completed", after
    assert runs.rows() == [{"id": 1, "colour": "red", "tags": ["a", "b", "c"]}]


def test_a_job_that_succeeds_on_its_retry_shows_no_error(runs: Runs):
    """The first try and the retry may be on two workers: either way it fails at most once
    in each, and one retry is all it has."""
    stats = runs.finish("e2e_service_steps", how="retried", records=[{"id": 1}])
    [job] = runs.jobs(stats["execution_id"])
    if job["state"] == "completed":
        assert job["error_message"] is None and job["stats"]["error_history"], job
    else:  # the retry ran on a worker that had not failed yet
        assert job["stats"]["retry_count"] == 1, job


def test_sql_text_and_empty_answers(runs: Runs):
    assert runs.finish("e2e_service_sources", kind="sql", total_rows=3)["state"] == "completed"
    assert sorted(row["n"] for row in runs.rows()) == [1, 2, 3]
    assert {row["a:b"] for row in runs.rows()} == {'{"a":true}; -- it\'s'}
    assert runs.finish("e2e_service_sources", kind="api")["state"] == "completed"
    assert len(runs.rows()) == 7


def test_a_parked_job_whose_hook_drops_the_last_slice(runs: Runs):
    records = _records(runs)
    stats = runs.finish("e2e_service_parked", rate=60, how="urgent", records=records)
    [job] = runs.jobs(stats["execution_id"])
    assert stats["state"] == "completed" and job["stats"]["record_rate_parks"] >= 1, job
    assert _sent(runs) == [1] * 14


def test_a_job_sent_slice_by_slice_whose_hook_drops_the_last_slice(runs: Runs):
    records = _records(runs)
    stats = runs.finish("e2e_service_sliced", rate=60, how="urgent", records=records)
    [job] = runs.jobs(stats["execution_id"])
    assert stats["state"] == "completed" and job["stats"]["record_rate_parks"] >= 1, job
    assert _sent(runs) == [1] * 14


def test_a_parked_jobs_router_asks_for_its_child_runs_once(runs: Runs):
    records = _records(runs)
    stats = runs.finish("e2e_service_parked", rate=60, how="router", records=records)
    assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
    got = sorted(row["id"] for row in runs.child_rows(stats["execution_id"]))
    assert got == sorted(record["id"] for record in records)


def test_what_a_failed_run_sent_is_not_sent_again(runs: Runs):
    """Its claims are released by the delivery that holds the job, and only by it."""
    records = _records(runs)
    execution_id = runs.start("e2e_service_parked", rate=60, how="second", records=records)
    stats = runs.wait(execution_id, timeout=120)
    deadline = time.time() + 120
    while stats["state"] == "failed" and time.time() < deadline:  # once a worker at most
        answer = runs.manager.post(
            f"/executions/{execution_id}/retry-failed", params={"force": "true"}
        )
        assert answer.status_code == 200, answer.text
        stats = runs.wait(execution_id, timeout=120)
    [job] = runs.jobs(execution_id)
    assert (job["state"], job["error_message"]) == ("completed", None), job
    assert job["stats"]["records_output"] == 14, job["stats"]
    assert _sent(runs) == [1] * 14


def test_a_run_whose_id_holds_a_hash_is_found_through_the_api(runs: Runs):
    body = {
        "pipeline_name": "e2e_service_sources",
        "execution_id": f"{runs.run}#1",
        "runtime_params": {"run": runs.run, "kind": "closed"},
    }
    assert runs.manager.post("/run", json=body).status_code == 202
    found = httpx.get(f"{API_URL}/executions/{runs.run}%231/status", timeout=30)
    assert found.status_code == 200 and found.json()["execution_id"] == f"{runs.run}#1"


def test_the_error_of_a_hook_reaches_the_history(runs: Runs):
    """The run was copied when it ended, before its hook had run."""
    stats = runs.finish("e2e_service_steps", how="own_timeout", records=[{"id": 1}])
    asked = (
        f"SELECT hook_error FROM {DATABASE}.executions FINAL "
        "WHERE execution_id = {id:String} AND hook_error != ''"
    )
    deadline, copied = time.time() + 60, []
    while not copied and time.time() < deadline:
        time.sleep(1)
        copied = query(asked, id=stats["execution_id"])
    assert copied and "the hook's own error" in copied[0]["hook_error"], copied


@pytest.mark.parametrize("execution_id", ["a/b", "x" * 300])
def test_an_id_no_route_can_hold_is_refused(runs: Runs, execution_id: str):
    body = {"pipeline_name": "e2e_service_sources", "execution_id": execution_id}
    assert runs.manager.post("/run", json=body).status_code == 422
