"""A large push run through the real manager and Postgres (local mode).

30 000 records pushed in one ``/run``: the execution row holds them all in
``runtime_params``. The manager must plan and drive the run without reading that row
back for its state checks (see scripts/bench_large_push.py), every record must arrive
once, each job must still see the plan's ``total_batches`` (now added when the job is
sent), and the routes must still return the pushed params.
"""

import os
import time
import uuid
from typing import Any, Dict, List

import httpx
import pytest

from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
PIPELINE = "e2e_large_push"
RECORDS = 30_000
PER_JOB = 20
MAX_WAIT = 300


@pytest.fixture(scope="module")
def manager(check_reflow_manager, check_mock_http):
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60) as client:
        yield client


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        stats: Dict[str, Any] = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish in {MAX_WAIT}s")


def _records(n: int) -> List[Dict[str, Any]]:
    """Records shaped like real ones: nested fields and lists in every record, a URL in
    one job's records and a credential-named field in another's — what the planner's
    literal-credential check has to look through (it warns about the latter, once)."""
    records: List[Dict[str, Any]] = [
        {"id": i, "payload": f"value-{i:06d}", "meta": {"tags": ["a", "b"], "n": i}}
        for i in range(n)
    ]
    records[PER_JOB]["link"] = "https://example.com/item/20"  # job 2
    records[2 * PER_JOB]["refs"] = ["https://example.com/ref"]  # job 3
    records[3 * PER_JOB]["api_token"] = "not-a-real-token"  # job 4
    return records


def _start(manager: httpx.Client, params: Dict[str, Any]) -> str:
    resp = manager.post("/run", json={"pipeline_name": PIPELINE, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _requests(run: str) -> List[Dict[str, Any]]:
    got: List[Dict[str, Any]] = httpx.get(f"{MOCK_URL}/gaps/{run}/large_push", timeout=30).json()[
        "requests"
    ]
    return got


class TestLargePush:
    def test_every_record_arrives_once_and_each_job_knows_the_batch_count(self, manager):
        run = f"large-{uuid.uuid4().hex[:8]}"
        execution_id = _start(manager, {"run": run, "records": _records(RECORDS)})

        stats = _wait(manager, execution_id)

        jobs = RECORDS // PER_JOB
        assert stats["state"] == "completed", stats.get("error_message")
        assert (stats["total_jobs"], stats["jobs_completed"]) == (jobs, jobs)
        requests = _requests(run)
        assert len(requests) == jobs
        bodies = [r["body"] for r in requests]
        assert sum(b["count"] for b in bodies) == RECORDS
        assert sorted(b["first"] for b in bodies) == list(range(0, RECORDS, PER_JOB))
        # 1 500 jobs saved 1 000 per checkpoint batch: two batches, and every job's
        # message said so (the count is added at send time now).
        assert {b["total_batches"] for b in bodies} == {2}
        assert {b["batch_number"] for b in bodies} == {1, 2}
        # The pushed params are still there for whoever reads them (loaded on demand).
        assert len(stats["runtime_params"]["records"]) == RECORDS

    def test_retried_jobs_still_know_the_batch_count(self, manager):
        """The first 3 jobs fail (the mock answers 503, the destination does not retry);
        /retry-failed re-runs them on a new dispatch loop, which reads the plan's batch
        count from the jobs table (the planner's copy is gone with its loop)."""
        run = f"large-retry-{uuid.uuid4().hex[:8]}"
        execution_id = _start(manager, {"run": run, "records": _records(RECORDS), "fail_first": 3})

        first = _wait(manager, execution_id)
        assert first["state"] == "failed" and first["jobs_failed"] == 3, first

        resp = manager.post(f"/executions/{execution_id}/retry-failed")
        assert resp.status_code == 200 and resp.json()["requeued"] == 3, resp.text
        stats = _wait(manager, execution_id)

        jobs = RECORDS // PER_JOB
        assert stats["state"] == "completed", stats.get("error_message")
        assert (stats["jobs_completed"], stats["jobs_failed"]) == (jobs, 0)
        delivered = [r["body"] for r in _requests(run) if r["status"] == 200]
        assert sorted(b["first"] for b in delivered) == list(range(0, RECORDS, PER_JOB))
        assert {b["total_batches"] for b in delivered} == {2}
