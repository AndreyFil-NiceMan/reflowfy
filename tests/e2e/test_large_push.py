"""A large push run through the real manager and Postgres (local mode).

30 000 records pushed in one ``/run``. Every record must arrive once and each job must
still see the plan's ``total_batches`` (added when the job is sent). The execution row
keeps only the records' count, which the routes show as ``{"count": n}``; a pipeline
with an end-of-run hook keeps the records too, and its hook gets them all.
"""

import json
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
HOOKED = "e2e_large_push_hooked"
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


def _start(manager: httpx.Client, params: Dict[str, Any], pipeline: str = PIPELINE) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _requests(run: str, name: str = "large_push") -> List[Dict[str, Any]]:
    got: List[Dict[str, Any]] = httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=30).json()[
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
        # The execution keeps the count, not the records (the jobs carry those).
        assert stats["runtime_params"] == {"run": run, "records": {"count": RECORDS}}

    def test_a_plan_of_large_jobs_is_saved_in_bounded_inserts(self, manager):
        """2 000 records of 5 KB in 100 jobs: one checkpoint batch, over 10 MB. It was one
        INSERT, which takes PostgreSQL three times its size in memory (1.2 GB for 200k
        records of 2 KB). Each insert stamps its jobs with one created_at, which is how
        this sees them."""
        run = f"large-bytes-{uuid.uuid4().hex[:8]}"
        records = [{"id": i, "pad": "x" * 5000} for i in range(2000)]
        execution_id = _start(manager, {"run": run, "records": records})

        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats.get("error_message")
        assert (stats["total_jobs"], stats["jobs_completed"]) == (100, 100)
        assert sorted(r["body"]["first"] for r in _requests(run)) == list(range(0, 2000, PER_JOB))
        jobs = manager.get(f"/executions/{execution_id}/jobs").json()
        assert {j["batch_number"] for j in jobs} == {1}
        inserts: Dict[str, int] = {}
        for j in jobs:
            size = len(json.dumps(j["job_payload"]))
            inserts[j["created_at"]] = inserts.get(j["created_at"], 0) + size
        assert sum(inserts.values()) > 10_000_000
        assert max(inserts.values()) <= 4 * 1024 * 1024, inserts
        assert 3 <= len(inserts) <= 20, inserts  # split by size, not one insert per job

    def test_an_end_hook_still_gets_every_pushed_record(self, manager):
        run = f"large-hook-{uuid.uuid4().hex[:8]}"
        execution_id = _start(manager, {"run": run, "records": _records(RECORDS)}, pipeline=HOOKED)

        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats.get("error_message")
        assert stats["runtime_params"]["records"] == {"count": RECORDS}
        deadline = time.time() + 30
        hooked = _requests(run, "large_push_hook")
        while not hooked and time.time() < deadline:
            time.sleep(POLL_INTERVAL)
            hooked = _requests(run, "large_push_hook")
        assert [r["body"] for r in hooked] == [{"count": RECORDS, "ids": [0, 1, 2]}]

    def test_retried_jobs_still_know_the_batch_count(self, manager):
        """The first 3 jobs fail (the mock answers 503, the destination does not retry);
        /retry-failed re-runs them on a new dispatch loop, which reads the plan's batch
        count from the jobs table (the planner's copy is gone with its loop)."""
        run = f"large-retry-{uuid.uuid4().hex[:8]}"
        execution_id = _start(manager, {"run": run, "records": _records(RECORDS), "fail_first": 3})

        first = _wait(manager, execution_id)
        assert first["state"] == "failed" and first["jobs_failed"] == 3, first

        # Forced: a slow ClickHouse is no part of this test, and answers it with a 409.
        resp = manager.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
        assert resp.status_code == 200 and resp.json()["requeued"] == 3, resp.text
        stats = _wait(manager, execution_id)

        jobs = RECORDS // PER_JOB
        assert stats["state"] == "completed", stats.get("error_message")
        assert (stats["jobs_completed"], stats["jobs_failed"]) == (jobs, 0)
        delivered = [r["body"] for r in _requests(run) if r["status"] == 200]
        assert sorted(b["first"] for b in delivered) == list(range(0, RECORDS, PER_JOB))
        assert {b["total_batches"] for b in delivered} == {2}
