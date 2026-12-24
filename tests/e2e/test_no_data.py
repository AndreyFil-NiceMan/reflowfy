"""E2E: an execution whose source has no data stops and says so.

``e2e_no_data`` (test_pipelines/no_data_pipeline.py) either plans no job (``no_jobs``) or
plans jobs that fetch nothing (``no_records``). Either way the execution ends
``completed`` with ``no_data: true`` in its stats, and the manager counts it as
``reflowfy_executions_no_data_total{reason=...}``, so an empty run is not mistaken
for an ordinary success. The ``ExecutionSummary`` that ``on_execution_complete`` gets
carries the flag too (the pipeline posts it to the mock server).
"""

import os
import re
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 60


@pytest.fixture(scope="module")
def client() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30.0) as http:
        yield http


def _no_data_metric(client: httpx.Client, reason: str) -> float:
    pattern = re.compile(
        r'reflowfy_executions_no_data_total\{[^}]*pipeline="e2e_no_data"[^}]*'
        rf'reason="{reason}"[^}}]*\}}\s+([0-9.e+]+)'
    )
    match = pattern.search(client.get("/metrics").text)
    return float(match.group(1)) if match else 0.0


def _no_data_metric_after(client: httpx.Client, reason: str, before: float) -> float:
    """The count once it moved. The manager counts a run after it saved its end, on a thread
    of its own: neither the state nor the hook's call waits for it."""
    deadline = time.time() + MAX_WAIT
    while (now := _no_data_metric(client, reason)) == before and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
    return now


def _run_and_wait(client: httpx.Client, mode: str) -> Dict[str, Any]:
    """Run ``mode`` to its end; the stats, plus the summary its end hook got (``summary``)."""
    run = f"nodata-{uuid.uuid4().hex[:8]}"
    resp = client.post(
        "/run",
        json={"pipeline_name": "e2e_no_data", "runtime_params": {"scenario": mode, "run": run}},
    )
    assert resp.status_code == 202, resp.text
    execution_id = resp.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        stats: Dict[str, Any] = client.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            stats["summary"] = _hook_summary(run, deadline)
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish in {MAX_WAIT}s")


def _hook_summary(run: str, deadline: float) -> Dict[str, Any]:
    """The ExecutionSummary on_execution_complete posted (it fires after the commit)."""
    while True:
        url = f"{MOCK_URL}/gaps/{run}/hook_complete"
        got: List[Dict[str, Any]] = httpx.get(url, timeout=10).json()["requests"]
        if got or time.time() > deadline:
            assert len(got) == 1, got
            return got[0]["body"]
        time.sleep(POLL_INTERVAL)


def test_a_source_that_plans_no_job_completes_with_no_data(client):
    before = _no_data_metric(client, "no_jobs")

    stats = _run_and_wait(client, "no_jobs")

    assert stats["state"] == "completed"
    assert stats["no_data"] is True
    assert stats["total_jobs"] == 0 and stats["jobs_dispatched"] == 0
    assert _no_data_metric_after(client, "no_jobs", before) == before + 1
    # The end hook's summary says so.
    assert (stats["summary"]["state"], stats["summary"]["no_data"]) == ("completed", True)
    # The public API's status route says so too.
    status = httpx.get(f"{API_URL}/executions/{stats['execution_id']}/status", timeout=30).json()
    assert (status["state"], status["no_data"]) == ("completed", True)


def test_jobs_that_fetch_no_record_complete_with_no_data(client):
    before = _no_data_metric(client, "no_records")

    stats = _run_and_wait(client, "no_records")

    assert stats["state"] == "completed"
    assert stats["no_data"] is True
    assert stats["total_jobs"] == 2 and stats["jobs_completed"] == 2
    assert _no_data_metric_after(client, "no_records", before) == before + 1
    assert stats["summary"]["no_data"] is True


def test_a_run_where_one_job_fetched_a_record_is_not_marked_no_data(client):
    before = {r: _no_data_metric(client, r) for r in ("no_jobs", "no_records")}

    stats = _run_and_wait(client, "with_data")

    assert stats["state"] == "completed"
    assert stats["no_data"] is False
    assert stats["total_jobs"] == 2
    assert stats["summary"]["no_data"] is False
    assert {r: _no_data_metric(client, r) for r in before} == before
