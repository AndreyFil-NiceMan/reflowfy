"""E2E: jobs of several MB, larger than a Kafka message may be.

Local mode hands a job over in the manager's process, so this checks that such a run is
planned, saved, sent and retried whole; ``tests/e2e_distributed/test_large_job_messages.py``
runs the same push over Kafka, where the message only refers to the job's row. Pipeline:
``test_pipelines/large_job_pipeline.py``.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
PER_JOB = 50
CHARS = 100_000


@pytest.fixture(scope="module")
def manager(check_reflow_manager: Any, check_mock_http: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=MANAGER_URL, timeout=60) as client:
        yield client


def _start(manager: httpx.Client, run: str, **params: Any) -> str:
    """Two jobs of 5 MB."""
    records = [{"id": i, "pad": "x" * CHARS} for i in range(2 * PER_JOB)]
    body = {
        "pipeline_name": "e2e_large_job",
        "runtime_params": {"run": run, "records": records, **params},
    }
    response = manager.post("/run", json=body)
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + 120
    while time.time() < deadline:
        stats: Dict[str, Any] = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish")


def _delivered(run: str) -> List[Dict[str, Any]]:
    requests = httpx.get(f"{MOCK_URL}/gaps/{run}/large_job", timeout=30).json()["requests"]
    return [r["body"] for r in requests if r["status"] == 200]


def _assert_whole(bodies: List[Dict[str, Any]]) -> None:
    assert sorted(i for b in bodies for i in b["ids"]) == list(range(2 * PER_JOB))
    assert [b["chars"] for b in bodies] == [PER_JOB * CHARS] * 2
    assert {b["total_batches"] for b in bodies} == {1}


def test_jobs_of_several_mb_arrive_whole_and_once(manager: httpx.Client) -> None:
    run = f"large-job-{uuid.uuid4().hex[:8]}"
    stats = _wait(manager, _start(manager, run))
    assert stats["state"] == "completed", stats.get("error_message")
    assert (stats["total_jobs"], stats["jobs_completed"]) == (2, 2)
    _assert_whole(_delivered(run))


def test_a_failed_job_of_several_mb_can_be_retried(manager: httpx.Client) -> None:
    run = f"large-job-retry-{uuid.uuid4().hex[:8]}"
    execution_id = _start(manager, run, fail_first=1)
    first = _wait(manager, execution_id)
    assert (first["state"], first["jobs_failed"]) == ("failed", 1), first

    # Forced: a slow ClickHouse is no part of this test, and answers it with a 409.
    response = manager.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
    assert response.status_code == 200 and response.json()["requeued"] == 1, response.text
    stats = _wait(manager, execution_id)
    assert stats["state"] == "completed", stats.get("error_message")
    _assert_whole(_delivered(run))
