"""E2E: a run sends its good records, sets the failed ones aside and runs only those again."""

import json
import os
import subprocess
import sys
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 90


class Run:
    """One execution of ``e2e_failed_records``, read and retried through the public API."""

    def __init__(self, manager: httpx.Client, api: httpx.Client) -> None:
        self.manager, self.api = manager, api
        self.marker = f"failed-{uuid.uuid4().hex[:10]}"
        self.id = ""

    def start(self, **params: Any) -> "Run":
        limit = {k: params.pop(k) for k in ("record_rate_limit",) if k in params}
        body = {
            "pipeline_name": "e2e_failed_records",
            "runtime_params": {"marker": self.marker, **params},
            **limit,
        }
        answer = self.manager.post("/run", json=body)
        assert answer.status_code == 202, answer.text
        self.id = answer.json()["execution_id"]
        return self

    @property
    def stats(self) -> Dict[str, Any]:
        return dict(self.api.get(f"/executions/{self.id}/stats").json())

    @property
    def jobs(self) -> List[Dict[str, Any]]:
        return list(self.manager.get(f"/executions/{self.id}/jobs").json())

    @property
    def failed(self) -> List[Dict[str, Any]]:
        answer = self.api.get(f"/executions/{self.id}/failed-records")
        assert answer.status_code == 200, answer.text
        return list(answer.json())

    @property
    def sent(self) -> List[int]:
        got = httpx.get(f"{MOCK_URL}/items/{self.marker}").json()["received"]
        return sorted(int(item["item_id"]) for item in got)

    def ended(self) -> Dict[str, Any]:
        deadline = time.time() + MAX_WAIT
        while time.time() < deadline:
            stats = self.stats
            if stats["state"] in ("completed", "failed"):
                return stats
            time.sleep(POLL_INTERVAL)
        raise TimeoutError(f"{self.id} did not finish in {MAX_WAIT}s")

    def fix(self) -> None:
        httpx.post(f"{MOCK_URL}/gaps/{self.marker}/fixed").raise_for_status()

    def retry(self) -> httpx.Response:
        return self.api.post(f"/executions/{self.id}/retry-failed-records")


@pytest.fixture
def run(check_reflow_manager) -> Iterator[Run]:
    with httpx.Client(base_url=MANAGER_URL, timeout=60) as manager:
        with httpx.Client(base_url=API_URL, timeout=60) as api:
            yield Run(manager, api)


def test_only_the_records_that_timed_out_run_again(run: Run):
    stats = run.start(bad=[2, 6]).ended()

    assert (stats["state"], stats["records_failed"]) == ("completed", 2), stats
    assert run.sent == [1, 3, 4, 5]
    waiting = {row["record_key"]: row for row in run.failed}
    assert set(waiting) == {"data.order_id 2", "data.order_id 6"}, run.failed
    row = waiting["data.order_id 6"]
    assert (row["transformation"], row["error_type"]) == ("e2e_fr_lookup", "TimeoutError")
    assert "timed out after 0.5s" in row["error_message"]
    assert row["retry_job_id"] is None and "record" not in row
    assert sorted(job["stats"]["records_failed"] for job in run.jobs) == [1, 1]

    run.fix()
    answer = run.retry()
    assert answer.status_code == 200, answer.text
    assert answer.json() == {"execution_id": run.id, "requeued": 2, "left": 0}

    stats = run.ended()
    assert (stats["state"], stats["records_failed"]) == ("completed", 0), stats
    assert (stats["total_jobs"], stats["records_in"], stats["records_out"]) == (4, 6, 6), stats
    assert run.sent == [1, 2, 3, 4, 5, 6]
    assert {row["retry_job_id"] for row in run.failed} < {job["job_id"] for job in run.jobs}
    assert run.retry().json() == {"execution_id": run.id, "requeued": 0, "left": 0}
    assert run.stats["state"] == "completed"


def test_a_job_whose_every_record_failed_is_a_failed_job(run: Run):
    stats = run.start(bad=[1, 2, 3]).ended()

    assert (stats["state"], stats["jobs_failed"], stats["records_failed"]) == ("failed", 1, 0)
    assert run.sent == [4, 5, 6]
    assert run.failed == []
    (failed,) = [job for job in run.jobs if job["state"] == "failed"]
    assert "data.order_id 1" in failed["error_message"], failed


@pytest.mark.parametrize("mode", ["keep", "batch"])
def test_a_job_sent_in_parts_keeps_the_ones_of_every_part(run: Run, mode: str):
    """14 records in one job at one a second: more than the 10 s after which a job parks."""
    run.start(mode=mode, bad=[2, 13], total=14, per_job=14, record_rate_limit=60)
    stats = run.ended()

    assert (stats["state"], stats["records_failed"]) == ("completed", 2), stats
    assert stats["record_rate"]["parks"] >= 1, stats
    good = [i for i in range(1, 15) if i not in (2, 13)]
    assert run.sent == good
    assert (stats["records_in"], stats["records_out"]) == (12, 12), stats

    run.fix()
    assert run.retry().json()["requeued"] == 2
    assert run.ended()["records_failed"] == 0
    assert run.sent == list(range(1, 15))


@pytest.mark.parametrize(
    "params, why",
    [
        ({"pad": 1_100_000}, "bytes, more than 1,048,576"),
        ({"mode": "rebuilt"}, "cannot keep it"),
    ],
)
def test_a_record_that_cannot_be_set_aside_fails_the_job(run: Run, params: Any, why: str):
    stats = run.start(bad=[2], **params).ended()

    assert (stats["state"], stats["records_failed"]) == ("failed", 0), stats
    assert run.sent == [4, 5, 6]
    (failed,) = [job for job in run.jobs if job["state"] == "failed"]
    assert "data.order_id 2" in failed["error_message"]
    assert why in failed["error_message"]


def test_a_run_that_is_paused_or_unknown_retries_nothing(run: Run):
    run.start(bad=[2], total=9, per_job=3, record_rate_limit=60)
    assert run.manager.post(f"/executions/{run.id}/pause").status_code == 200
    answer = run.retry()
    assert answer.status_code == 409, answer.text
    assert run.manager.post(f"/executions/{run.id}/cancel").status_code == 200

    run.id = "no-such-run"
    assert run.retry().status_code == 404
    assert run.api.get("/executions/no-such-run/failed-records").status_code == 404


def test_reflowfy_test_lists_them(run: Run):
    command = [sys.executable, "-m", "reflowfy.cli.main", "test", "e2e_failed_records"]
    params = ["-p", f"marker={run.marker}", "-p", "bad=[2]", "--no-input", "--dry-run"]
    env = {
        **os.environ,
        "PIPELINE_MODULE": "tests.e2e.test_pipelines",
        "MOCK_HTTP_URL": f"{MOCK_URL}/webhook",
    }

    shown = subprocess.run(command + params, capture_output=True, text=True, env=env, timeout=120)
    assert shown.returncode == 0, shown.stdout + shown.stderr
    assert "data.order_id 2" in shown.stdout, shown.stdout
    assert "failed and set aside" in shown.stdout

    told = subprocess.run(
        [*command, *params, "--json"], capture_output=True, text=True, env=env, timeout=120
    )
    report = json.loads(told.stdout)
    assert report["records_failed"] == 1, told.stdout
