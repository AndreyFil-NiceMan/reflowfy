"""E2E: ``timeout=`` on a whole-batch step, and a step that blocks named in the job's row."""

import json
import os
import time
from typing import Any, Dict

import httpx
import pytest
from reflowfy import transformation
from reflowfy.cli.main import app
from tests.e2e.polling import POLL_INTERVAL
from typer.testing import CliRunner

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MAX_WAIT = 90


@pytest.fixture(scope="module")
def client(check_reflow_manager):
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


def _run(client: httpx.Client, mode: str) -> Dict[str, Any]:
    """The run's only job, once the run is over."""
    params = {"marker": f"timeout-{time.time_ns()}", "mode": mode}
    body = {"pipeline_name": "e2e_step_timeout", "runtime_params": params}
    resp = client.post("/run", json=body)
    assert resp.status_code == 202, resp.text
    execution_id = resp.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        state = client.get(f"/executions/{execution_id}/stats").json().get("state")
        if state in ("completed", "failed"):
            (job,) = client.get(f"/executions/{execution_id}/jobs").json()
            return job
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish in {MAX_WAIT}s")


def test_a_batch_step_past_its_timeout_fails_the_job(client):
    job = _run(client, "batch_late")

    assert job["state"] == "failed"
    assert "'e2e_late_batch' failed: TimeoutError: timed out after 0.3s" in job["error_message"]


def test_a_plain_def_with_a_timeout_is_refused_by_the_installed_package(client):
    with pytest.raises(TypeError, match="needs an `async def`"):
        transformation("e2e_timeout_plain_def", timeout=1)(lambda records, params: records)


def test_the_row_says_which_step_blocked_when_its_other_records_timed_out(client):
    job = _run(client, "blocks")

    assert job["state"] == "completed"
    (step,) = job["stats"]["steps"]
    assert step["skip_reasons"] == {"TimeoutError": 3}
    assert step["records_out"] == 1
    assert step["blocked_ms"] >= 1000


def test_a_job_dropped_by_a_step_that_blocked_still_says_so(client):
    job = _run(client, "drops")

    assert (job["state"], job["stats"]["skip_reason"]) == ("completed", "nothing to send")
    (step,) = job["stats"]["steps"]
    assert step["name"] == "e2e_blocking_drop"
    assert step["blocked_ms"] >= 1000


def _preview(mode: str) -> Dict[str, Any]:
    """The one job of ``reflowfy test --json``, which waits for a step in its own way."""
    args = ["test", "e2e_step_timeout", "--dry-run", "--no-input", "--json"]
    result = CliRunner().invoke(
        app,
        [*args, "-p", "marker=cli", "-p", f"mode={mode}"],
        env={"PIPELINE_MODULE": "tests.e2e.test_pipelines"},
    )
    return json.loads(result.stdout)


def test_reflowfy_test_ends_a_late_step_too(client):
    assert "timed out after 0.3s" in json.dumps(_preview("batch_late"))


def test_a_step_that_answers_its_own_timeout_keeps_its_records(client):
    job = _run(client, "falls_back")

    assert (job["state"], job["stats"]["records_output"]) == ("completed", 4)
    assert "timed out" not in json.dumps(_preview("falls_back"))
