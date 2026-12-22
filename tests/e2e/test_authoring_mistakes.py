"""E2E: a hook that forgot its ``return``, or a plain function as a step, on the services.

The job (or the plan, for ``define_source``) fails once, saying which hook and what to do,
and is counted under ``HookResultError``. The CLI's side: tests/e2e/cli/test_authoring_mistakes.py.
"""

import os
import re
import time
from typing import Any, Dict, Iterator

import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
PIPELINE = "e2e_hook_mistakes"


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=MANAGER_URL, timeout=30.0) as http:
        yield http


def _run(manager: httpx.Client, mistake: str) -> Dict[str, Any]:
    body = {"pipeline_name": PIPELINE, "runtime_params": {"mistake": mistake}}
    response = manager.post("/run", json=body)
    assert response.status_code == 202, response.text
    execution_id = response.json()["execution_id"]
    deadline = time.time() + 60
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            return {"execution_id": execution_id, **stats}
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish")


def _failed_metric(manager: httpx.Client) -> float:
    lines = re.findall(
        r"^reflowfy_jobs_failed_total\{(.*)\} (\S+)$", manager.get("/metrics").text, re.M
    )
    wanted = (f'pipeline="{PIPELINE}"', 'error_type="HookResultError"')
    return sum(float(value) for labels, value in lines if all(w in labels for w in wanted))


@pytest.mark.parametrize(
    ("mistake", "says"),
    [
        ("steps", "define_transformations returned None (did it forget `return`? return []"),
        ("plain_step", "define_transformations returned the plain function not_decorated"),
        ("destination", "define_destination returned None (did it forget `return`?)"),
    ],
)
def test_a_job_whose_hook_returned_nothing_usable_fails_saying_so(manager, mistake, says):
    before = _failed_metric(manager)

    run = _run(manager, mistake)

    assert (run["state"], run["jobs_failed"]) == ("failed", 1), run
    [job] = manager.get(f"/executions/{run['execution_id']}/jobs").json()
    assert says in job["error_message"], job
    assert job["stats"]["error_type"] == "HookResultError", job["stats"]
    assert _failed_metric(manager) == before + 1


def test_a_source_hook_that_returned_nothing_fails_the_plan(manager):
    run = _run(manager, "source")

    assert run["state"] == "failed", run
    assert "define_source returned None (did it forget `return`?)" in str(run["error_message"])


def test_the_same_pipeline_without_a_mistake_completes(manager):
    assert _run(manager, "none")["state"] == "completed"
