"""E2E: review 32, part D, on a running stack (local mode).

Pipelines: ``tests/e2e/test_pipelines/review32_d_pipelines.py``. They send to the mock
API's ``/gaps/{run}/{name}`` under per-test keys.

1. ``record_type`` a ``TypedRecord`` subclass with ``on_invalid_record = "fail"``: the
   order whose ``data`` breaks the type fails the job with ``RecordValidationError``
   naming the record and the field, and nothing is sent;
2. ``validate_steps`` checks a step's ``-> List[<TypedRecord subclass>]`` against the
   ``data`` it returns: a broken one fails the job with ``StepOutputError``; a correct one
   arrives;
3. a ``@transformation`` declared inside ``define_transformations`` runs (declared again
   before every step), and another function declared under its name fails the job naming
   both declarations, with nothing sent.

Class-definition and decoration-time refusals (a list ``output_type``, a function without
``runtime_params``, ``records_per_job``, a duplicate name across two modules, a cron that
never fires, ``@daily``) are in ``tests/e2e/cli/test_review32_d_cli.py``: a file with such
a declaration in ``tests/e2e/test_pipelines`` would be a load problem for the whole suite.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List, Tuple

import httpx
import pytest

from tests.e2e.conftest import REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
MODULE = "tests.e2e.test_pipelines.review32_d_pipelines"


@pytest.fixture(scope="module")
def manager(check_reflow_manager: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30) as client:
        yield client


def _run_key(name: str) -> str:
    return f"r32d-{name}-{uuid.uuid4().hex[:8]}"


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _one_job(
    manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str
) -> Tuple[str, Dict[str, Any]]:
    """Run a one-job pipeline; its execution id and job row, in ``state``."""
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    execution_id = str(resp.json()["execution_id"])
    deadline = time.time() + MAX_WAIT
    while True:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            break
        assert time.time() < deadline, f"{execution_id} did not finish in {MAX_WAIT}s"
        time.sleep(POLL_INTERVAL)
    assert stats["state"] == state, stats
    (job,) = manager.get(f"/executions/{execution_id}/jobs").json()
    assert job["state"] == state, job
    return execution_id, job


# ---------------------------------------------------------------------------
# 1. record_type a TypedRecord subclass, on_invalid_record="fail"
# ---------------------------------------------------------------------------


def test_a_typed_record_subclass_fails_the_job_on_a_wrong_data_type(
    manager: httpx.Client,
) -> None:
    run = _run_key("typed-fail")

    _, job = _one_job(manager, "e2e_r32d_typed_fail", {"run": run}, "failed")

    message = job["error_message"] or ""
    # A subclass checked nothing of data: the job completed and sent both orders.
    assert "record 2 of 2 does not match R32dTaxed: data.id: int_type" in message, job
    assert job["stats"]["error_type"] == "RecordValidationError", job["stats"]
    assert _gaps(run, "typed_fail") == []


# ---------------------------------------------------------------------------
# 2. validate_steps and a step returning a TypedRecord subclass
# ---------------------------------------------------------------------------


def test_validate_steps_fails_a_step_whose_subclass_return_breaks_its_data(
    manager: httpx.Client,
) -> None:
    run = _run_key("step-broken")

    _, job = _one_job(
        manager, "e2e_r32d_step_subclass", {"run": run, "scenario": "broken"}, "failed"
    )

    message = job["error_message"] or ""
    assert "Transformation 'e2e_r32d_tax' failed" in message, job
    assert "returned record 1 of 2 does not match R32dTaxed: data.id: int_type" in message, job
    assert job["stats"]["error_type"] == "StepOutputError", job["stats"]
    assert _gaps(run, "step_subclass") == []


def test_validate_steps_passes_a_step_whose_subclass_return_matches(
    manager: httpx.Client,
) -> None:
    run = _run_key("step-ok")

    _one_job(manager, "e2e_r32d_step_subclass", {"run": run}, "completed")

    sent = sorted((r["body"]["data"]["id"], r["body"]["tax"]) for r in _gaps(run, "step_subclass"))
    assert sent == [(1, 2.0), (2, 1.0)], sent


# ---------------------------------------------------------------------------
# 3. a transformation declared in the hook; another function under its name
# ---------------------------------------------------------------------------


def test_a_step_declared_in_the_hook_runs_and_another_function_under_its_name_fails_the_job(
    manager: httpx.Client,
) -> None:
    ok = _run_key("hook-ok")
    clash = _run_key("hook-clash")

    _one_job(manager, "e2e_r32d_hook_clash", {"run": ok}, "completed")
    _, job = _one_job(manager, "e2e_r32d_hook_clash", {"run": clash, "scenario": "clash"}, "failed")

    # The same declaration, made again before every step, registered again.
    assert sorted(r["body"]["value"] for r in _gaps(ok, "hook_clash")) == [3, 6]
    # Another function under that name is still refused, naming both declarations.
    message = job["error_message"] or ""
    assert (
        f"Transformation 'e2e_r32d_hook_step' is already registered by e2e_r32d_hook_step "
        f"(in {MODULE}). Cannot register e2e_r32d_other_step (in {MODULE})"
    ) in message, job
    assert job["stats"]["error_type"] == "ValueError", job["stats"]
    assert _gaps(clash, "hook_clash") == []
