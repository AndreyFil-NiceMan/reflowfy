"""A job rate so low that no token comes in time, on a running stack."""

import time
from typing import Any, Dict, Iterator

import httpx
import pytest

from reflowfy.reflow_manager.dispatcher import TOKEN_WAIT_SECONDS
from tests.e2e.conftest import REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60) as client:
        yield client


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any], **options: Any) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params, **options}
    answer = manager.post("/run", json=body)
    assert answer.status_code == 202, answer.text
    return str(answer.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    return dict(manager.get(f"/executions/{execution_id}/stats").json())


def _ended(manager: httpx.Client, execution_id: str, seconds: float = 60) -> Dict[str, Any]:
    deadline = time.monotonic() + seconds
    while (stats := _stats(manager, execution_id))["state"] not in TERMINAL:
        assert time.monotonic() < deadline, stats
        time.sleep(POLL_INTERVAL)
    return stats


def test_a_run_waits_past_the_token_wait_and_goes_on_once_its_rate_is_lifted(
    manager: httpx.Client,
) -> None:
    started = _start(manager, "e2e_rate_override", {}, rate_limit=1)
    try:
        time.sleep(TOKEN_WAIT_SECONDS + 3)  # the first wait ended with no token
        waiting = _stats(manager, started)
        assert waiting["state"] == "running" and waiting["jobs_completed"] < 5, waiting
        lifted = manager.patch(f"/executions/{started}/rate-limit", json={"rate_limit": 0})
        assert lifted.status_code == 200, lifted.text
        ended = _ended(manager, started, TOKEN_WAIT_SECONDS + 30)
        assert ended["state"] == "completed" and ended["jobs_completed"] == 5, ended
    finally:
        manager.post(f"/executions/{started}/cancel")
