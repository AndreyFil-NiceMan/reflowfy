"""Behaviour that the untangling of the framework fixed on its way, over Kafka and workers.

The pipelines are the local-mode suite's (``tests/e2e/test_pipelines/untangle_pipelines.py``);
they write to the e2e stack's mock webhook server, not to the sink.
"""

import math
import time
import uuid
from typing import Any, Dict, Iterator

import httpx
import pytest

from tests.e2e.clickhouse_history import wait_until_copied
from tests.e2e.conftest import ELASTICSEARCH_URL, MOCK_HTTP_URL
from tests.e2e_distributed.helpers import API_URL, Manager


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


@pytest.mark.parametrize("kind", ["elastic", "mock"])
def test_the_workers_run_every_job_of_a_projects_own_subclass_of_a_source(
    manager: Manager, kind: str
) -> None:
    execution_id = manager.run("e2e_untangle_sources", {"kind": kind})
    stats = manager.wait(execution_id)
    assert stats["state"] == "completed", stats
    if kind == "elastic":
        count = httpx.get(f"{ELASTICSEARCH_URL}/e2e-test-events/_count", timeout=10).json()["count"]
        expected = (math.ceil(count / 100), count)
    else:
        expected = (3, 25)
    assert (stats["total_jobs"], stats["records_in"]) == expected, stats


def test_a_job_parked_between_workers_keeps_the_optional_destination_it_lost(
    manager: Manager,
) -> None:
    """The slices of a parked job can be sent by different workers: what the first one lost
    is told by the row alone."""
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    execution_id = manager.run("e2e_untangle_parked", {"run": run})
    stats = manager.wait(execution_id)
    assert stats["state"] == "completed", stats

    [job] = manager.jobs(execution_id)
    assert job["stats"]["record_rate_parks"] >= 1, job["stats"]
    assert job["stats"]["destinations_failed_optional"] == 1, job["stats"]
    base = MOCK_HTTP_URL.removesuffix("/webhook")
    got = httpx.get(f"{base}/items/{run}", timeout=10).json()["received"]
    assert sorted(int(r["item_id"]) for r in got) == list(range(1, 15))  # once each


def test_a_drop_without_a_reason_and_a_failed_hook_are_told_as_they_ended(
    manager: Manager, api: httpx.Client
) -> None:
    execution_id = manager.run("e2e_untangle_ends", {})
    stats: Dict[str, Any] = manager.wait(execution_id)
    assert stats["state"] == "completed", stats
    [job] = manager.jobs(execution_id)
    assert job["stats"]["skip_reason"] == "no reason given", job["stats"]

    wait_until_copied([execution_id])
    wait_until_copied([job["job_id"]], "job_outcomes", "job_id")
    [attempt] = api.get(f"/analytics/jobs/{job['job_id']}").json()["attempts"]
    assert attempt["outcome"] == "skipped", attempt

    deadline = time.time() + 60
    while not stats["hooks_finished_at"] and time.time() < deadline:
        time.sleep(0.5)
        stats = manager.stats(execution_id)
    for error in (stats["hook_error"], stats["hooks"]["error"]):
        assert "postgresql://hooks:***@db.invalid/x" in error and "hunter2" not in error
