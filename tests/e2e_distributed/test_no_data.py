"""An execution whose source has no data, over Kafka and real workers.

``dist_no_data`` (pipelines/dist_no_data_pipelines.py) plans no job, or jobs that fetch
nothing, or (for contrast) jobs one of which carries a record. An empty run ends
``completed`` with ``no_data: true`` and is counted by the manager as
``reflowfy_executions_no_data_total{reason=...}``; nothing reaches the sink. A run that
fetched a record is an ordinary success, ``no_data: false``. The ``ExecutionSummary``
that ``on_execution_complete`` gets carries the flag too (posted to ``<channel>-hook``).
"""

import os
import re
import time
from typing import Any, Dict

import httpx

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

PIPELINE = "dist_no_data"
API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")


def _no_data_metric(manager: Manager, reason: str) -> float:
    pattern = re.compile(
        r'reflowfy_executions_no_data_total\{[^}]*pipeline="dist_no_data"[^}]*'
        rf'reason="{reason}"[^}}]*\}}\s+([0-9.e+]+)'
    )
    match = pattern.search(manager.http.get("/metrics").text)
    return float(match.group(1)) if match else 0.0


def _hook_summary(sink: Sink, channel: str, timeout: float = 60) -> Dict[str, Any]:
    """The ExecutionSummary the end hook posted (it fires after the commit)."""
    deadline = time.time() + timeout
    while not sink.ids(f"{channel}-hook") and time.time() < deadline:
        time.sleep(0.5)
    try:
        assert sink.ids(f"{channel}-hook") == ["complete"]
        summary: Dict[str, Any] = sink.batches(f"{channel}-hook")[0]["meta"]["summary"]
        return summary
    finally:
        sink.reset(f"{channel}-hook")


def test_a_source_that_plans_no_job_completes_with_no_data_and_dispatches_nothing(
    manager: Manager, sink: Sink, params: Any, channel: str
) -> None:
    before = _no_data_metric(manager, "no_jobs")

    execution_id = manager.run(PIPELINE, params(scenario="no_jobs"))
    stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=60)

    assert stats["state"] == "completed", stats
    assert stats["no_data"] is True
    assert stats["total_jobs"] == 0 and stats["jobs_dispatched"] == 0
    assert manager.jobs(execution_id) == []
    assert sink.ids(channel) == []
    assert _no_data_metric(manager, "no_jobs") == before + 1
    assert _hook_summary(sink, channel)["no_data"] is True


def test_jobs_that_fetch_no_record_on_the_workers_complete_with_no_data(
    manager: Manager, sink: Sink, params: Any, channel: str
) -> None:
    before = _no_data_metric(manager, "no_records")

    execution_id = manager.run(PIPELINE, params(scenario="no_records", jobs=4))
    stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=120)

    assert stats["state"] == "completed", stats
    assert stats["no_data"] is True
    assert stats["total_jobs"] == 4 and stats["jobs_completed"] == 4
    assert sink.ids(channel) == []
    assert _no_data_metric(manager, "no_records") == before + 1
    assert _hook_summary(sink, channel)["no_data"] is True
    # Read through the public API too: its status route carries the flag.
    status = httpx.get(f"{API_URL}/executions/{execution_id}/status", timeout=30).json()
    assert (status["state"], status["no_data"]) == ("completed", True)


def test_a_run_where_one_worker_job_fetched_a_record_is_not_marked_no_data(
    manager: Manager, sink: Sink, params: Any, channel: str
) -> None:
    execution_id = manager.run(PIPELINE, params(scenario="with_data", jobs=3))
    stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=120)

    assert stats["state"] == "completed", stats
    assert stats["no_data"] is False
    assert_exactly_once(sink, channel, [1])
    assert _hook_summary(sink, channel)["no_data"] is False
