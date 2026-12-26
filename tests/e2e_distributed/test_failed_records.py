"""Distributed E2E: ``on_error="keep"`` over Kafka and a pool of workers.

Pipeline: ``pipelines/dist_failed_records_pipelines.py``.
"""

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List

import pytest

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]


def _failed(manager: Manager, execution: str) -> List[Dict[str, Any]]:
    return list(manager.http.get(f"/executions/{execution}/failed-records").json())


def test_only_the_failed_records_run_again_whoever_asks(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    """Three failed records in two jobs of six, and two people press the button at once."""
    execution = manager.run("dist_failed_records", params(bad=[3, 7, 45]))
    stats = manager.wait(execution, timeout=90)

    assert (stats["state"], stats["jobs_failed"]) == ("completed", 0), stats
    assert stats["records_failed"] == 3
    assert_exactly_once(sink, channel, [i for i in range(1, 61) if i not in (3, 7, 45)])
    assert sorted(row["record_key"] for row in _failed(manager, execution)) == [
        "id 3",
        "id 45",
        "id 7",
    ]

    sink.flag(channel, "fixed")
    path = f"/executions/{execution}/retry-failed-records"
    with ThreadPoolExecutor(2) as pool:
        answers = [a.json() for a in pool.map(manager.post, [path, path])]
    assert sorted(answer["requeued"] for answer in answers) == [0, 3], answers

    stats = manager.wait(execution, timeout=90)
    assert (stats["records_failed"], stats["total_jobs"]) == (0, 8), stats
    assert (stats["records_in"], stats["records_out"]) == (60, 60), stats
    assert_exactly_once(sink, channel, range(1, 61))


@pytest.mark.parametrize("batch", [False, True])
def test_a_job_that_moves_between_workers_keeps_its_failed_records(
    manager: Manager, sink: Sink, channel: str, params: Params, batch: bool
):
    """One job sent in parts: whichever worker sends the next part, each is kept once."""
    execution = manager.run(
        "dist_failed_records",
        params(bad=[2, 23], total=24, per_job=24, batch=batch),
        record_rate_limit=60,
    )
    stats = manager.wait(execution, timeout=120)

    assert (stats["state"], stats["records_failed"]) == ("completed", 2), stats
    assert stats["record_rate"]["parks"] >= 1, stats
    good = [i for i in range(1, 25) if i not in (2, 23)]
    assert_exactly_once(sink, channel, good)

    sink.flag(channel, "fixed")
    assert manager.post(f"/executions/{execution}/retry-failed-records").json()["requeued"] == 2
    assert manager.wait(execution, timeout=60)["records_failed"] == 0
    assert_exactly_once(sink, channel, range(1, 25))
