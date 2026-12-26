"""Distributed E2E: jobs of several MB over Kafka, whose messages are at most 1 MiB.

Such a job used to be marked failed without ever being sent, and ``/retry-failed`` ended
the same way. Its message now refers to the job's row, which the worker reads. Pipelines:
``pipelines/dist_large_job_pipelines.py``.
"""

import json
from typing import Any, Callable, Dict, List

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]

PER_JOB = 50
CHARS = 100_000


def _records(jobs: int, small_jobs: int = 0) -> List[Dict[str, Any]]:
    """``jobs`` jobs of 5 MB, then ``small_jobs`` whose data still fits in the message."""
    large = jobs * PER_JOB
    total = large + small_jobs * PER_JOB
    return [{"id": i, "pad": "x" * (CHARS if i < large else 10)} for i in range(total)]


def test_large_and_small_jobs_of_a_run_arrive_exactly_once(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    records = _records(4, small_jobs=2)
    execution = manager.run("dist_large_job", params(records=records))
    stats = manager.wait(execution, timeout=120)

    assert stats["state"] == "completed", stats
    assert (stats["total_jobs"], stats["jobs_completed"]) == (6, 6)
    assert_exactly_once(sink, channel, [r["id"] for r in records])
    metas = [b["meta"] for b in sink.batches(channel)]
    assert sorted(m["chars"] for m in metas) == [PER_JOB * 10] * 2 + [PER_JOB * CHARS] * 4
    # Added when a job is sent, so not in the row the worker reads.
    assert {m["total_batches"] for m in metas} == {1}
    assert {m["pushed"] for m in metas} == {PER_JOB}
    jobs = manager.jobs(execution)
    assert sum(len(json.dumps(j["job_payload"])) > 4_000_000 for j in jobs) == 4
    assert {j["attempts"] for j in jobs} == {1}


def test_job_retry_sends_a_large_job_again(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    sink.rules(channel, fail_next=1)
    execution = manager.run("dist_large_job_retried", params(records=_records(1)))
    stats = manager.wait(execution, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(PER_JOB))
    assert [b["meta"]["retry_count"] for b in sink.batches(channel)] == [1]


def test_retry_failed_sends_a_large_job_again(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    sink.rules(channel, fail_next=1)
    execution = manager.run("dist_large_job", params(records=_records(1)))
    assert manager.wait(execution, timeout=120)["state"] == "failed"

    # Forced: a history not synced yet is a 409, and no part of this test.
    response = manager.post(f"/executions/{execution}/retry-failed", params={"force": "true"})
    assert response.status_code == 200 and response.json()["requeued"] == 1, response.text
    stats = manager.wait(execution, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(PER_JOB))
