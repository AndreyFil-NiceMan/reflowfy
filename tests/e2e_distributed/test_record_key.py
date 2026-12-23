"""Distributed E2E: a push pipeline that fetches by the key of the records sent to it.

Pipelines: ``pipelines/dist_record_key_pipelines.py``.
"""

import time
from typing import Any, Callable, Dict, List

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]


def _children(manager: Manager, parent: str, runs: int) -> List[Dict[str, Any]]:
    deadline = time.time() + 300
    rows: List[Dict[str, Any]] = []
    while time.time() < deadline:
        rows = manager.stats(parent)["child_pipelines"]["runs"]
        if len(rows) == runs and all(r["state"] in ("completed", "failed") for r in rows):
            return rows
        time.sleep(1.0)
    raise AssertionError(f"children of {parent} not settled: {rows}")


def test_every_worker_fetches_by_the_key_of_the_records_it_was_sent(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    parent = manager.run("dist_key_parent", params(total=60, per_job=20))
    assert manager.wait(parent)["state"] == "completed"

    children = _children(manager, parent, runs=3)

    assert {c["state"] for c in children} == {"completed"}, children
    assert_exactly_once(sink, channel, list(range(1, 61)))
    # One call per record, each for a plain id; the keys travelled with their job.
    assert sink.api_stats(channel)["calls"] == 60
    keys = [batch["meta"]["pushed_keys"] for batch in sink.batches(channel)]
    assert len(keys) == 9 and sorted(k for share in keys for k in share) == list(range(1, 61))


def test_records_without_the_key_fail_the_job_that_sends_them(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    parent = manager.run("dist_key_parent", params(total=20, per_job=20, field="user"))

    stats = manager.wait(parent)

    assert stats["state"] == "failed" and stats["child_pipelines"]["counts"] == {}, stats
    assert "record 1 of 20: its record_key 'data.id' is missing" in str(manager.errors(parent))
    assert sink.ids(channel) == []
