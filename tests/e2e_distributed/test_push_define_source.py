"""Distributed E2E: a push pipeline that fetches by the id in the records sent to it.

Pipelines: ``pipelines/dist_push_define_source_pipelines.py``.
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


def test_every_worker_fetches_by_the_ids_of_the_records_it_was_sent(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    parent = manager.run("dist_key_parent", params(total=60, per_job=20))
    assert manager.wait(parent)["state"] == "completed"

    children = _children(manager, parent, runs=3)

    assert {c["state"] for c in children} == {"completed"}, children
    assert_exactly_once(sink, channel, list(range(1, 61)))
    # One call per record, each for a plain id; the records travelled with their job.
    assert sink.api_stats(channel)["calls"] == 60
    keys = [batch["meta"]["pushed"] for batch in sink.batches(channel)]
    assert len(keys) == 9 and sorted(k for share in keys for k in share) == list(range(1, 61))


def test_records_without_the_id_fail_the_run_that_reads_it(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    parent = manager.run("dist_key_parent", params(total=20, per_job=20, field="user"))
    assert manager.wait(parent)["state"] == "completed"

    (child,) = _children(manager, parent, runs=1)

    assert child["state"] == "failed", child
    assert "KeyError" in str(manager.stats(child["execution_id"])), child
    assert sink.ids(channel) == []
