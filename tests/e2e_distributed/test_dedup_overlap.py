"""Overlapping runs of one pipeline over Kafka and several workers, enable_duplicate_records=False.

``dist_abstract`` with a declared dedup identity, so two runs of a channel carry the same
records to the same place. The sink holds and refuses the first requests.
"""

import time
from typing import Any, Callable, Dict

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

PIPELINE = "dist_abstract"
Params = Callable[..., Dict[str, Any]]


def ids(n: int) -> range:
    return range(1, n + 1)


def _wait_until_running(manager: Manager, execution: str) -> None:
    deadline = time.time() + 60
    while time.time() < deadline:
        if any(j["state"] == "running" for j in manager.jobs(execution)):
            return
        time.sleep(0.2)
    raise AssertionError("no job of the run started within 60 s")


def test_the_overlapping_run_sends_what_the_failed_one_did_not(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    """Kafka may queue the second job behind the first, on the same worker: then it starts only
    once the first ended, and has nothing to wait for. Every try must deliver each record once,
    and one whose jobs did overlap must have waited; it goes on until one did."""
    for attempt in range(6):
        if _overlap(manager, sink, f"{channel}-{attempt}", params):
            return
    raise AssertionError("Kafka queued the second run behind the first on every try")


def _overlap(manager: Manager, sink: Sink, target: str, params: Params) -> bool:
    """One try; whether the second run's job started while the first's was still sending."""
    try:
        sink.rules(target, delay_s=6, fail_next=1, fail_status=400)
        same = params(run=target, total=100, per_job=100, stable_identity=True)
        first = manager.run(PIPELINE, same, enable_duplicate_records=False)
        _wait_until_running(manager, first)
        time.sleep(1.5)  # it has claimed its records and waits for the sink's answer
        second = manager.run(PIPELINE, same, enable_duplicate_records=False)

        assert manager.wait(first)["state"] == "failed"
        stats = manager.wait(second)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, target, ids(100))
    finally:
        sink.reset(target)
    (failed,), (sent,) = manager.jobs(first), manager.jobs(second)
    assert sent["stats"]["records_deduplicated"] == 0
    if sent["stats"].get("dedup_waits", 0) >= 1:
        return True
    assert sent["stats"]["start_time"] >= failed["stats"]["end_time"], (failed, sent)
    return False


def test_many_runs_at_once_send_each_record_once_though_some_fail(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    """Six runs of the same 1000 records race for the same claims; five requests are refused,
    so five jobs fail after they claimed. Whoever is left sends their records."""
    sink.rules(channel, delay_s=0.3, fail_next=5, fail_status=400)
    same = params(total=1000, per_job=100, stable_identity=True)
    runs = [manager.run(PIPELINE, same, enable_duplicate_records=False) for _ in range(6)]

    ends = [manager.wait(run) for run in runs]
    assert sum(s["jobs_failed"] for s in ends) == 5, ends
    assert all(s["state"] == ("failed" if s["jobs_failed"] else "completed") for s in ends)
    assert_exactly_once(sink, channel, ids(1000))
