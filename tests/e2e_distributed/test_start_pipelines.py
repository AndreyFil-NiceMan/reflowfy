"""start_pipeline / pipeline_destination over Kafka and a real worker pool.

A parent job's requests are saved with the job's completion; the manager's poller starts
them. The properties: every parent job starts its child exactly once (also when a worker is
killed mid-job or the manager restarts while children are being started), each child gets
the records its job sent and nothing else, and the parent's stats list its children.
"""

import time
from typing import Any, Callable, Dict, Iterator, List

import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]

TERMINAL = ("completed", "failed", "cancelled")


def ids(n: int) -> List[int]:
    return list(range(1, n + 1))


@pytest.fixture
def parent_channel(channel: str, sink: Sink) -> Iterator[str]:
    """Where the parent delivers its own records (``via`` call / fan_out)."""
    yield f"{channel}.parent"
    sink.reset(f"{channel}.parent")


def wait_children(
    manager: Manager, parent: str, runs: int, timeout: float = 600.0
) -> List[Dict[str, Any]]:
    """Wait until ``runs`` children were started and every one of them ended; their rows."""
    deadline = time.time() + timeout
    children: Dict[str, Any] = {}
    while time.time() < deadline:
        children = manager.stats(parent)["child_pipelines"]
        rows: List[Dict[str, Any]] = children["runs"]
        settled = sum(n for status, n in children["counts"].items() if status != "pending")
        if settled >= runs and all(row["state"] in TERMINAL for row in rows):
            return rows
        time.sleep(1.0)
    raise AssertionError(f"children of {parent} not settled after {timeout}s: {children}")


class TestDelivery:
    @pytest.mark.parametrize("via", ["destination", "call", "fan_out", "router_fan_out"])
    def test_every_parent_job_starts_one_child_with_its_records(
        self,
        manager: Manager,
        sink: Sink,
        channel: str,
        parent_channel: str,
        params: Params,
        via: str,
    ):
        parent = manager.run("dist_start_parent", params(total=200, per_job=20, via=via))

        stats = manager.wait(parent)
        assert stats["state"] == "completed" and stats["total_jobs"] == 10, stats
        rows = wait_children(manager, parent, runs=10)

        assert len(rows) == 10 and {r["status"] for r in rows} == {"started"}, rows
        assert {r["state"] for r in rows} == {"completed"}, rows
        assert sorted(r["records"] for r in rows) == [20] * 10
        assert {r["pipeline_name"] for r in rows} == {"dist_start_child"}
        # The parent's params are not passed on: only what the job asked for.
        assert all(set(r["params"]) == {"run", "sink_url", "slow_s"} for r in rows), rows
        assert_exactly_once(sink, channel, ids(200))
        if via != "destination":
            assert_exactly_once(sink, parent_channel, ids(200))
        if via == "router_fan_out":
            # Each job: odd and even ids are two destinations, and the child is a third.
            jobs = manager.jobs(parent)
            assert {j["stats"]["destinations"] for j in jobs} == {3}, jobs

        child = manager.stats(rows[0]["execution_id"])
        assert child["parent_execution_id"] == parent and child["depth"] == 1, child
        assert child["total_jobs"] == 2  # 20 records, records_per_job 10

    def test_a_job_calling_once_per_record_starts_one_merged_child(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """Twenty start_pipeline calls per job: the worker merges them into one run per job
        (only `reflowfy test` runs one per call, at the call)."""
        parent = manager.run("dist_start_parent", params(total=60, per_job=20, via="split_call"))

        stats = manager.wait(parent)
        assert stats["state"] == "completed" and stats["total_jobs"] == 3, stats
        rows = wait_children(manager, parent, runs=3)

        assert sorted(r["records"] for r in rows) == [20, 20, 20], rows
        assert {r["state"] for r in rows} == {"completed"}, rows
        assert_exactly_once(sink, channel, ids(60))

    def test_a_failed_parent_job_starts_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # In "call" mode the job asks for its child, then fails delivering its own records
        # (the sink is unreachable): the request is dropped with the job.
        parent = manager.run(
            "dist_start_parent",
            params(total=40, per_job=20, via="call", sink_url="http://no-such-sink.invalid:1"),
        )

        stats = manager.wait(parent, timeout=600)

        assert stats["state"] == "failed" and stats["jobs_failed"] == 2, stats
        assert stats["child_pipelines"]["counts"] == {}, stats["child_pipelines"]
        assert sink.ids(channel) == []


@pytest.mark.chaos
class TestChaos:
    def test_a_killed_worker_starts_each_child_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        parent = manager.run(
            "dist_start_parent",
            params(total=240, per_job=20, via="destination", slow_s=1.0, child_slow_s=0.5),
            rate_limit=600,
        )
        manager.wait_jobs(parent, at_least=4)

        chaos.kill_worker()

        assert manager.wait(parent, timeout=900)["state"] == "completed"
        rows = wait_children(manager, parent, runs=12, timeout=900)
        assert len(rows) == 12 and {r["state"] for r in rows} == {"completed"}, rows
        assert_exactly_once(sink, channel, ids(240))

    def test_a_restarted_manager_starts_each_child_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """Restart while children are being started. A child is one row and one execution
        id, so none starts twice. A child whose planning the restart cut short is failed by
        startup recovery, visibly; every other child delivers its records exactly once."""
        per_job, jobs = 10, 30
        parent = manager.run(
            "dist_start_parent",
            params(total=per_job * jobs, per_job=per_job, via="destination", child_channels=True),
            rate_limit=300,
        )
        try:
            manager.wait_jobs(parent, at_least=8)

            chaos.restart_manager()

            assert manager.wait(parent, timeout=900)["state"] == "completed"
            rows = wait_children(manager, parent, runs=jobs, timeout=900)

            assert len(rows) == jobs, rows
            assert len({r["execution_id"] for r in rows}) == jobs
            assert {r["status"] for r in rows} == {"started"}, rows
            for row in rows:
                child_run = row["params"]["run"]
                index = int(child_run.rsplit(".", 1)[1])
                expected = range(index * per_job + 1, (index + 1) * per_job + 1)
                if row["state"] == "completed":
                    assert_exactly_once(sink, child_run, expected)
                else:
                    child = manager.stats(row["execution_id"])
                    assert "stopped while planning" in (child.get("error_message") or ""), child
            # How many a restart cuts short is not bounded by the design: a poll marks every
            # child it claims (up to 100) started in one commit, then plans each on a thread,
            # so a restart right after a poll fails that poll's unfinished children (about
            # 2 s of them here; 6 of 30 seen on CI). Each is failed visibly (above); most of
            # the run must still complete, or recovery is failing more than it should.
            completed = sum(r["state"] == "completed" for r in rows)
            assert completed >= jobs // 2, (completed, rows)
        finally:
            for index in range(jobs):
                sink.reset(f"{channel}.{index}")
