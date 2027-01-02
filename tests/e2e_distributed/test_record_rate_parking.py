"""Parking over Kafka and a pool of workers: a long rate-limited job does not keep a worker.

``dist_record_rate`` sends each record in its own request to the sink. A job whose records
take longer than ``RECORD_RATE_PARK_SECONDS`` (10 s on the distributed stack,
``scripts/e2e-distributed.override.yml``) at its record rate limit sends one slice, goes
back to the queue with its position, and any worker sends the next slice.

The case it was built for: 1000 records in one job at 1 record a minute. Before, the job
held a worker for about 17 hours; six of them held the whole pool, and every other run
waited behind them.
"""

import time
from collections import Counter
from typing import Any, Callable, Dict, List

import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_record_rate"
WORKERS = 6


def _job(manager: Manager, execution_id: str) -> Dict[str, Any]:
    (job,) = manager.jobs(execution_id)
    return job


def _parks(manager: Manager, execution_id: str) -> int:
    return int((_job(manager, execution_id)["stats"] or {}).get("record_rate_parks", 0))


class TestTheWorkersStayFree:
    def test_a_thousand_records_at_one_a_minute_on_every_worker_leaves_the_pool_free(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # One such run per worker: each job sends the bucket's one token, then waits in
        # the queue for the next (a minute away), not on a worker.
        limited = [
            manager.run(
                PIPELINE,
                params(run=f"{channel}-{i}", total=1000, per_job=1000),
                record_rate_limit=1,
            )
            for i in range(WORKERS)
        ]
        free_channel = f"{channel}-free"
        try:
            deadline = time.time() + 120
            while time.time() < deadline and not all(_parks(manager, e) for e in limited):
                time.sleep(0.5)
            assert all(_parks(manager, e) == 1 for e in limited), [
                _job(manager, e) for e in limited
            ]

            started = time.time()
            free = manager.run(
                PIPELINE, params(run=free_channel, total=60, per_job=10), record_rate_limit=0
            )
            stats = manager.wait(free, timeout=60)
            took = time.time() - started

            # Every worker was given a 17-hour job, and a free run still went through.
            assert stats["state"] == "completed", stats
            assert took < 30, f"the free run took {took:.0f}s"
            assert_exactly_once(sink, free_channel, range(1, 61))
            for i, execution in enumerate(limited):
                job = _job(manager, execution)
                assert job["state"] in ("pending", "dispatched"), job
                assert job["parked_sent"] == 1, job
                assert job["stats"]["records_left"] == 999, job["stats"]
                assert sink.ids(f"{channel}-{i}") == [1]
        finally:
            for execution in limited:
                manager.post(f"/executions/{execution}/cancel")
            for i in range(WORKERS):
                sink.reset(f"{channel}-{i}")
            sink.reset(free_channel)
        for execution in limited:
            assert (
                manager.wait(execution, states=("cancelled",), timeout=60)["state"] == "cancelled"
            )


class TestSlicesKeepTheRate:
    def test_a_long_job_moves_between_workers_and_keeps_its_rate(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # 60 records at 120/min (2 a second) in one job: slices of 20, parked twice.
        execution = manager.run(PIPELINE, params(total=60, per_job=60), record_rate_limit=120)

        stats = manager.wait(execution, timeout=180)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, range(1, 61))
        times = [b["at"] for b in sink.batches(channel)]
        # 1 token at the start, then 2 a second: 59 more take about 29.5 s.
        assert max(times) - min(times) >= 25, max(times) - min(times)
        job = _job(manager, execution)
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["stats"]["record_rate_tokens"] == 60
        assert job["processed_records"] == 60
        assert job["parked_sent"] is None
        # The run's totals count the whole job once, not its last slice.
        assert (stats["records_in"], stats["records_out"]) == (60, 60), stats
        # The step the first delivery ran stays on the row after the resumed ones.
        steps = [(s["name"], s["records_in"], s["records_out"]) for s in job["stats"]["steps"]]
        passed = [(name, 60, 60) for name in ("dist_record_rate_pass", "each_record")]
        assert steps == passed, job["stats"]
        assert stats["record_rate"]["parks"] == 2, stats["record_rate"]

    def test_a_job_of_large_records_resumes_at_its_position(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # 60 records of 10 KB in one job, parked twice: every resume reads the saved 600 KB.
        execution = manager.run(
            PIPELINE, params(total=60, per_job=60, pad=10_000), record_rate_limit=120
        )

        stats = manager.wait(execution, timeout=180)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, range(1, 61))
        job = _job(manager, execution)
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["processed_records"] == 60

    def test_a_transformation_that_grows_the_records_runs_as_each_slice_is_sent(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # 60 ids in one job, 300 KB each once transformed (18 MB), over any workers.
        execution = manager.run(
            PIPELINE, params(total=60, per_job=60, grow=300_000), record_rate_limit=120
        )

        stats = manager.wait(execution, timeout=180)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, range(1, 61))
        job = _job(manager, execution)
        assert job["stats"]["transformed_per_slice"] is True, job["stats"]
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["stats"]["records_input"] == job["stats"]["records_output"] == 60
        # Three deliveries, one entry a step: what they did added up.
        (step,) = [s for s in job["stats"]["steps"] if s["name"] == "dist_record_rate_grow"]
        assert (step["records_in"], step["records_out"]) == (60, 60), job["stats"]["steps"]

    def test_a_job_with_a_date_is_still_transformed_per_slice(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # Every step counts with the date: one that came back from the row as text would fail.
        execution = manager.run(
            PIPELINE,
            params(total=60, per_job=60, grow=10, day="2026-12-27"),
            record_rate_limit=120,
        )

        stats = manager.wait(execution, timeout=180)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, range(1, 61))
        job = _job(manager, execution)
        assert job["stats"]["transformed_per_slice"] is True, job["stats"]
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]


@pytest.mark.chaos
class TestChaos:
    # It counts what one kill sends twice: a kill of another test beside it adds its own.
    @pytest.mark.exclusive_manager
    def test_a_worker_killed_mid_slice_resends_that_slice_at_most(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        # One long job per worker, slices of 20 records (10 s at 2 a second): the kill
        # lands in some job's slice. The lease sweep sends that job again from its last
        # saved position, so at most the 20 records of that slice arrive twice.
        runs = [f"{channel}-{i}" for i in range(WORKERS)]
        executions = [
            manager.run(PIPELINE, params(run=run, total=60, per_job=60), record_rate_limit=120)
            for run in runs
        ]
        try:
            time.sleep(5)
            chaos.kill_worker()
            finished = [manager.wait(e, timeout=300) for e in executions]
            assert all(s["state"] == "completed" for s in finished), finished
            assert all(_job(manager, e)["stats"]["records_input"] == 60 for e in executions)
            twice: List[Any] = []
            for run in runs:
                counts = Counter(sink.ids(run))
                assert set(counts) == set(range(1, 61)), run  # nothing lost
                twice.extend(i for i, n in counts.items() if n > 1)
            assert len(twice) <= 20, twice
        finally:
            for run in runs:
                sink.reset(run)


def test_lift_wakes_a_parked_job_without_waiting_for_the_old_slot(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run(PIPELINE, params(total=5, per_job=5), record_rate_limit=1)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            jobs = manager.jobs(execution)
            if jobs and jobs[0]["state"] == "pending" and jobs[0]["parked_sent"] == 1:
                break
            time.sleep(0.25)
        else:
            pytest.fail("job did not park after the first record")
        assert sink.ids(channel) == [1]
        response = manager.http.patch(
            f"/executions/{execution}/rate-limit", json={"record_rate_limit": 0}
        )
        assert response.status_code == 200, response.text
        assert manager.wait(execution, timeout=25)["state"] == "completed"
        assert_exactly_once(sink, channel, range(1, 6))
    finally:
        if manager.stats(execution)["state"] == "running":
            manager.post(f"/executions/{execution}/cancel")
