"""``record_rate_limit`` over Kafka and a pool of workers: one rate for all of them.

``dist_record_rate`` sends 240 records, one request each, at 1200 a minute (20 a second).
Every worker takes its tokens from the execution's one bucket, so the pool together keeps
the rate: over any window T at most ``rate·T + capacity + workers × lease`` records arrive.
With six workers that is ``20·T + 20 + 120``, so 240 records cannot all arrive in under
five seconds; six workers each at their own 20 a second would deliver them in two.
"""

import time
from typing import Any, Callable, Dict, List

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_record_rate"
RATE_PER_SECOND = 20


def _busiest_second(times: List[float]) -> int:
    ordered = sorted(times)
    return max(sum(1 for t in ordered[i:] if t - start < 1.0) for i, start in enumerate(ordered))


class TestOneRateForThePool:
    def test_the_workers_share_the_rate_and_deliver_every_record_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=240, per_job=20))

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 1200
        assert (stats["total_jobs"], stats["jobs_completed"]) == (12, 12), stats
        assert_exactly_once(sink, channel, range(1, 241))
        times = [b["at"] for b in sink.batches(channel)]
        span = max(times) - min(times)
        assert span >= 4.5, f"240 records in {span:.1f}s: the workers did not share the rate"
        # rate + capacity + six workers' leases, at most, in any one second
        assert _busiest_second(times) <= RATE_PER_SECOND * 2 + 6 * RATE_PER_SECOND
        jobs = manager.jobs(execution)
        assert sum(j["stats"]["record_rate_tokens"] for j in jobs) == 240
        # One paced send per request: the per-record api_destination pays as it goes.
        assert all(
            j["stats"]["record_rate_sends"] == j["stats"]["record_rate_tokens"] for j in jobs
        ), jobs
        assert sum(j["stats"]["record_rate_wait_seconds"] for j in jobs) > 0

    def test_the_run_override_lifts_the_rate(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=120, per_job=20), record_rate_limit=0)

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] is None
        assert_exactly_once(sink, channel, range(1, 121))
        assert all("record_rate_limit" not in j["stats"] for j in manager.jobs(execution))


class TestTokensLeftByAJob:
    def test_a_workers_next_job_sends_from_what_the_last_one_left(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # 1000 a second: each worker leases up to 100 and a job sends 5, so a worker's next
        # job of the run mostly sends from what the one before left it.
        execution = manager.run(PIPELINE, params(total=120, per_job=5), record_rate_limit=60000)

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, range(1, 121))
        jobs = manager.jobs(execution)
        assert sum(j["stats"]["record_rate_tokens"] for j in jobs) == 120
        if "record_rate_preallocated" in jobs[0]["stats"]:
            # A scheduler reservation is consumed by exactly one job claim.
            assert all(j["stats"]["record_rate_carried"] == 0 for j in jobs)
            # Reservations expire before a delayed Kafka delivery can spend them.
            # Under concurrent E2E load every job may need a claim-fenced refill.
            # Each job must obtain its budget by at least one of the two paths.
            assert all(
                j["stats"]["record_rate_preallocated"] > 0 or j["stats"]["record_rate_refills"] > 0
                for j in jobs
            ), jobs
        else:
            assert sum(j["stats"]["record_rate_carried"] for j in jobs) > 0, jobs


class TestChangingTheRateMidRun:
    def test_raising_the_rate_mid_run_reaches_every_worker(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # 240 records at 20 a second: 10 s or more. Raised to 200 a second once 40 arrived.
        execution = manager.run(PIPELINE, params(total=240, per_job=20))
        deadline = time.time() + 120
        while time.time() < deadline and len(sink.ids(channel)) < 40:
            time.sleep(0.2)

        response = manager.http.patch(
            f"/executions/{execution}/rate-limit", json={"record_rate_limit": 12000}
        )
        assert response.status_code == 200, response.text
        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 12000 and stats["rate_limit_changed_at"]
        assert_exactly_once(sink, channel, range(1, 241))
        jobs = manager.jobs(execution)
        assert sum(j["stats"]["record_rate_tokens"] for j in jobs) == 240
        # Not the wall clock: the workers are shared with the suite's other tests, so when
        # the last record lands says more about their queue than about this run's rate.
        # Each job keeps the rate it read when it started and how long the pacer held it:
        # the jobs that started after the change read the new rate and were not held.
        raised = [j for j in jobs if j["stats"].get("record_rate_limit") == 12000]
        assert raised, [j["stats"].get("record_rate_limit") for j in jobs]
        waits = [j["stats"]["record_rate_wait_seconds"] for j in raised]
        # 20 records at 200 a second: well under a second, against 1 s or more at 20.
        assert max(waits) < 1.5, waits

    def test_a_limit_put_on_a_run_without_one_paces_the_queued_jobs(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # No record limit, but a job rate of 120 a minute queues the jobs out over 6 s;
        # the record limit set right after /run reaches the jobs planned and queued without it.
        execution = manager.run(
            PIPELINE, params(total=240, per_job=20), record_rate_limit=0, rate_limit=120
        )
        response = manager.http.patch(
            f"/executions/{execution}/rate-limit", json={"record_rate_limit": 1200}
        )
        assert response.status_code == 200, response.text
        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, range(1, 241))
        jobs = manager.jobs(execution)
        # Jobs that start before the limit arrives (dispatch starts with /run), or within
        # the second a worker keeps the rate it read, send unpaced: at 2 jobs a second, a
        # few. Every later one, planned without a limit, read the run's bucket and paid.
        paced = [j for j in jobs if j["stats"].get("record_rate_limit") == 1200]
        assert len(paced) >= len(jobs) - 4, jobs
        assert all(j["stats"]["record_rate_tokens"] == 20 for j in paced), paced


def _most_at_once(jobs: List[Dict[str, Any]], skew: float = 0.05) -> int:
    """The most jobs whose [start_time, end_time] overlap (as the workers stamped them).

    A job ends (end_time) before its row says so, and the manager sends the next one only
    then, so the overlap is at most what the manager keeps in flight. ``skew`` allows for
    the workers' clocks.
    """
    edges = sorted(
        [(j["stats"]["start_time"] + skew, 1) for j in jobs]
        + [(j["stats"]["end_time"] - skew, -1) for j in jobs]
    )
    most = now = 0
    for _, step in edges:
        now += step
        most = max(most, now)
    return most


class TestOtherRunsAreNotStarved:
    def test_a_limited_run_keeps_a_few_jobs_in_flight_and_a_free_run_passes_it(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        # 240 records at 1200/min in 12 jobs: 12 s or more. Its jobs wait for tokens inside
        # the workers, so it keeps few in flight: 2 until a job has finished (1200/min is
        # under one job's 6000/min), then 5 s of its rate in jobs of that size (20 a second
        # x 5 s / 20 records = 5). It used to send all 12 at once and hold six workers asleep
        # while other runs' jobs queued behind them.
        limited = manager.run(PIPELINE, params(total=240, per_job=20))
        free_channel = f"{channel}-free"
        try:
            free = manager.run(
                PIPELINE, params(run=free_channel, total=60, per_job=20), record_rate_limit=0
            )
            in_flight: List[int] = []
            free_stats: Dict[str, Any] = {}
            deadline = time.time() + 120
            while time.time() < deadline:
                jobs = manager.jobs(limited)
                in_flight.append(sum(j["state"] in ("dispatched", "running") for j in jobs))
                free_stats = manager.stats(free)
                if free_stats["state"] in ("completed", "failed", "cancelled"):
                    break
                time.sleep(0.2)

            # The free run went through the workers the limited one left alone.
            assert free_stats["state"] == "completed", free_stats
            assert manager.stats(limited)["state"] == "running"
            assert_exactly_once(sink, free_channel, range(1, 61))
            stats = manager.wait(limited)
        finally:
            sink.reset(free_channel)

        assert stats["state"] == "completed", stats
        assert max(in_flight) <= 5, in_flight
        busy = [n for n in in_flight if n]
        assert busy and busy[0] <= 2, in_flight  # before any job finished
        assert _most_at_once(manager.jobs(limited)) <= 5
        assert_exactly_once(sink, channel, range(1, 241))
        assert stats["record_rate"]["jobs_limited"] == 12, stats["record_rate"]
        assert stats["record_rate"]["records"] == 240, stats["record_rate"]
        assert stats["record_rate"]["jobs_stopped"] == 0, stats["record_rate"]


class TestTokensPerDestination:
    def test_a_fan_out_pays_a_token_per_destination_on_the_workers(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """The workers count tokens with ``tokens_for`` (shared with ``reflowfy test``): a
        record sent to two destinations costs two, so 60 records at 1200 a minute (20
        tokens a second) take 120 tokens and about six seconds, not three."""
        second = f"{channel}-b"
        sink.reset(second)
        try:
            execution = manager.run(
                "dist_rr_bench",
                params(total=60, per_job=20, shape="fan_out"),
                record_rate_limit=1200,
            )

            stats = manager.wait(execution)

            assert stats["state"] == "completed", stats
            assert_exactly_once(sink, channel, range(1, 61))
            assert_exactly_once(sink, second, range(1, 61))
            jobs = manager.jobs(execution)
            assert sum(j["stats"]["record_rate_tokens"] for j in jobs) == 120
            times = [b["at"] for c in (channel, second) for b in sink.batches(c)]
            # 120 tokens at 20 a second, less the bucket (20) and six workers' leases.
            assert max(times) - min(times) >= 2.0, max(times) - min(times)
        finally:
            sink.reset(second)
