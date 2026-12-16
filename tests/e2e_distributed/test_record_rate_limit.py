"""``record_rate_limit`` over Kafka and a pool of workers: one rate for all of them.

``dist_record_rate`` sends 240 records, one request each, at 1200 a minute (20 a second).
Every worker takes its tokens from the execution's one bucket, so the pool together keeps
the rate: over any window T at most ``rate·T + capacity + workers × lease`` records arrive.
With six workers that is ``20·T + 20 + 120``, so 240 records cannot all arrive in under
five seconds; six workers each at their own 20 a second would deliver them in two.
"""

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
