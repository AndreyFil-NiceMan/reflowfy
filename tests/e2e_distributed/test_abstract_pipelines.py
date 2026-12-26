"""AbstractPipeline over Kafka and a real worker pool.

Every test names the property it protects. Delivery is checked from outside, on the sink's
ledger, so "it completed" is never taken as proof that the data arrived.
"""

import os
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict

import httpx
import pytest

from tests.e2e.api_starts import startup_events
from tests.e2e_distributed.helpers import (
    Manager,
    Sink,
    assert_exactly_once,
    job_states,
    jobs_started,
    wait_until_nothing_in_flight,
    wait_until_sent,
)

# The API restart test (TestChaos). Its command is optional like the other chaos commands:
# unset, the test is skipped by Chaos._run. The budget is the seconds the API may take to
# serve again once the command returns (a container restart; a new pod needs more).
API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8000")
RESTART_API_CMD = os.getenv("E2E_DIST_RESTART_API_CMD", "")
API_RESTART_BUDGET_S = float(os.getenv("E2E_DIST_API_RESTART_BUDGET_S", "5.0"))
# Where the manager ships its logs (LOG_DESTINATION=elastic), as the test runner sees it:
# the local stack ships them to its Elasticsearch, index reflowfy-logs-*.
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")


def restart_api(chaos: Any) -> float:
    """Restart the API; return the seconds from the command's return until it serves."""
    chaos._run(RESTART_API_CMD, "RESTART_API")
    started = time.monotonic()
    while time.monotonic() - started < 180:
        try:
            if httpx.get(f"{API_URL}/health", timeout=1).status_code == 200:
                return time.monotonic() - started
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise AssertionError("the API did not come back within 180s")


Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_abstract"
# A SIGTERM stop takes about 2 s (the log shipper's last flush); one that waits for its
# runs takes their rest or the grace period.
STOP_BUDGET_S = 8.0


def ids(n: int) -> range:
    return range(1, n + 1)


class TestDelivery:
    def test_every_record_is_delivered_exactly_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=1000, per_job=100))

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert (stats["total_jobs"], stats["jobs_completed"], stats["jobs_failed"]) == (10, 10, 0)
        assert_exactly_once(sink, channel, ids(1000))

    def test_the_short_last_job_is_not_lost(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=1001, per_job=100))

        stats = manager.wait(execution)

        assert stats["state"] == "completed" and stats["total_jobs"] == 11, stats
        assert_exactly_once(sink, channel, ids(1001))

    def test_many_tiny_jobs(self, manager: Manager, sink: Sink, channel: str, params: Params):
        """1,500 one-record jobs: the dispatch loop, claims and heartbeats at job-count scale."""
        execution = manager.run(PIPELINE, params(total=1500, per_job=1))

        stats = manager.wait(execution, timeout=600)

        assert stats["state"] == "completed" and stats["total_jobs"] == 1500, stats
        assert_exactly_once(sink, channel, ids(1500))

    def test_an_empty_plan_completes_with_no_jobs(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=0))

        stats = manager.wait(execution, timeout=60)

        assert stats["state"] == "completed" and stats["total_jobs"] == 0, stats
        assert sink.report(channel)["records"] == 0

    def test_transformations_can_filter_and_expand(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            PIPELINE, params(total=200, per_job=50, drop_even=True, expand=True)
        )

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        expected = [i * 10 + n for i in ids(200) if i % 2 for n in (0, 1)]
        assert_exactly_once(sink, channel, expected)

    def test_large_records_travel_whole(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """100 KB records, five per job: ~500 KB Kafka messages and ~500 KB HTTP bodies."""
        execution = manager.run(PIPELINE, params(total=50, per_job=5, pad_kb=100))

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(50))

    def test_a_job_over_the_kafka_message_limit_arrives_whole(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """Records ride inside the job message (1 MB default). A job that cannot fit is sent
        as a reference to its row; it used to fail for good."""
        execution = manager.run(PIPELINE, params(total=10, per_job=5, pad_kb=300))

        stats = manager.wait(execution, timeout=120)

        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(10))


class TestJobOutcomes:
    def test_skipped_jobs_complete_and_deliver_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=500, per_job=100, skip_jobs="1,3"))

        stats = manager.wait(execution)

        assert stats["state"] == "completed", stats
        kept = [i for i in ids(500) if (i - 1) // 100 not in (1, 3)]
        assert_exactly_once(sink, channel, kept)
        skipped = [j for j in manager.jobs(execution) if (j.get("stats") or {}).get("skip_reason")]
        assert len(skipped) == 2, "SkipJob must leave its reason on the job row"

    def test_a_failing_job_fails_the_execution_and_does_not_stop_the_others(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=500, per_job=100, fail_jobs="2"))

        stats = manager.wait(execution)

        assert stats["state"] == "failed", stats
        assert (stats["jobs_completed"], stats["jobs_failed"]) == (4, 1), stats
        kept = [i for i in ids(500) if (i - 1) // 100 != 2]
        assert_exactly_once(sink, channel, kept)
        assert "injected failure in job 2" in str(manager.errors(execution))

    def test_retry_failed_finishes_a_failed_execution_exactly_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        sink.flag(channel, "broken")
        execution = manager.run(PIPELINE, params(total=400, per_job=100, fail_while_flag="broken"))
        stats = manager.wait(execution)
        assert stats["state"] == "failed" and stats["jobs_failed"] == 4, stats
        assert sink.report(channel)["records"] == 0

        sink.flag(channel, "fixed")
        # Forced: a history not synced yet is a 409, and no part of this test.
        retry = manager.post(f"/executions/{execution}/retry-failed", params={"force": "true"})

        assert retry.status_code == 200 and retry.json()["requeued"] == 4, retry.text
        stats = manager.wait(execution)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(400))

    def test_retry_failed_with_a_filter_touches_only_matching_errors(
        self, manager: Manager, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=200, per_job=100, fail_jobs="0"))
        manager.wait(execution)

        none = manager.post(
            f"/executions/{execution}/retry-failed", params={"error_contains": "no such text"}
        )
        # Forced: a history not synced yet is a 409, and no part of this test.
        some = manager.post(
            f"/executions/{execution}/retry-failed",
            params={"force": "true", "error_contains": "injected failure"},
        )

        assert none.json()["requeued"] == 0
        assert some.json()["requeued"] == 1


class TestDeduplication:
    def test_the_same_data_twice_is_delivered_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        first = manager.run(
            PIPELINE, params(total=300, per_job=100), enable_duplicate_records=False
        )
        manager.wait(first)
        assert_exactly_once(sink, channel, ids(300))

        second = manager.run(
            PIPELINE, params(total=300, per_job=100), enable_duplicate_records=False
        )
        stats = manager.wait(second)

        assert stats["state"] == "completed", stats
        assert stats["deduplicated_jobs"] == 3, stats
        assert_exactly_once(sink, channel, ids(300))  # still once

    def test_the_same_records_to_another_destination_are_new_work(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        first = manager.run(
            PIPELINE, params(total=300, per_job=100, dest_tag="a"), enable_duplicate_records=False
        )
        manager.wait(first)

        second = manager.run(
            PIPELINE, params(total=300, per_job=100, dest_tag="b"), enable_duplicate_records=False
        )
        stats = manager.wait(second)

        assert stats["state"] == "completed" and stats["deduplicated_jobs"] == 0, stats
        assert sink.report(channel)["records"] == 600  # delivered once per destination

    @pytest.mark.characterization
    def test_a_volatile_request_body_is_new_work_by_default(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """Pins the safe default: the whole destination config, request body included, is its
        identity. A timestamp in the body therefore makes a repeat look new — a duplicate
        write, never a lost one. (Declare dedup_identity to opt out: next test.)"""
        first = manager.run(
            PIPELINE, params(total=200, per_job=100, volatile=True), enable_duplicate_records=False
        )
        manager.wait(first)

        second = manager.run(
            PIPELINE, params(total=200, per_job=100, volatile=True), enable_duplicate_records=False
        )
        stats = manager.wait(second)

        assert stats["deduplicated_jobs"] == 0, stats
        assert sink.report(channel)["records"] == 400

    def test_a_declared_dedup_identity_makes_a_volatile_body_deduplicate(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        first = manager.run(
            PIPELINE,
            params(total=200, per_job=100, volatile=True, stable_identity=True),
            enable_duplicate_records=False,
        )
        manager.wait(first)

        second = manager.run(
            PIPELINE,
            params(total=200, per_job=100, volatile=True, stable_identity=True),
            enable_duplicate_records=False,
        )
        stats = manager.wait(second)

        assert stats["deduplicated_jobs"] == 2, f"dedup missed identical content: {stats}"
        assert_exactly_once(sink, channel, ids(200))


class TestRateLimit:
    def test_the_per_request_rate_limit_spaces_the_jobs(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """120 jobs/min = one job every 0.5 s: 20 jobs take about 9.5 s to dispatch.

        Measured on the manager's sends (``dispatched_at``), where the limit applies: when
        they arrive also depends on how busy the workers are with other tests' jobs."""
        execution = manager.run(PIPELINE, params(total=20, per_job=1), rate_limit=120)

        manager.wait(execution)

        sent = [datetime.fromisoformat(j["dispatched_at"]) for j in manager.jobs(execution)]
        span = (max(sent) - min(sent)).total_seconds()
        assert 7.0 <= span <= 20.0, f"20 jobs at 120/min were sent over {span:.1f}s"
        assert_exactly_once(sink, channel, ids(20))


class TestPauseResume:
    def test_pause_stops_dispatch_and_resume_finishes_exactly_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=40, per_job=1), rate_limit=120)  # 2 jobs/s
        wait_until_sent(manager, execution, at_least=5)
        started = jobs_started(manager, execution)

        assert manager.post(f"/executions/{execution}/pause").status_code == 200
        # A job sent but not yet taken by a worker is handed back to pending, and /resume
        # sends it again: only the jobs a worker had already started are sure to land.
        wait_until_nothing_in_flight(manager, execution)
        settled = sink.report(channel)["records"]
        time.sleep(4)  # a loop still sending would deliver ~8 more
        assert sink.report(channel)["records"] == settled, "jobs were dispatched while paused"
        assert started <= settled < 40, (started, settled)

        assert manager.post(f"/executions/{execution}/resume").status_code == 200
        stats = manager.wait(execution)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(40))

    def test_pausing_a_finished_execution_is_refused(
        self, manager: Manager, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=10, per_job=10))
        manager.wait(execution)

        assert manager.post(f"/executions/{execution}/pause").status_code == 409
        assert manager.stats(execution)["state"] == "completed"


class TestCancelAndStateControl:
    def test_cancel_stops_a_run_and_cancels_what_has_not_started(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=60, per_job=1), rate_limit=60)  # 1 job/s
        manager.wait_jobs(execution, at_least=5)

        cancel = manager.post(f"/executions/{execution}/cancel")

        assert cancel.status_code == 200 and cancel.json()["cancelled_jobs"] > 0, cancel.text
        wait_until_nothing_in_flight(manager, execution)  # what was running has landed
        settled = sink.report(channel)["records"]
        time.sleep(4)  # at 1 job/s a loop still sending would deliver ~4 more
        assert sink.report(channel)["records"] == settled, "jobs ran after the cancel"
        assert 5 <= settled < 60
        stats = manager.stats(execution)
        assert stats["state"] == "cancelled" and stats["jobs_cancelled"] > 0, stats
        states = job_states(manager, execution)
        assert states.get("pending", 0) == 0 and states.get("dispatched", 0) == 0, states
        assert states["cancelled"] == stats["jobs_cancelled"]

    def test_a_cancelled_run_cannot_be_resumed_retried_paused_or_cancelled_again(
        self, manager: Manager, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=30, per_job=1), rate_limit=60)
        manager.wait_jobs(execution, at_least=2)
        assert manager.post(f"/executions/{execution}/cancel").status_code == 200

        assert manager.post(f"/executions/{execution}/cancel").status_code == 409
        assert manager.post(f"/executions/{execution}/pause").status_code == 409
        assert manager.post(f"/executions/{execution}/resume").status_code == 409
        assert manager.post(f"/executions/{execution}/retry-failed").json()["requeued"] == 0
        assert manager.stats(execution)["state"] == "cancelled"

    def test_cancelling_a_paused_run(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=60, per_job=1), rate_limit=60)
        manager.wait_jobs(execution, at_least=3)
        manager.post(f"/executions/{execution}/pause")

        assert manager.post(f"/executions/{execution}/cancel").status_code == 200

        wait_until_nothing_in_flight(manager, execution)
        settled = sink.report(channel)["records"]
        time.sleep(4)
        assert sink.report(channel)["records"] == settled
        assert manager.stats(execution)["state"] == "cancelled"

    def test_the_state_override_only_force_fails_or_cancels(self, manager: Manager, params: Params):
        execution = manager.run(PIPELINE, params(total=30, per_job=1), rate_limit=60)
        manager.wait_jobs(execution, at_least=2)

        for state in ("completed", "running", "paused", "pending", "bogus"):
            response = manager.http.patch(f"/executions/{execution}/state", json={"state": state})
            assert response.status_code == 422, f"{state}: {response.status_code} {response.text}"
        assert manager.stats(execution)["state"] == "running"  # none of that touched it

        forced = manager.http.patch(
            f"/executions/{execution}/state", json={"state": "failed", "error_message": "operator"}
        )
        assert forced.status_code == 200
        assert manager.stats(execution)["state"] == "failed"
        assert (
            manager.http.patch(
                f"/executions/{execution}/state", json={"state": "failed"}
            ).status_code
            == 409
        )

    def test_cancel_during_planning_abandons_the_plan(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """The planner is slow (1.5 s per job, 15 s for the plan). Cancelled at ~4 s, it stops
        planning: no job is dispatched, the plan is never declared whole, nothing is delivered."""
        execution = manager.run(PIPELINE, params(total=100, per_job=10, plan_delay_s=1.5))
        time.sleep(4)

        assert manager.post(f"/executions/{execution}/cancel").status_code == 200

        time.sleep(14)  # past the plan's own end: a planner that went on would have dispatched
        stats = manager.stats(execution)
        assert stats["state"] == "cancelled", stats
        assert stats["jobs_dispatched"] == 0 and stats["jobs_completed"] == 0, stats
        assert sink.report(channel)["records"] == 0

    def test_pause_during_planning_defers_dispatch_until_resume(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """Planning cannot be paused half way (its position lives in the manager's memory), so a
        pause during it means: finish planning, dispatch nothing until resumed."""
        execution = manager.run(PIPELINE, params(total=50, per_job=10, plan_delay_s=1.5))
        time.sleep(2)
        assert manager.post(f"/executions/{execution}/pause").status_code == 200

        deadline = time.time() + 60  # the plan takes ~7.5 s
        while (stats := manager.stats(execution))["total_jobs"] < 5 and time.time() < deadline:
            time.sleep(0.5)
        time.sleep(3)  # a dispatch would follow the plan at once
        stats = manager.stats(execution)
        assert stats["state"] == "paused" and stats["total_jobs"] == 5, stats
        assert sink.report(channel)["records"] == 0, "dispatched while paused"

        assert manager.post(f"/executions/{execution}/resume").status_code == 200
        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(50))


class TestConcurrency:
    def test_concurrent_executions_do_not_mix(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        runs = {}
        for n in range(4):
            tag = f"{channel}-{n}"
            runs[tag] = manager.run(
                PIPELINE, {**params(total=400 + n * 10, per_job=50), "run": tag}
            )

        for tag, execution in runs.items():
            assert manager.wait(execution)["state"] == "completed"
        for n, tag in enumerate(runs):
            assert_exactly_once(sink, tag, ids(400 + n * 10))
            sink.reset(tag)

    def test_runs_started_at_the_same_instant_each_get_their_own_plan(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        """Sixteen /run calls released together. The registry shares one pipeline instance, and
        resolving it stored the plan on it, so simultaneous runs overwrote each other's plan:
        all sixteen got the wrong job count, most of them none, and finished 'completed'."""
        count = 16
        barrier = threading.Barrier(count)
        started: Dict[int, str] = {}

        def fire(k: int) -> None:
            barrier.wait(timeout=30)
            started[k] = manager.run(
                PIPELINE, {**params(total=k * 100, per_job=100), "run": f"{channel}-{k}"}
            )

        threads = [threading.Thread(target=fire, args=(k,)) for k in range(1, count + 1)]
        [t.start() for t in threads]
        [t.join(timeout=60) for t in threads]
        assert len(started) == count

        for k, execution in sorted(started.items()):
            stats = manager.wait(execution, timeout=300)
            assert (
                stats["state"] == "completed" and stats["total_jobs"] == k
            ), f"run {k} should plan {k} jobs, planned {stats['total_jobs']}: {stats}"
            assert_exactly_once(sink, f"{channel}-{k}", ids(k * 100))
            sink.reset(f"{channel}-{k}")


class TestApi:
    def test_an_unknown_pipeline_is_a_404(self, manager: Manager):
        assert manager.try_run("no_such_pipeline_xyz", {}).status_code == 404

    def test_unknown_executions_are_404(self, manager: Manager):
        for path in ("stats", "jobs", "errors"):
            assert manager.http.get(f"/executions/does-not-exist/{path}").status_code == 404
        assert manager.post("/executions/does-not-exist/pause").status_code == 404
        assert manager.post("/executions/does-not-exist/retry-failed").status_code == 404

    def test_a_missing_required_param_is_rejected_up_front(self, manager: Manager):
        response = manager.try_run(PIPELINE, {"total": 10})

        assert response.status_code == 422, f"{response.status_code}: {response.text}"
        assert "run" in response.text

    def test_a_typo_in_a_parameter_name_is_reported_not_silently_ignored(
        self, manager: Manager, params: Params
    ):
        response = manager.try_run(PIPELINE, params(totl=5, per_job=5))

        assert response.status_code == 202
        assert "totl" in str(response.json().get("warnings")), response.json()
        manager.wait(response.json()["execution_id"])

    def test_a_wrongly_typed_param_never_ends_as_a_success(self, manager: Manager, params: Params):
        response = manager.try_run(PIPELINE, params(total="lots"))
        if response.status_code == 202:
            stats = manager.wait(response.json()["execution_id"], timeout=60)
            assert stats["state"] == "failed", stats
        else:
            assert 400 <= response.status_code < 500, response.text

    def test_a_reused_execution_id_is_a_client_error_not_a_crash(
        self, manager: Manager, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=10, per_job=10))
        manager.wait(execution)

        again = manager.try_run(PIPELINE, params(total=10, per_job=10), execution_id=execution)

        assert again.status_code == 409, f"{again.status_code}: {again.text}"
        assert "psycopg2" not in again.text, "a database error leaked to the caller"
        assert manager.stats(execution)["state"] == "completed"  # the original is untouched

    def test_the_manager_survives_a_burst_of_runs(self, manager: Manager, params: Params):
        """Fifty runs accepted back to back; the manager stays healthy and answers every one."""
        executions = [manager.run(PIPELINE, params(total=5, per_job=5)) for _ in range(50)]
        for execution in executions:
            assert manager.wait(execution, timeout=300)["state"] == "completed"
        assert httpx.get(f"{manager.http.base_url}/health").status_code == 200


@pytest.mark.needs_es
class TestElasticsearchSource:
    """The worker path with a real source: windows are planned on the manager, fetched on workers."""

    @pytest.mark.parametrize("mode", ["snapshot", "range"])
    def test_every_doc_is_delivered_exactly_once(
        self, manager: Manager, sink: Sink, channel: str, es_params: Params, mode: str
    ):
        execution = manager.run(
            "dist_abstract_es",
            es_params(min_seq=1, max_seq=20000, docs_per_job=500, window_mode=mode),
        )

        stats = manager.wait(execution, timeout=600)

        assert stats["state"] == "completed" and stats["total_jobs"] >= 40, stats
        assert_exactly_once(sink, channel, ids(20000))
        assert job_states(manager, execution) == {"completed": stats["total_jobs"]}

    @staticmethod
    def _range_plan(execution_id: str) -> Dict[str, Any]:
        """The manager's range_windows_planned log line for the execution: which planner
        ran (histogram counts or the scan of every sort key) and how many requests."""
        return _shipped_log(
            "range_windows_planned", {"match_phrase": {"execution_id": execution_id}}
        )

    @pytest.mark.parametrize("order", ["asc", "desc"])
    def test_range_windows_cut_from_counts_hold_exactly_docs_per_job(
        self, manager: Manager, sink: Sink, channel: str, es_params: Params, order: str
    ):
        """seq is a long: the manager cuts the windows from histogram counts (no scan of the
        20 000 sort keys), and integer windows hold exactly their buckets, so 20 000 docs at
        500 per job are exactly 40 jobs, in either sort order."""
        execution = manager.run(
            "dist_abstract_es",
            es_params(min_seq=1, max_seq=20000, docs_per_job=500, window_mode="range", order=order),
        )

        stats = manager.wait(execution, timeout=600)

        assert stats["state"] == "completed" and stats["total_jobs"] == 40, stats
        assert_exactly_once(sink, channel, ids(20000))
        plan = self._range_plan(execution)
        # field_caps, the check that seq holds one value, min/max, one histogram and the count of
        # docs without seq: not the 40 search_after pages of a scan
        assert (plan["method"], plan["requests"], plan["windows"]) == ("histogram", 5, 40), plan
        assert plan["missing_docs"] == 0, plan


def _shipped_log(event: str, *filters: Dict[str, Any]) -> Dict[str, Any]:
    """The first log line with ``event.action == event`` (and ``filters``) the services
    shipped to the stack's Elasticsearch (it ships in batches, so it is polled)."""
    query = {"bool": {"filter": [{"match_phrase": {"event.action": event}}, *filters]}}
    deadline = time.time() + 30
    while True:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        hits = httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json=body, timeout=10).json()[
            "hits"
        ]["hits"]
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log ({filters}) at {LOGS_ES_URL}"
    return dict(hits[0]["_source"])


@pytest.mark.chaos
class TestChaos:
    def test_a_killed_worker_loses_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """Jobs sleep before writing, so the kill lands while they are in flight; the manager's
        lease re-runs them. Nothing is lost, nothing is written twice (the sleep is before the write).
        """
        execution = manager.run(PIPELINE, params(total=160, per_job=10, slow_s=1.0), rate_limit=600)
        manager.wait_jobs(execution, at_least=4)

        chaos.kill_worker()

        stats = manager.wait(execution, timeout=900)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(160))

    def test_a_restarted_api_serves_at_once_and_its_runs_arrive(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """uvicorn.run closes the Elasticsearch log handler while holding logging's module
        lock; joining the shipper there deadlocked until its 5 s timeout, so the API took
        ~6.4 s to serve after every restart. A run sent through the restarted API then goes
        over Kafka to the workers like any other."""
        restarted_at = datetime.now(timezone.utc)
        took = restart_api(chaos)
        assert took < API_RESTART_BUDGET_S, f"the API took {took:.1f} s to serve again"
        # Each start builds every pipeline's route once: twice was a second of it.
        assert startup_events(LOGS_ES_URL, restarted_at).count("routes_ready") == 1

        listed = httpx.get(f"{API_URL}/pipelines", timeout=30).json()["pipelines"]
        run_path = next(p["run_path"] for p in listed if p["name"] == PIPELINE)
        response = httpx.post(
            f"{API_URL}{run_path}", params=params(total=40, per_job=4), timeout=60
        )
        assert response.status_code == 200, response.text
        stats = manager.wait(response.json()["execution_id"], timeout=300)
        assert stats["state"] == "completed" and stats["total_jobs"] == 10, stats
        assert_exactly_once(sink, channel, ids(40))

    def test_a_restarted_manager_resumes_the_run(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        # 10 jobs/s: the restart (a few seconds) lands with most of the 100 still ahead.
        execution = manager.run(PIPELINE, params(total=100, per_job=1), rate_limit=600)
        manager.wait_jobs(execution, at_least=10)

        chaos.restart_manager()

        stats = manager.wait(execution, timeout=600)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(100))

    @pytest.mark.exclusive_manager
    def test_a_database_that_goes_away_loses_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """PostgreSQL stops in the middle of a run: the manager and the workers wait for it.
        Jobs write what they have in hand, then save it once the database is back."""
        execution = manager.run(PIPELINE, params(total=100, per_job=1), rate_limit=600)
        manager.wait_jobs(execution, at_least=10)

        chaos.stop_postgres()
        try:
            time.sleep(10)
        finally:
            chaos.start_postgres()

        stats = manager.wait(execution, timeout=600)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(100))

    def test_a_manager_stopped_by_sigterm_does_not_wait_for_its_run_and_its_run_is_taken_over(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """A rollout sends SIGTERM. The run /run started was a request's BackgroundTask, and
        uvicorn's graceful shutdown waited for it: the stop took the rest of the run, then
        the grace period's kill came anyway. On a thread of its own, the stop is prompt and
        the next manager takes the run over from its lease."""
        # 5 jobs/s for 100 jobs (~20 s): a stop that waited for the run took the rest of it,
        # or until the kill that ends the grace period (10 s with `docker restart`).
        execution = manager.run(PIPELINE, params(total=100, per_job=1), rate_limit=300)
        manager.wait_jobs(execution, at_least=10)

        stopped_at = datetime.now(timezone.utc).isoformat()
        took = chaos.sigterm_manager()

        assert took < STOP_BUDGET_S, f"the stop took {took:.1f} s: it waited for the run"
        back = manager.stats(execution)
        assert back["jobs_completed"] < back["total_jobs"], back
        # The stopping manager handed the run over itself (start.stop_runs): its loop stopped
        # and released the lease. A restart on the same host frees the lease at startup
        # anyway, so the run arriving alone would not show the stop did anything.
        _shipped_log("dispatch_handed_over", {"match_phrase": {"execution_id": execution}})
        since = {"range": {"@timestamp": {"gte": stopped_at}}}
        handed = _shipped_log("runs_handed_over", since)
        assert handed["runs"] >= 1, handed
        stats = manager.wait(execution, timeout=600)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(100))

    @pytest.mark.exclusive_manager
    def test_a_run_the_supervisor_took_over_is_handed_over_too(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """A run whose dispatch loop was lost is taken over by the running manager
        (supervisor.py, within 30 s of the lease going stale). Stopped then, the manager
        hands that run over like the ones it started, and the next one ends it."""
        from sqlalchemy import create_engine, text

        database_url = os.getenv("E2E_DIST_DATABASE_URL", "")
        assert database_url, "set E2E_DIST_DATABASE_URL (the deployment's Postgres)"
        execution = manager.run(PIPELINE, params(total=200, per_job=1), rate_limit=300)
        manager.wait_jobs(execution, at_least=5)

        engine = create_engine(database_url)
        try:
            # Another manager's lease, long stale: the loop here finds itself replaced and
            # stops, and nothing drives the run, as after a manager that died.
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "UPDATE executions SET driver_id = 'lost:1:0', driver_heartbeat_at ="
                        " timezone('UTC', now()) - interval '1 hour' WHERE execution_id = :id"
                    ),
                    {"id": execution},
                )
            deadline = time.time() + 60
            while True:
                with engine.connect() as conn:
                    driver = conn.execute(
                        text("SELECT driver_id FROM executions WHERE execution_id = :id"),
                        {"id": execution},
                    ).scalar()
                if driver != "lost:1:0":
                    break
                assert time.time() < deadline, "nobody took the run over"
                time.sleep(0.5)
        finally:
            engine.dispose()
        assert driver, "the run has no driver"

        stopped_at = datetime.now(timezone.utc).isoformat()
        took = chaos.sigterm_manager()

        assert took < STOP_BUDGET_S, f"the stop took {took:.1f} s: it waited for the run"
        of_the_run = {"match_phrase": {"execution_id": execution}}
        since = {"range": {"@timestamp": {"gte": stopped_at}}}
        _shipped_log("dispatch_recovered", of_the_run)
        _shipped_log("dispatch_handed_over", of_the_run, since)
        handed = _shipped_log("runs_handed_over", since)
        assert handed["runs"] >= 1, handed
        stats = manager.wait(execution, timeout=600)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, ids(200))

    def test_a_manager_killed_while_planning_fails_the_run_instead_of_completing_it(
        self, manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
    ):
        """The planner is slow (a slow source). Killed mid-plan, the run must end 'failed' with
        an explanation — not 'completed' having processed nothing."""
        execution = manager.run(PIPELINE, params(total=100, per_job=10, plan_delay_s=1.5))
        time.sleep(4)  # well inside the ~15 s plan

        chaos.restart_manager()

        stats = manager.wait(execution, timeout=600)
        assert stats["state"] == "failed", stats
        assert "stopped while planning" in str(stats.get("error_message")), stats
        assert sink.report(channel)["records"] == 0
