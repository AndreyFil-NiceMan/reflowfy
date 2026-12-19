"""The manager's dashboard and DLQ routes against a distributed run.

``/stats/*`` reads what the workers wrote to the job rows, so it is checked here on runs whose
jobs went through Kafka. The DLQ is a "run this later" queue; its manual dispatch starts a
run like ``/run`` does, so the run is checked on the sink's ledger, not only by its state.
Due-time polling is not tested here: a real deployment polls every 15 minutes.
"""

import time
import uuid
from typing import Any, Callable, Dict, List

import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_abstract"


def _pipeline_row(manager: Manager) -> Dict[str, Any]:
    rows: List[Dict[str, Any]] = manager.http.get("/stats/pipelines").json()["pipelines"]
    return next((r for r in rows if r["pipeline_name"] == PIPELINE), {})


def _count(row: Dict[str, Any], key: str) -> int:
    return int(row.get(key) or 0)


class TestDashboardStats:
    def test_a_distributed_run_is_counted_on_the_dashboard(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        before = _pipeline_row(manager)

        execution = manager.run(PIPELINE, params(total=300, per_job=100, fail_jobs="1"))
        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_completed"], stats["jobs_failed"]) == ("failed", 2, 1)
        assert_exactly_once(sink, channel, [i for i in range(1, 301) if not 101 <= i <= 200])

        after = _pipeline_row(manager)
        # Other tests may run this pipeline at the same time: the deltas are lower bounds.
        assert _count(after, "total_executions") - _count(before, "total_executions") >= 1
        assert _count(after, "jobs_failed") - _count(before, "jobs_failed") >= 1
        assert _count(after, "jobs_completed") - _count(before, "jobs_completed") >= 2

        detail = manager.http.get(f"/stats/pipelines/{PIPELINE}", params={"limit": 50}).json()
        recent = {e["execution_id"]: e for e in detail["recent_executions"]}
        assert recent[execution]["state"] == "failed", detail

        failures = manager.http.get(
            "/stats/failures", params={"pipeline_name": PIPELINE, "limit": 200}
        ).json()
        listed = {f["execution_id"]: f for f in failures["failed_executions"]}
        assert (listed[execution]["jobs_failed"], listed[execution]["total_jobs"]) == (1, 3)
        # The job's own error is on the execution, where the dashboard links to.
        assert "injected failure in job 1" in str(manager.errors(execution))

    @pytest.mark.parametrize(
        "path",
        [
            "/stats/failures?limit=-1",
            f"/stats/pipelines/{PIPELINE}?limit=0",
            "/dlq/jobs?limit=0",
            "/dlq/jobs?offset=-1",
            "/archive/jobs?limit=-5",
        ],
    )
    def test_out_of_range_paging_is_a_422_not_a_500(self, manager: Manager, path: str):
        assert manager.http.get(path).status_code == 422


class TestRunValidation:
    @pytest.mark.parametrize("options", [{"rate_limit": -1}, {"mode": "kafka"}])
    def test_an_invalid_rate_or_mode_is_a_422_and_starts_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params, options: Dict[str, Any]
    ):
        execution = f"dist-refused-{uuid.uuid4().hex[:8]}"
        response = manager.try_run(
            PIPELINE, params(total=10, per_job=5), execution_id=execution, **options
        )

        assert response.status_code == 422, response.text
        assert manager.http.get(f"/executions/{execution}/stats").status_code == 404
        time.sleep(3)
        assert sink.ids(channel) == []


class TestExecutionJobs:
    def test_jobs_page_through_a_distributed_run_without_gaps_or_repeats(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(PIPELINE, params(total=230, per_job=10))
        assert manager.wait(execution)["state"] == "completed"
        path = f"/executions/{execution}/jobs"

        paged: List[str] = []
        for offset in range(0, 40, 7):
            page = manager.http.get(path, params={"limit": 7, "offset": offset}).json()
            assert len(page) <= 7
            paged += [j["job_id"] for j in page]

        assert paged == [j["job_id"] for j in manager.http.get(path).json()]
        assert len(paged) == 23 == len(set(paged))
        assert_exactly_once(sink, channel, range(1, 231))


class TestDLQ:
    def _schedule(self, manager: Manager, payload: Dict[str, Any]) -> int:
        response = manager.post(
            "/dlq/schedule",
            json={"pipeline_name": PIPELINE, "job_payload": payload, "delay_minutes": 600},
        )
        assert response.status_code == 201, response.text
        body = response.json()
        assert body["status"] == "pending"
        return int(body["id"])

    def test_dispatching_a_dlq_job_runs_it_over_kafka_exactly_once(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        job_id = self._schedule(manager, params(total=250, per_job=50))

        response = manager.post(f"/dlq/jobs/{job_id}/dispatch")
        assert response.status_code == 200, response.text
        execution = response.json()["execution_id"]

        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_completed"]) == ("completed", 5), stats
        assert_exactly_once(sink, channel, range(1, 251))

        job = manager.http.get(f"/dlq/jobs/{job_id}").json()
        assert (job["status"], job["execution_id"]) == ("completed", execution)
        # A second dispatch of the same job must not start a second run.
        again = manager.post(f"/dlq/jobs/{job_id}/dispatch")
        assert again.status_code == 400, again.text
        assert manager.http.delete(f"/dlq/jobs/{job_id}").status_code == 400

    def test_a_pipeline_dispatch_runs_one_execution_per_distinct_params(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        first = params(total=60, per_job=30)
        second = params(total=60, per_job=20)
        jobs = [self._schedule(manager, p) for p in (first, first, second)]

        response = manager.post(f"/dlq/pipelines/{PIPELINE}/dispatch")
        assert response.status_code == 200, response.text
        body = response.json()
        # Other tests' pending jobs of this pipeline would be dispatched too; ours are three.
        assert body["dispatched_count"] >= 3, body
        ours = {manager.http.get(f"/dlq/jobs/{j}").json()["execution_id"] for j in jobs}
        assert len(ours) == 2 and ours <= set(body["execution_ids"]), (ours, body)

        for execution in ours:
            assert manager.wait(execution)["state"] == "completed"
        # Two runs over the same 60 ids: each id once per run.
        assert sorted(sink.ids(channel)) == sorted(list(range(1, 61)) * 2)

    def test_a_cancelled_dlq_job_is_not_dispatched(self, manager: Manager, params: Params):
        job_id = self._schedule(manager, params(total=10, per_job=10))

        assert manager.http.delete(f"/dlq/jobs/{job_id}").status_code == 200
        response = manager.post(f"/dlq/jobs/{job_id}/dispatch")

        assert response.status_code == 400, response.text
        assert manager.http.get(f"/dlq/jobs/{job_id}").json()["status"] == "cancelled"

    def test_an_unknown_pipeline_is_refused_when_scheduled(self, manager: Manager):
        response = manager.post(
            "/dlq/schedule", json={"pipeline_name": "dist_no_such_pipeline", "job_payload": {}}
        )
        assert response.status_code == 404


class TestSystemHealth:
    def test_the_workers_hold_every_partition_and_report_the_jobs_they_ran(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        def report() -> Dict[str, Any]:
            answer = manager.http.get("/system/health")
            assert answer.status_code == 200, answer.text
            return answer.json()

        def ran(body: Dict[str, Any]) -> int:
            return sum(w["job_outcomes"].get("completed", 0) for w in body["workers"])

        before = report()
        assert before["mode"] == "distributed"
        by_name = {c["name"]: c for c in before["components"]}
        assert by_name["kafka"]["status"] == "ok", by_name["kafka"]
        topic_partitions = [p["partition"] for p in by_name["kafka"]["partitions"]]
        online = [w for w in before["workers"] if w["status"] == "online"]
        assert online, before["workers"]
        held = [p for w in online for p in w["partitions"]]
        # The consumer group gives each partition to exactly one online worker.
        assert sorted(held) == sorted(topic_partitions)
        assert by_name["workers"]["unassigned_partitions"] == []
        assert by_name["workers"]["online"] == len(online)

        execution = manager.run(PIPELINE, params(total=300, per_job=100))
        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, list(range(1, 301)))

        # Counted by the workers between two beats. Other tests run jobs meanwhile, so
        # the total grows by at least this run's three jobs.
        deadline = time.monotonic() + 60
        while ran(report()) < ran(before) + 3:
            assert time.monotonic() < deadline, "the workers' counts never took the jobs in"
            time.sleep(1)
