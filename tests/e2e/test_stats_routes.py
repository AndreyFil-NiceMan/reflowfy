"""E2E tests for the dashboard stats routes (`/stats/*`) and the DLQ archive.

`e2e_stats_test` is run only here, so its per-pipeline numbers are exact; the global
overview is shared with every other test (and the every-minute schedules), so it is
checked by what this test added, as a lower bound.
"""

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
SQL_CONNECTION_URL = os.getenv(
    "SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy_e2e"
)
PIPELINE = "e2e_stats_test"


@pytest.fixture
def client(check_reflow_manager) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


def _run(client: httpx.Client, fail_jobs: int) -> Dict[str, Any]:
    execution_id = f"e2e-stats-{uuid.uuid4().hex[:8]}"
    response = client.post(
        "/run",
        json={
            "pipeline_name": PIPELINE,
            "execution_id": execution_id,
            "runtime_params": {"fail_jobs": fail_jobs},
        },
    )
    assert response.status_code == 202, response.text
    deadline = time.time() + 120
    while time.time() < deadline:
        stats = client.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed"):
            return dict(stats)
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish")


def _pipeline_row(client: httpx.Client) -> Dict[str, Any]:
    rows = client.get("/stats/pipelines").json()["pipelines"]
    return next((r for r in rows if r["pipeline_name"] == PIPELINE), {})


class TestDashboardStats:
    def test_stats_count_a_completed_and_a_failed_run(self, client):
        before_overview = client.get("/stats/overview").json()
        before = _pipeline_row(client)
        before_runs = before.get("total_executions", 0)
        before_completed = before.get("jobs_completed", 0)
        before_failed = before.get("jobs_failed", 0)

        ok = _run(client, fail_jobs=0)
        bad = _run(client, fail_jobs=1)
        assert (ok["state"], bad["state"]) == ("completed", "failed")

        # /stats/pipelines: this pipeline gained 2 runs, 3 completed jobs, 1 failed
        row = _pipeline_row(client)
        assert row["total_executions"] == before_runs + 2
        assert row["jobs_completed"] == before_completed + 3
        assert row["jobs_failed"] == before_failed + 1
        expected = round(
            row["jobs_completed"] / (row["jobs_completed"] + row["jobs_failed"]) * 100, 2
        )
        assert row["success_rate"] == expected
        assert row["last_execution_at"] is not None

        # /stats/pipelines/{name}: the same numbers, and the newest runs first
        detail = client.get(f"/stats/pipelines/{PIPELINE}", params={"limit": 2}).json()
        assert (detail["total_executions"], detail["jobs_failed"]) == (
            row["total_executions"],
            row["jobs_failed"],
        )
        assert [e["execution_id"] for e in detail["recent_executions"]] == [
            bad["execution_id"],
            ok["execution_id"],
        ]
        assert detail["recent_executions"][0]["state"] == "failed"

        # /stats/overview: at least what this test added
        overview = client.get("/stats/overview").json()
        assert overview["total_executions"] >= before_overview["total_executions"] + 2
        assert overview["jobs_by_state"].get("failed", 0) >= (
            before_overview["jobs_by_state"].get("failed", 0) + 1
        )
        assert 0 <= overview["success_rate"] <= 100

        # /stats/failures: the failed run, newest first, filtered to this pipeline
        failures = client.get("/stats/failures", params={"pipeline_name": PIPELINE}).json()
        assert failures["failed_executions"][0]["execution_id"] == bad["execution_id"]
        assert {f["pipeline_name"] for f in failures["failed_executions"]} == {PIPELINE}
        assert failures["total_failed_jobs"] == row["jobs_failed"]
        assert failures["total_failed_executions"] >= 1

    def test_a_pipeline_that_never_ran_reports_its_registry_metadata(self, client):
        detail = client.get("/stats/pipelines/e2e_scheduled_no_duplicates_test").json()
        assert "total_executions" in detail
        assert client.get("/stats/pipelines/e2e_no_such_pipeline").status_code == 404

    @pytest.mark.parametrize(
        "path, params",
        [
            (f"/stats/pipelines/{PIPELINE}", {"limit": -1}),
            ("/stats/failures", {"limit": -1}),
            ("/dlq/jobs", {"limit": -1}),
            ("/dlq/jobs", {"offset": -1}),
            ("/archive/jobs", {"limit": -5}),
            ("/archive/jobs", {"offset": -1}),
        ],
    )
    def test_out_of_range_paging_is_a_422_not_a_500(self, client, path, params):
        assert client.get(path, params=params).status_code == 422


class TestDLQArchive:
    """A DLQ job whose pipeline is gone cannot be started: after max_retries it moves to
    the archive, which /archive/jobs and /stats/dlq report."""

    def test_an_unstartable_dlq_job_is_archived_and_reported(self, client):
        pipeline = f"e2e_gone_{uuid.uuid4().hex[:6]}"
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        engine = create_engine(SQL_CONNECTION_URL)
        try:
            with engine.begin() as conn:  # the API refuses an unknown pipeline up front
                conn.execute(
                    text(
                        "INSERT INTO dlq_jobs (job_payload, pipeline_name, scheduled_at, "
                        "delay_minutes, status, retry_count, max_retries, created_at, updated_at) "
                        "VALUES ('{}', :p, :at, 0, 'pending', 0, 1, :now, :now)"
                    ),
                    {"p": pipeline, "at": now - timedelta(seconds=1), "now": now},
                )
        finally:
            engine.dispose()

        deadline = time.time() + 60  # the DLQ scheduler polls every 5 s in E2E
        archived: Dict[str, Any] = {}
        while time.time() < deadline:
            page = client.get("/archive/jobs", params={"pipeline_name": pipeline}).json()
            if page["total"]:
                archived = page["jobs"][0]
                break
            time.sleep(POLL_INTERVAL)
        assert archived, f"the DLQ job of {pipeline} was never archived"
        assert archived["pipeline_name"] == pipeline
        assert archived["retry_count"] == 1
        assert pipeline in (archived["error_message"] or "")

        detail = client.get(f"/archive/jobs/{archived['id']}")
        assert detail.status_code == 200 and detail.json()["id"] == archived["id"]
        assert client.get("/archive/jobs/999999999").status_code == 404

        dlq = client.get("/stats/dlq", params={"pipeline_name": pipeline}).json()
        assert dlq["total_archived"] == 1
        assert dlq["total_dlq_jobs"] == 0  # moved, not copied
        (row,) = dlq["pipelines"]
        assert (row["pipeline_name"], row["archived"]) == (pipeline, 1)


class TestExecutionJobsPaging:
    def test_jobs_page_in_a_stable_order(self, client):
        stats = _run(client, fail_jobs=0)
        path = f"/executions/{stats['execution_id']}/jobs"

        everything = [j["job_id"] for j in client.get(path).json()]
        pages = [
            [j["job_id"] for j in client.get(path, params={"limit": 1, "offset": i}).json()]
            for i in range(3)
        ]

        assert len(everything) == 2
        assert pages == [everything[:1], everything[1:], []]
        for params in ({"limit": 0}, {"offset": -1}):
            assert client.get(path, params=params).status_code == 422
