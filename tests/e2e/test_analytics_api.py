"""E2E: ``/analytics/*`` through the public API, answered from the e2e ClickHouse by a
user that may only SELECT (``CLICKHOUSE_QUERY_USER`` in scripts/e2e_lib.sh).

- A finished run reads the same from history as from Postgres: its pipeline's runs,
  jobs over time, errors, steps, skip reasons, the run's breakdown, its jobs (paged) and
  a job's attempts with their steps.
- A run still open is in the list from Postgres (``source: live``); once it ended and
  was copied, from ClickHouse (``source: history``), each once.
- A failure retried with ``/retry-failed`` is two failures and one failed job.
- A run's child runs are its lineage.
- ``/analytics/status`` says how far the sync is; a request that cannot be answered as
  asked is a 422 (traces and platform metrics: test_telemetry.py).
- ClickHouse stopped, or a table gone: 503, and the status (from Postgres) names the
  sync's failure until it copies again (stops ClickHouse, renames a table: serial).
"""

import base64
import json
import os
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

import httpx
import pytest

from tests.e2e.clickhouse_history import DATABASE, query, wait_until_copied, wait_until_up
from tests.e2e.conftest import API_URL
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_analytics_history import (
    CLICKHOUSE_CONTAINER,
    REFLOW_MANAGER_URL,
    _postgres_jobs,
)

PIPELINE = "e2e_analytics_api"
MANAGER_CONTAINER = os.getenv("E2E_MANAGER_CONTAINER", "reflofy-e2e-reflow-manager")
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def api(check_reflow_manager: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _run(api: httpx.Client, records: List[Dict[str, Any]], **body: Any) -> str:
    return _start(PIPELINE, {"records": records}, **body)


def _start(pipeline: str, params: Dict[str, Any], **body: Any) -> str:
    """Runs are started on the manager, as every e2e test starts them; what is under test
    here, the history, is read through the API."""
    response = httpx.post(
        f"{REFLOW_MANAGER_URL}/run",
        json={"pipeline_name": pipeline, "runtime_params": params, **body},
        timeout=60,
    )
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _ended(api: httpx.Client, execution_id: str, max_wait: float = 120) -> Dict[str, Any]:
    deadline = time.time() + max_wait
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = api.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not end: {stats}")


def _eventually(read: Callable[[], Any], accept: Callable[[Any], bool], timeout: float = 60) -> Any:
    """``read()`` once ``accept`` takes it (the sync copies a run about a second after it
    ends); the last answer fails the caller's assertion otherwise."""
    deadline = time.time() + timeout
    answer = read()
    while not accept(answer) and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        answer = read()
    return answer


def _get(api: httpx.Client, path: str, **params: Any) -> Dict[str, Any]:
    response = api.get(path, params=params)
    assert response.status_code == 200, f"{path}: {response.status_code} {response.text}"
    return dict(response.json())


def _copied(execution_id: str) -> List[Dict[str, Any]]:
    """The run's Postgres jobs, once the run, its jobs and their steps are in ClickHouse."""
    jobs = _postgres_jobs(execution_id)
    wait_until_copied([execution_id])
    wait_until_copied([j["job_id"] for j in jobs], "job_outcomes", "job_id")
    with_steps = [j["job_id"] for j in jobs if j["steps"]]
    wait_until_copied(with_steps, "job_steps", "job_id")
    return jobs


class Finished:
    """One run of every outcome, ended and copied: three jobs of two records."""

    def __init__(self, api: httpx.Client) -> None:
        self.since = (_now() - timedelta(seconds=5)).isoformat()
        self.execution_id = _run(
            api,
            [
                {"id": 1},
                {"id": 2, "drop": True},
                {"id": 3, "fail": True},
                {"id": 4},
                {"id": 5, "skip": True},
                {"id": 6},
            ],
        )
        self.stats = _ended(api, self.execution_id)
        jobs = _copied(self.execution_id)
        self.by_state = {
            ("skipped" if j["state"] == "completed" and j["skip_reason"] else j["state"]): j[
                "job_id"
            ]
            for j in jobs
        }


@pytest.fixture(scope="module")
def finished(api: httpx.Client) -> Finished:
    run = Finished(api)
    assert run.stats["state"] == "failed"
    assert sorted(run.by_state) == ["completed", "failed", "skipped"]
    return run


def _mine(api: httpx.Client, finished: Finished) -> Dict[str, Any]:
    listed = _get(api, "/analytics/pipelines", **{"from": finished.since})["pipelines"]
    [mine] = [p for p in listed if p["pipeline"] == PIPELINE]
    return dict(mine)


def test_a_pipeline_whose_runs_had_no_job_has_no_durations(api: httpx.Client) -> None:
    """No job, so no row to take a percentile of: the API says null, not a number."""
    since = (_now() - timedelta(seconds=5)).isoformat()
    execution_id = _start("e2e_analytics_idle", {})
    stats = _ended(api, execution_id)
    assert (stats["state"], stats["no_data"]) == ("completed", True)
    wait_until_copied([execution_id])

    listed = _get(api, "/analytics/pipelines", **{"from": since})["pipelines"]
    [idle] = [p for p in listed if p["pipeline"] == "e2e_analytics_idle"]
    assert idle["runs"] >= 1 and idle["jobs"] == 0
    assert (idle["job_p50_ms"], idle["job_p95_ms"]) == (None, None)
    assert idle["success_rate"] == 1.0  # of its runs: each completed


class TestAFinishedRun:
    def test_its_pipelines_runs_and_jobs(self, api: httpx.Client, finished: Finished) -> None:
        mine = _mine(api, finished)
        assert mine["runs"] >= 1 and mine["runs_by_state"]["failed"] >= 1
        assert mine["jobs"] >= 3 and mine["last_run_at"] is not None
        assert mine["job_p95_ms"] >= mine["job_p50_ms"] >= 0
        assert sum(day["jobs"] for day in mine["daily_jobs"]) == mine["jobs"]
        assert 0 <= mine["success_rate"] < 1

    def test_the_overview_counts_its_jobs(self, api: httpx.Client, finished: Finished) -> None:
        overview = _get(api, "/analytics/overview", **{"from": finished.since})
        by_outcome = overview["jobs_by_outcome"]
        assert min(by_outcome[o] for o in ("completed", "failed", "skipped")) >= 1
        # A job cancelled before it ran, by a test beside this one, is no job that ended by running.
        assert overview["jobs"] == sum(by_outcome.values()) - by_outcome.get("cancelled", 0)
        assert overview["failures"] == by_outcome["failed"]
        by_hour = sum(sum(h["jobs"].values()) for h in overview["hourly"])
        assert by_hour == sum(by_outcome.values())
        assert (
            PIPELINE in [p["pipeline"] for p in overview["top_failing"]]
            or len(overview["top_failing"]) == 10
        )

    def test_jobs_over_time_from_the_jobs_and_from_the_rollup(
        self, api: httpx.Client, finished: Finished
    ) -> None:
        path = f"/analytics/pipelines/{PIPELINE}/timeseries"
        # under an hour: the jobs themselves, so exactly what ended since the run began
        fine = _get(api, path, metric="jobs", interval="5m", **{"from": finished.since})
        assert sum(p["value"] for p in fine["points"]) >= 3
        failures = _get(api, path, metric="failures", interval="5m", **{"from": finished.since})
        records = _get(api, path, metric="records_out", interval="5m", **{"from": finished.since})
        mine = [e for e in _history(api, finished.since) if e["state"] in TERMINAL]
        assert sum(p["value"] for p in records["points"]) == sum(e["records_out"] for e in mine)
        assert sum(p["value"] for p in failures["points"]) >= 1
        # an hour or more: the hourly rollup holds the same jobs
        hourly = _get(api, path, metric="jobs", interval="1h", **{"from": finished.since})
        assert sum(p["value"] for p in hourly["points"]) >= sum(p["value"] for p in fine["points"])
        slow = _get(api, path, metric="p95_duration", interval="1d", **{"from": finished.since})
        assert slow["points"] and all(p["value"] >= 0 for p in slow["points"])

    def test_its_errors(self, api: httpx.Client, finished: Finished) -> None:
        answer = _get(api, f"/analytics/pipelines/{PIPELINE}/errors", **{"from": finished.since})
        [error] = [e for e in answer["errors"] if e["error_type"] == "KeyError"]
        assert error["failures"] >= 1 and error["failed_jobs"] >= 1 and error["runs"] >= 1
        assert "missing_field" in error["sample_message"]
        assert error["first_seen"] <= error["last_seen"]
        path = f"/analytics/pipelines/{PIPELINE}/errors"
        parted = _get(api, path, parts=6, **{"from": finished.since})["errors"]
        [error] = [e for e in parted if e["error_type"] == "KeyError"]
        assert len(error["over_time"]) == 6 and sum(error["over_time"]) == error["failures"]

    def test_its_errors_among_every_pipelines(self, api: httpx.Client, finished: Finished) -> None:
        answer = _get(api, "/analytics/errors", parts=6, **{"from": finished.since})
        [error] = [e for e in answer["errors"] if e["error_type"] == "KeyError"]
        assert PIPELINE in error["pipelines"] and error["failed_jobs"] >= 1
        assert len(error["over_time"]) == 6 and sum(error["over_time"]) == error["failures"]
        mine = _mine(api, finished)  # its failed attempts, not all of them
        assert 1 <= mine["failures"] < mine["jobs"]
        # Over the last 20 days, all of them are in the last of ten parts.
        long_ago = (_now() - timedelta(days=20)).isoformat()
        wide = _get(api, "/analytics/errors", parts=10, **{"from": long_ago})
        [error] = [e for e in wide["errors"] if e["error_type"] == "KeyError"]
        assert error["over_time"][-1] == error["failures"] >= 1

    def test_a_longer_range_holds_every_error_type_of_a_shorter_one(
        self, api: httpx.Client
    ) -> None:
        """Sixty types that failed often weeks ago do not push out one that failed once
        yesterday. The rows are written here: no run of a test ends weeks ago."""
        pipeline = f"e2e_many_error_types_{uuid.uuid4().hex[:8]}"
        rare = f"Rare{uuid.uuid4().hex[:8]}"
        query(
            f"INSERT INTO {DATABASE}.job_outcomes (job_id, execution_id, pipeline_name, outcome, "
            "state, error_type, created_at, completed_at) "
            "SELECT concat({pipeline:String}, '-', toString(number)), {pipeline:String}, "
            "{pipeline:String}, 'failed', 'failed', "
            "if(number = 0, {rare:String}, concat('Often', toString(number % 60))), at, at "
            "FROM (SELECT number, now64(3) - toIntervalDay(if(number = 0, 1, 20)) AS at "
            "FROM numbers(301))",
            pipeline=pipeline,
            rare=rare,
        )
        for path in ("/analytics/errors", f"/analytics/pipelines/{pipeline}/errors"):
            week, month = (
                {
                    e["error_type"]: e["failures"]
                    for e in _get(
                        api, path, **{"from": (_now() - timedelta(days=days)).isoformat()}
                    )["errors"]
                }
                for days in (7, 29)
            )
            assert week[rare] == month[rare] == 1
            assert set(week) <= set(month)
        assert len(month) == 61

    def test_the_runs_active_in_a_range(self, api: httpx.Client, finished: Finished) -> None:
        def listed(active_since: str) -> bool:
            page = _get(
                api,
                "/analytics/executions",
                pipeline=PIPELINE,
                active_since=active_since,
                **{"from": finished.since},
            )
            return finished.execution_id in [e["execution_id"] for e in page["executions"]]

        assert listed(finished.since)
        assert not listed((_now() + timedelta(hours=1)).isoformat())

    def test_its_steps(self, api: httpx.Client, finished: Finished) -> None:
        answer = _get(api, f"/analytics/pipelines/{PIPELINE}/steps", **{"from": finished.since})
        steps = {s["step"]: s for s in answer["steps"]}
        price = steps["e2e_history_price"]
        assert price["mode"] == "per_record"
        assert price["records_in"] - price["records_out"] == price["records_skipped"] >= 1
        assert 0 < price["skip_rate"] <= 0.5
        assert price["p99_ms"] >= price["p95_ms"] >= price["p50_ms"] >= 0
        assert steps["e2e_history_stamp"]["records_skipped"] == 0
        p95 = [s["p95_ms"] for s in answer["steps"]]
        assert p95 == sorted(p95, reverse=True)

    def test_why_records_and_jobs_were_skipped(self, api: httpx.Client, finished: Finished) -> None:
        answer = _get(
            api, f"/analytics/pipelines/{PIPELINE}/skip-reasons", **{"from": finished.since}
        )
        [record] = answer["records"]
        assert (record["step"], record["reason"]) == ("e2e_history_price", "no price")
        [job] = answer["jobs"]
        assert (job["step"], job["reason"]) == (None, "asked to skip")
        assert record["count"] >= 1 and job["count"] >= 1

    def test_the_runs_breakdown(self, api: httpx.Client, finished: Finished) -> None:
        detail = _get(api, f"/analytics/executions/{finished.execution_id}")
        execution = detail["execution"]
        assert (execution["state"], execution["source"]) == ("failed", "history")
        assert (execution["pipeline_name"], execution["triggered_by"]) == (PIPELINE, "api")
        assert execution["total_jobs"] == 3 and execution["mode"] == "local"
        # the totals history keeps are the ones Postgres reports
        assert execution["records_in"] == finished.stats["records_in"]
        for count in ("jobs_completed", "jobs_failed", "records_skipped"):
            assert execution[count] == finished.stats[count], count
        # completed as the run's row counts it: the job dropped by SkipJob included
        assert (execution["jobs_completed"], execution["jobs_failed"]) == (2, 1)
        assert execution["records_out"] == finished.stats["records_out"]
        assert detail["jobs_by_outcome"] == {"completed": 1, "failed": 1, "skipped": 1}
        assert detail["failures"] == 1
        spread = detail["durations"]
        assert spread["min_ms"] <= spread["p50_ms"] <= spread["p99_ms"] <= spread["max_ms"]
        slowest = detail["slowest_jobs"]
        assert sorted(j["job_id"] for j in slowest) == sorted(finished.by_state.values())
        assert slowest[0]["duration_ms"] == spread["max_ms"]

    def test_its_jobs_filtered_and_paged(self, api: httpx.Client, finished: Finished) -> None:
        path = f"/analytics/executions/{finished.execution_id}/jobs"
        failed = _get(api, path, outcome="failed", error_type="KeyError")
        assert [j["job_id"] for j in failed["jobs"]] == [finished.by_state["failed"]]
        assert failed["next_cursor"] is None
        assert "missing_field" in failed["jobs"][0]["error_message"]
        assert _get(api, path, outcome="failed", error_type="ValueError")["jobs"] == []

        first = _get(api, path, limit=2)
        assert len(first["jobs"]) == 2 and first["next_cursor"]
        last = _get(api, path, limit=2, cursor=first["next_cursor"])
        assert len(last["jobs"]) == 1 and last["next_cursor"] is None
        paged = [j["job_id"] for j in first["jobs"] + last["jobs"]]
        assert sorted(paged) == sorted(finished.by_state.values())
        ended = [j["completed_at"] for j in first["jobs"] + last["jobs"]]
        assert ended == sorted(ended, reverse=True)
        skipped = _get(api, path, outcome="skipped")["jobs"]
        assert [j["skip_reason"] for j in skipped] == ["asked to skip"]
        misspelt = api.get(path, params={"outcome": "done"})
        assert misspelt.status_code == 422 and "outcome is one of" in misspelt.json()["detail"]

    def test_a_jobs_attempts_with_their_steps(self, api: httpx.Client, finished: Finished) -> None:
        job_id = finished.by_state["completed"]
        found = _get(api, f"/analytics/jobs/{job_id}")
        [attempt] = found["attempts"]
        assert (attempt["outcome"], attempt["execution_id"]) == ("completed", finished.execution_id)
        assert (attempt["records_input"], attempt["records_output"]) == (2, 1)
        assert attempt["records_skipped"] == 1 and attempt["error_history"] == []
        assert [
            (s["index"], s["name"], s["records_in"], s["records_out"]) for s in attempt["steps"]
        ] == [
            (0, "e2e_history_check", 2, 2),
            (1, "e2e_history_price", 2, 1),
            (2, "e2e_history_stamp", 1, 1),
        ]
        assert attempt["steps"][1]["skip_reasons"] == {"no price": 1}
        # with its run named, the same job by the tables' keys
        keyed = _get(api, f"/analytics/jobs/{job_id}", execution_id=finished.execution_id)
        assert keyed == found
        failed = _get(api, f"/analytics/jobs/{finished.by_state['failed']}")["attempts"][0]
        assert failed["error_type"] == "KeyError" and "KeyError" in failed["error_traceback"]


def _history(api: httpx.Client, since: str, **params: Any) -> List[Dict[str, Any]]:
    """Every run of the pipeline created since, through every page."""
    rows: List[Dict[str, Any]] = []
    cursor: Optional[str] = None
    while True:
        extra = {"cursor": cursor} if cursor else {}
        page = _get(
            api, "/analytics/executions", pipeline=PIPELINE, **{"from": since}, **params, **extra
        )
        rows += page["executions"]
        cursor = page["next_cursor"]
        if cursor is None:
            return rows


class TestTheList:
    def test_an_open_run_is_live_and_once_copied_it_is_history(
        self, api: httpx.Client, finished: Finished
    ) -> None:
        since = (_now() - timedelta(seconds=5)).isoformat()
        # 12 jobs at 30 a minute: open long enough to be seen and paused
        execution_id = _run(api, [{"id": i} for i in range(24)], rate_limit=30.0)
        paused = api.post(f"/executions/{execution_id}/pause")
        assert paused.status_code == 200, paused.text
        [row] = [e for e in _history(api, since) if e["execution_id"] == execution_id]
        assert (row["source"], row["state"], row["completed_at"]) == ("live", "paused", None)
        assert [e["execution_id"] for e in _history(api, since, state="paused")] == [execution_id]
        # a second open run: the two are paged from Postgres, one a page, newest first
        second = _run(api, [{"id": i} for i in range(24)], rate_limit=30.0)
        assert api.post(f"/executions/{second}/pause").status_code == 200
        paged = _history(api, since, state="paused", limit=1)
        assert [(e["execution_id"], e["source"]) for e in paged] == [
            (second, "live"),
            (execution_id, "live"),
        ]
        assert api.post(f"/executions/{second}/cancel").status_code == 200

        # History holding an older end of a run that is open again (what /retry-failed
        # leaves until the run ends and is copied anew): asked for failed runs, the list
        # does not show the open run by that old state. The copy is written here, so the
        # run stays open for as long as the test looks.
        query(
            f"INSERT INTO {DATABASE}.executions SELECT * REPLACE("
            "{id:String} AS execution_id, "
            "parseDateTime64BestEffort({created:String}, 3, 'UTC') AS created_at, "
            "now64(3) - INTERVAL 1 HOUR AS synced_at) "
            f"FROM {DATABASE}.executions FINAL WHERE execution_id = {{copied:String}}",
            id=execution_id,
            created=row["created_at"],
            copied=finished.execution_id,
        )
        [held] = query(
            f"SELECT state FROM {DATABASE}.executions FINAL WHERE execution_id = {{id:String}}",
            id=execution_id,
        )
        assert held["state"] == "failed"
        assert execution_id not in [e["execution_id"] for e in _history(api, since, state="failed")]
        [still] = [e for e in _history(api, since) if e["execution_id"] == execution_id]
        assert (still["source"], still["state"]) == ("live", "paused")
        assert _history(api, since, state="completed,failed", triggered_by="schedule") == []

        cancelled = api.post(f"/executions/{execution_id}/cancel")
        assert cancelled.status_code == 200, cancelled.text
        assert _ended(api, execution_id)["state"] == "cancelled"

        def mine() -> List[Dict[str, Any]]:
            return [e for e in _history(api, since) if e["execution_id"] == execution_id]

        rows = _eventually(mine, lambda found: [e["source"] for e in found] == ["history"])
        assert [(e["source"], e["state"]) for e in rows] == [("history", "cancelled")]
        assert rows[0]["completed_at"] is not None

    def test_pages_hold_every_run_once_newest_first(
        self, api: httpx.Client, finished: Finished
    ) -> None:
        since = _now().isoformat()  # the host's clock is the containers'
        made = [_run(api, [{"id": i}]) for i in range(3)]
        for execution_id in made:
            assert _ended(api, execution_id)["state"] == "completed"
        whole = _history(api, since, limit=200)
        paged = _history(api, since, limit=2)
        assert [e["execution_id"] for e in paged] == [e["execution_id"] for e in whole]
        assert sorted(e["execution_id"] for e in whole) == sorted(made)
        created = [e["created_at"] for e in whole]
        assert created == sorted(created, reverse=True)
        # the run that ended before this test is not in its range
        assert finished.execution_id not in [e["execution_id"] for e in whole]

    def test_a_copied_run_still_says_its_failed_records_and_its_reason(
        self, api: httpx.Client
    ) -> None:
        """What ClickHouse has no column for is Postgres's, as before the run was copied."""
        pipeline = "e2e_failed_records"
        since = _now().isoformat()  # not before: the last test's runs are that near
        marker = f"copied-{uuid.uuid4().hex[:10]}"
        execution_id = _start(pipeline, {"marker": marker, "bad": [2, 6]}, reason="Month end")
        assert _ended(api, execution_id)["records_failed"] == 2
        wait_until_copied([execution_id])

        def row() -> Dict[str, Any]:
            page = _get(api, "/analytics/executions", pipeline=pipeline, **{"from": since})
            [only] = [e for e in page["executions"] if e["execution_id"] == execution_id]
            return dict(only)

        listed = _eventually(row, lambda found: found["source"] == "history")
        assert listed["source"] == "history"
        assert (listed["records_failed"], listed["reason"]) == (2, "Month end")


class TestARetriedFailure:
    def test_the_time_before_the_retry_is_no_part_of_how_long_it_took(
        self, api: httpx.Client
    ) -> None:
        since = _now().isoformat()  # not before: the last test's runs are that near
        # A job that completes and one that fails.
        execution_id = _run(api, [{"id": 1}, {"id": 2}, {"id": 3, "fail": True}])
        first = _ended(api, execution_id)
        assert first["idle_periods"] == []
        _copied(execution_id)
        longer = _run(api, [{"id": 1, "seconds": 4}])
        other = _ended(api, longer)
        # The first has lain ended for as long as the other ran, and more.
        assert api.post(f"/executions/{execution_id}/retry-failed").status_code == 200
        last = _ended(api, execution_id)
        [idle] = last["idle_periods"]
        assert idle["ended_at"][:23] == first["completed_at"][:23]
        assert other["completed_at"] < idle["reopened_at"] <= last["completed_at"]
        ran = {
            "state": "failed",
            "total_jobs": 2,
            "jobs_completed": 1,
            "jobs_failed": 1,
            "jobs_requeued": 1,
        }
        assert ran.items() <= idle.items(), idle
        wait_until_copied([execution_id, longer])

        asked = {"pipeline": PIPELINE, "sort": "duration", "order": "asc"}
        shown = _get(api, "/executions/page", since=since, **asked)["items"]
        assert [r["execution_id"] for r in shown] == [execution_id, longer]
        copied = _get(api, "/analytics/executions", **{"from": since}, **asked)["executions"]
        assert [r["execution_id"] for r in copied] == [execution_id, longer]
        # ClickHouse has no column for it: the list has it from Postgres.
        assert [r["source"] for r in copied] == ["history", "history"]
        [kept] = copied[0]["idle_periods"]
        assert _utc(kept["reopened_at"]) == _utc(idle["reopened_at"])
        assert ran.items() <= kept.items(), kept

    def test_a_retry_while_other_jobs_still_run_lies_ended_for_no_time(
        self, api: httpx.Client
    ) -> None:
        # Two jobs alike: whichever goes first has failed while the other still runs.
        job = [{"seconds": 8}, {"fail": True}]
        execution_id = _run(api, job + job)
        failed = _eventually(
            lambda: [j["state"] for j in _postgres_jobs(execution_id)], lambda s: "failed" in s
        )
        assert "failed" in failed
        assert api.get(f"/executions/{execution_id}/stats").json()["state"] == "running"
        # force: the retry must not wait for the history sync, which is not tested here
        retried = api.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
        assert (retried.status_code, retried.json()["requeued"]) == (200, 1), retried.text
        ended = _ended(api, execution_id)
        assert (ended["state"], ended["idle_periods"]) == ("failed", [])
        # Of a retry that still runs: part of that one, and each job counted once.
        for requeued in (2, 1):
            retried = api.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
            assert (retried.status_code, retried.json()["requeued"]) == (200, requeued)
            if requeued == 2:
                _eventually(
                    lambda: [j["state"] for j in _postgres_jobs(execution_id)],
                    lambda s: "failed" in s,
                )
        [retry] = _ended(api, execution_id)["idle_periods"]
        assert (retry["jobs_failed"], retry["jobs_requeued"]) == (2, 2), retry

    def test_it_is_two_failures_and_one_failed_job(self, api: httpx.Client) -> None:
        execution_id = _run(api, [{"id": 1, "fail": True}])
        assert _ended(api, execution_id)["state"] == "failed"
        [job] = _copied(execution_id)
        retried = api.post(f"/executions/{execution_id}/retry-failed")
        assert retried.status_code == 200, retried.text

        def attempts() -> List[Dict[str, Any]]:
            answer = api.get(f"/analytics/jobs/{job['job_id']}")
            return list(answer.json()["attempts"]) if answer.status_code == 200 else []

        found = _eventually(attempts, lambda rows: len(rows) == 2)
        assert [a["outcome"] for a in found] == ["failed", "failed"]
        assert found[0]["completed_at"] > found[1]["completed_at"]
        assert _ended(api, execution_id)["state"] == "failed"
        detail = _eventually(
            lambda: _get(api, f"/analytics/executions/{execution_id}"),
            lambda answer: answer["failures"] == 2,
        )
        assert (detail["failures"], detail["jobs_by_outcome"]) == (2, {"failed": 1})

    def test_a_job_that_failed_with_two_types_counts_under_its_last(
        self, api: httpx.Client
    ) -> None:
        """The types of a pipeline add up to its failed jobs: it was in both."""
        pipeline = "e2e_analytics_two_errors"
        since = (_now() - timedelta(seconds=5)).isoformat()
        execution_id = _start(pipeline, {"run": f"two-errors-{uuid.uuid4().hex[:8]}"})
        assert _ended(api, execution_id)["state"] == "failed"
        _copied(execution_id)

        def types(**until: str) -> Dict[str, Any]:
            path = f"/analytics/pipelines/{pipeline}/errors"
            errors = _get(api, path, **{"from": since}, **until)["errors"]
            return {e["error_type"]: (e["failures"], e["failed_jobs"]) for e in errors}

        between = _now().isoformat()
        assert types() == {"DestinationError": (1, 1)}
        assert api.post(f"/executions/{execution_id}/retry-failed").status_code == 200
        found = _eventually(types, lambda t: len(t) == 2)
        assert found == {"DestinationError": (1, 0), "PermanentDestinationError": (1, 1)}
        # Of a range before the retry, its failure there; as a failed job it is where it ended last.
        assert types(to=between) == {"DestinationError": (1, 0)}

        # The history counts the job once, as Postgres does.
        def failures(**until: str) -> List[int]:
            listed = _get(api, "/analytics/pipelines", **{"from": since}, **until)["pipelines"]
            return [p["failures"] for p in listed if p["pipeline"] == pipeline]

        counted = _get(api, "/stats/timeline", since=since, step=60)["pipelines"]
        [in_postgres] = [p["failed"] for p in counted if p["pipeline"] == pipeline]
        assert failures() == [in_postgres] == [1]


class TestAJobRetriedByItsPipeline:
    def test_its_earlier_errors_are_on_the_attempt(self, api: httpx.Client) -> None:
        """``job_retry`` retried the job and it then completed: one attempt in history,
        carrying the error it met first, with when."""
        execution_id = _start(
            "e2e_gaps_retry", {"run": f"api-retry-{uuid.uuid4().hex[:8]}", "fail_first": 1}
        )
        assert _ended(api, execution_id)["state"] == "completed"
        [job] = _copied(execution_id)
        [attempt] = _get(api, f"/analytics/jobs/{job['job_id']}")["attempts"]
        assert (attempt["outcome"], attempt["retry_count"]) == ("completed", 1)
        [earlier] = attempt["error_history"]
        assert earlier["type"] and earlier["message"] and earlier["at"] is not None
        assert earlier["at"] <= attempt["completed_at"]

    def test_every_attempt_of_it_is_a_failure(self, api: httpx.Client) -> None:
        """One job that fails and works on its second try, then one that fails all three:
        four failures of one failed job, which is the job to open."""
        pipeline = "e2e_gaps_retry"
        since = _now().isoformat()  # not before: the last test's run is that near
        works = _start(pipeline, {"run": f"works-{uuid.uuid4().hex[:8]}", "fail_first": 1})
        assert _ended(api, works)["state"] == "completed"
        _copied(works)

        def error() -> Dict[str, Any]:
            path = f"/analytics/pipelines/{pipeline}/errors"
            [only] = _get(api, path, **{"from": since})["errors"]
            return dict(only)

        first = error()
        assert (first["failures"], first["failed_jobs"]) == (1, 0)
        assert (first["sample_job_id"], first["sample_execution_id"]) == (None, None)
        assert first["sample_message"] and sum(first["over_time"]) == 1

        fails = _start(pipeline, {"run": f"fails-{uuid.uuid4().hex[:8]}", "fail_first": 9})
        assert _ended(api, fails)["state"] == "failed"
        [job] = _copied(fails)
        both = error()
        assert (both["failures"], both["failed_jobs"], both["runs"]) == (4, 1, 2)
        assert (both["sample_job_id"], both["sample_execution_id"]) == (job["job_id"], fails)
        assert sum(both["over_time"]) == 4
        for execution_id, failures in ((works, 1), (fails, 3)):
            detail = _get(api, f"/analytics/executions/{execution_id}")
            assert detail["failures"] == failures
        # Beside its jobs, a job is what it ended as.
        [mine] = [
            p
            for p in _get(api, "/analytics/pipelines", **{"from": since})["pipelines"]
            if p["pipeline"] == pipeline
        ]
        assert mine["failures"] <= mine["jobs"]

    def test_what_a_row_keeps_of_its_failures_is_counted_once(self, api: httpx.Client) -> None:
        """Rows no short run ends in, written here, each with the type and the minute of the
        failures its history has (0: no time, as older releases wrote them)."""
        run = f"kept-{uuid.uuid4().hex[:12]}"
        began = _now().replace(microsecond=0) - timedelta(hours=5)

        def stamp(minutes: int, millis: int = 0) -> str:
            at = began + timedelta(minutes=minutes)
            return f"'{at:%Y-%m-%d %H:%M:%S}.{millis:03}'"

        def ended(
            job: str, outcome: str, minutes: int, error: str, retries: int, *kept: Tuple[int, str]
        ) -> None:
            """The row is written a moment after the failure it ended with was noted."""
            history = ",".join(
                f"('{kind}','{kind} of {job} at {at}',{stamp(at) if at else 'NULL'})"
                for at, kind in kept
            )
            query(
                f"INSERT INTO {DATABASE}.job_outcomes (job_id, execution_id, pipeline_name, "
                "outcome, state, error_type, error_message, retry_count, error_history, "
                f"created_at, completed_at) SELECT '{run}-{job}', '{run}', '{run}', '{outcome}', "
                f"'{outcome}', '{error}', '{error} of {job} at {minutes}', {retries}, "
                f"[{history}], {stamp(0)}, {stamp(minutes, 40)}"
            )

        query(
            f"INSERT INTO {DATABASE}.executions (execution_id, pipeline_name, state, total_jobs, "
            f"created_at, completed_at) SELECT '{run}', '{run}', 'failed', 8, {stamp(0)}, "
            f"{stamp(200)}"
        )
        # Failed with B after an A: the B is in its history and its row.
        ended("two", "failed", 20, "B", 1, (10, "A"), (20, "B"))
        # Failed eight times: its history has the last five, of which the row's own is one.
        ended("many", "failed", 80, "B", 7, (40, "A"), (50, "A"), (60, "A"), (70, "A"), (80, "B"))
        # Its worker was lost on the second try: that failure is in the row alone.
        ended("lost", "failed", 20, "A", 1, (10, "A"))
        # Cancelled while it waited for its third try.
        ended("cancelled", "cancelled", 30, "", 2, (10, "A"), (20, "A"))
        # A parked job, retried by hand, keeps its history, and then failed once more.
        ended("parked", "failed", 20, "B", 1, (10, "A"), (20, "B"))
        ended("parked", "completed", 40, "", 2, (10, "A"), (20, "B"), (30, "A"))
        # Worked at last, after the others failed: the newest A, and the only C.
        ended("worked", "completed", 110, "", 2, (90, "A"), (100, "C"))
        # Rows from before the times were kept.
        ended("old", "completed", 40, "", 2, (0, "A"), (0, "B"))

        def counted(**window: str) -> Dict[str, Any]:
            asked = {"from": began.isoformat(), **window}
            path = f"/analytics/pipelines/{run}/errors"
            errors = _get(api, path, **asked)["errors"]
            everywhere = _get(api, "/analytics/errors", **asked)["errors"]
            for error in errors:
                [same] = [e for e in everywhere if e["error_type"] == error["error_type"]]
                assert same["failures"] >= error["failures"] and run in same["pipelines"]
            return {e["error_type"]: e for e in errors}

        def sample(error: Dict[str, Any]) -> Tuple[Any, ...]:
            return tuple(error[f"sample_{it}"] for it in ("message", "job_id", "execution_id"))

        found = counted()
        counts = {kind: (e["failures"], e["failed_jobs"]) for kind, e in found.items()}
        #  two + many + lost + cancelled + parked + worked + old
        assert counts == {
            "A": (1 + 4 + 2 + 2 + 2 + 1 + 1, 1),
            "B": (1 + 1 + 0 + 0 + 1 + 0 + 1, 2),
            "C": (1, 0),
        }
        # One failure, of a job that is still failed: not the newer one of a job that worked.
        assert sample(found["A"]) == ("A of lost at 20", f"{run}-lost", run)
        assert sample(found["B"]) == ("B of many at 80", f"{run}-many", run)
        assert sample(found["C"]) == ("C of worked at 100", None, None)
        # Each at its own time. Four jobs had failed by minute 15, and all of them ended later.
        early = counted(to=(began + timedelta(minutes=15)).isoformat())
        assert {k: (e["failures"], e["failed_jobs"]) for k, e in early.items()} == {"A": (4, 0)}
        # The run has the number of them all: 2 + 8 + 2 + 2 + 3 + 2 + 2.
        assert _get(api, f"/analytics/executions/{run}")["failures"] == 21


class TestAJobThatEndedAgain:
    def test_a_job_that_ended_again_is_counted_by_its_last_ending(self, api: httpx.Client) -> None:
        """Rows weeks old, written here, at a time no other test has jobs of. ``failed`` is the
        only ending a job has another one after (``/retry-failed``)."""
        pipeline = f"counted-{uuid.uuid4().hex[:12]}"
        began = (_now() - timedelta(days=26)).replace(minute=0, second=0, microsecond=0)

        def at(hour: int, minute: int = 0) -> datetime:
            return began + timedelta(hours=hour, minutes=minute)

        def overview(until: datetime) -> Dict[str, Any]:
            asked = {"from": at(0, 10).isoformat(), "to": until.isoformat()}
            return _get(api, "/analytics/overview", **asked)

        end, later = at(4, 40), at(32)
        before = {until: overview(until) for until in (end, later)}
        endings = [
            # job, outcome, hour it ended in (at 20 minutes past), records sent
            ("worked", "failed", 0, 5),
            ("worked", "failed", 2, 1),
            ("worked", "completed", 4, 7),
            ("failed", "failed", 0, 0),
            ("failed", "failed", 3, 2),
            ("cancelled", "failed", 1, 0),
            ("cancelled", "cancelled", 3, 0),
            ("once", "completed", 0, 10),
            ("after", "failed", 1, 3),
            ("after", "completed", 30, 4),
        ]
        for job, outcome, hour, records in endings:
            query(
                f"INSERT INTO {DATABASE}.job_outcomes (job_id, execution_id, pipeline_name, "
                "outcome, state, error_type, records_output, duration_ms, created_at, completed_at)"
                f" SELECT '{pipeline}-{job}', '{pipeline}', '{pipeline}', '{outcome}', '{outcome}',"
                f" if('{outcome}' = 'failed', 'KeyError', ''), {records}, 5,"
                f" '{at(0):%Y-%m-%d %H:%M:%S}', '{at(hour, 20):%Y-%m-%d %H:%M:%S}'"
            )

        def added(until: datetime, number: str) -> int:
            return int(overview(until)[number]) - int(before[until][number])

        # worked, failed and once; "after" ended last after the range, so it is not in it.
        assert [added(end, n) for n in ("jobs", "failures", "records_out")] == [3, 1, 19]
        assert [added(later, n) for n in ("jobs", "failures", "records_out")] == [4, 1, 23]
        found = overview(end)
        assert {"pipeline": pipeline, "failures": 1} in found["top_failing"]

        def of_hour(hour: int, outcome: str) -> int:
            """Jobs this test added to an hour."""
            new, old = (
                sum(h["jobs"].get(outcome, 0) for h in o["hourly"] if h["hour"] == stamp)
                for stamp in [at(hour).isoformat()]
                for o in (found, before[end])
            )
            return new - old

        outcomes = ("completed", "failed", "cancelled")
        assert [[of_hour(h, o) for o in outcomes] for h in range(5)] == [
            [1, 0, 0],
            [0, 0, 0],
            [0, 0, 0],
            [0, 1, 1],
            [1, 0, 0],
        ]

        asked = {"from": at(0, 10).isoformat(), "to": end.isoformat()}
        [listed] = [
            p
            for p in _get(api, "/analytics/pipelines", **asked)["pipelines"]
            if p["pipeline"] == pipeline
        ]
        assert (listed["jobs"], listed["failures"]) == (3, 1)
        errors = _get(api, f"/analytics/pipelines/{pipeline}/errors", **asked)["errors"]
        assert [(e["failures"], e["failed_jobs"]) for e in errors] == [(6, 1)]

        for interval, past in (("1h", 0), ("15m", 15)):

            def points(metric: str) -> Dict[datetime, float]:
                path = f"/analytics/pipelines/{pipeline}/timeseries"
                answer = _get(api, path, metric=metric, interval=interval, **asked)
                return {_utc(p["at"]): p["value"] for p in answer["points"]}

            first, third, fourth = at(0, past), at(3, past), at(4, past)
            assert points("jobs") == {first: 1, third: 1, fourth: 1}
            assert points("failures") == {third: 1}
            assert points("records_out") == {first: 10, third: 2, fourth: 7}
            # the time jobs took is of every ending, also of one that was retried
            assert points("p95_duration") == {at(hour, past): 5 for hour in range(5)}


def _pages(api: httpx.Client, path: str, **params: Any) -> List[Dict[str, Any]]:
    """Every run of a list, two to a page."""
    rows: List[Dict[str, Any]] = []
    while True:
        answer = api.get(path, params={**params, "limit": 2})
        assert answer.status_code == 200, answer.text
        page = answer.json()
        rows += page["items" if path == "/executions/page" else "executions"]
        if page["next_cursor"] is None:
            return rows
        params["cursor"] = page["next_cursor"]


class TestTheListsOfRuns:
    """The Executions page of the console: filters, order and counts are of every run, in
    Postgres and in ClickHouse, not of the page shown."""

    PIPELINES = [PIPELINE, "e2e_analytics_idle", "e2e_traces"]

    @pytest.fixture(scope="class")
    def runs(self, api: httpx.Client) -> Iterator[Dict[str, Any]]:
        since = _now().isoformat()  # not before: the last test's runs are that near
        ended = {
            "one": _run(api, [{"id": 1}]),
            "failed": _run(api, [{"id": n, "fail": n > 4} for n in range(1, 7)]),
            "four": _run(api, [{"id": n} for n in range(1, 9)]),
            # The shortest once it has started, and the longest since it was asked for.
            "empty": _start("e2e_analytics_idle", {"wait_seconds": 8}),
        }
        rows = [_ended(api, execution_id) for execution_id in ended.values()]
        longest = max(_utc(r["completed_at"]) - _utc(r["created_at"]) for r in rows)
        wait_until_copied(list(ended.values()))
        # One run that Postgres has and the history has not: paused, so it stays open.
        params = {"run": f"open-{uuid.uuid4().hex[:8]}", "jobs": 60, "plan_seconds": 0.5}
        opened = _start("e2e_traces", params)
        run = f"{REFLOW_MANAGER_URL}/executions/{opened}"
        assert httpx.post(f"{run}/pause", timeout=60).status_code == 200
        stats = f"/executions/{opened}/stats"
        _eventually(lambda: _get(api, stats)["jobs_running"], lambda running: running == 0)
        # It lasts until now, so by now longer than any that ended.
        began = _utc(_get(api, stats)["created_at"])
        _eventually(lambda: _now() - began, lambda lasted: lasted > longest)
        yield {**ended, "open": opened, "since": since}
        assert httpx.post(f"{run}/cancel", timeout=60).status_code == 200

    @pytest.mark.parametrize("path", ["/executions/page", "/analytics/executions"])
    def test_any_order_lists_each_run_once(
        self, api: httpx.Client, runs: Dict[str, Any], path: str
    ) -> None:
        start = "since" if path == "/executions/page" else "from"
        asked = {"pipeline": self.PIPELINES, start: runs["since"]}
        name = {v: k for k, v in runs.items()}
        listed = {r["execution_id"]: r for r in _pages(api, path, **asked)}
        assert set(name) - {runs["since"]} <= set(listed)

        def value(row: Dict[str, Any], sort: str) -> Any:
            if sort == "duration":
                start_at = _utc(row["started_at"] or row["created_at"])
                end = row["completed_at"] and _utc(row["completed_at"])
                return (
                    (end or datetime.max.replace(tzinfo=timezone.utc)) - start_at
                ).total_seconds()
            column = {"pipeline": "pipeline_name", "jobs": "total_jobs"}.get(sort, sort)
            return row[column] or 0

        for sort in ("created_at", "pipeline", "jobs", "records_out", "duration"):
            for order in ("desc", "asc"):
                rows = _pages(api, path, sort=sort, order=order, **asked)
                ids = [r["execution_id"] for r in rows]
                assert sorted(ids) == sorted(listed), (sort, order)
                values = [
                    round(value(r, sort), 2) if sort == "duration" else value(r, sort) for r in rows
                ]
                assert values == sorted(values, reverse=order == "desc"), (sort, order)

    @pytest.mark.parametrize("path", ["/executions/page", "/analytics/executions"])
    def test_filters_and_counts_agree(
        self, api: httpx.Client, runs: Dict[str, Any], path: str
    ) -> None:
        start = "since" if path == "/executions/page" else "from"
        asked = {"pipeline": self.PIPELINES, start: runs["since"]}

        counted = f"{path.removesuffix('/page')}/counts"

        def ids(**params: Any) -> List[str]:
            found = [r["execution_id"] for r in _pages(api, path, **{**asked, **params})]
            counts = _get(api, counted, **{**asked, **params})
            assert counts["total"] == len(found), params
            return found

        everything = ids()
        assert ids(jobs="failed") == [runs["failed"]]
        assert ids(jobs="none") == [runs["empty"]]
        assert set(ids(jobs="failed,none")) == {runs["failed"], runs["empty"]}
        assert set(ids(jobs="some")) == set(everything) - {runs["empty"]}
        assert ids(id=runs["one"][:8].upper()) == [runs["one"]]
        assert ids(id="%") == []
        assert set(ids(pipeline=["e2e_analytics_idle", "e2e_traces"])) == {
            runs["empty"],
            runs["open"],
        }
        # Each filter's counts leave out that filter itself.
        counts = _get(api, counted, state="failed", **asked)
        # Tests of other files fail runs of their own pipelines meanwhile.
        own = {p: n for p, n in counts["pipelines"].items() if p in self.PIPELINES}
        assert counts["total"] == 1 and own == {PIPELINE: 1}
        assert sum(counts["states"].values()) == len(everything)
        assert counts["states"]["paused"] == 1
        assert counts["jobs"] == {"failed": 1, "none": 0, "some": 1}
        for wrong in ({"active_since": "1900-01-01T00:00:00"}, {"cursor": "no-cursor"}):
            assert api.get(path, params=wrong).status_code == 422, wrong
        for run_id, value in (("e1", 7), ("e\0", "2026-01-01")):
            parts = json.dumps(["created_at", True, value, run_id, "2026-01-01"]).encode()
            cursor = base64.urlsafe_b64encode(parts).decode()
            assert api.get(path, params={"cursor": cursor}).status_code == 422, value
        cursor = _get(api, path, sort="jobs", limit=1, **asked)["next_cursor"]
        refused = api.get(path, params={"sort": "duration", "cursor": cursor})
        assert refused.status_code == 422 and "another order" in refused.text

    def test_the_plain_list_goes_on_after_the_last_run_seen(
        self, api: httpx.Client, runs: Dict[str, Any]
    ) -> None:
        asked = {"pipeline": self.PIPELINES, "since": runs["since"]}
        newest = [r["execution_id"] for r in api.get("/executions", params=asked).json()]
        after = api.get("/executions", params={**asked, "before": newest[1]}).json()
        assert [r["execution_id"] for r in after] == newest[2:]
        assert api.get("/executions", params={"before": "no-such-run"}).status_code == 422

    def test_a_reopened_run_is_counted_once(self, api: httpx.Client) -> None:
        """``/retry-failed`` takes back a run that the history already has."""
        since = _now().isoformat()  # not before: the last test's runs are that near
        execution_id = _run(api, [{"id": 1}, {"id": 2, "fail": True}])
        assert _ended(api, execution_id)["state"] == "failed"
        _copied(execution_id)
        asked = {"pipeline": PIPELINE, "from": since}
        assert _get(api, "/analytics/executions/counts", **asked)["states"] == {"failed": 1}
        assert api.post(f"/executions/{execution_id}/retry-failed").status_code == 200
        for _ in range(20):
            counts = _get(api, "/analytics/executions/counts", **asked)
            assert counts["total"] == 1 and sum(counts["states"].values()) == 1, counts
            rows = _pages(api, "/analytics/executions", sort="duration", order="asc", **asked)
            assert [r["execution_id"] for r in rows] == [execution_id]
        assert _ended(api, execution_id)["state"] == "failed"

    def test_each_run_is_there_once_while_runs_end_are_copied_and_are_retried(
        self, api: httpx.Client
    ) -> None:
        """The list and the counts read Postgres and then ClickHouse, and a run that moved in
        between was counted twice or missing: asked all the while, every answer has them all."""
        since = _now().isoformat()  # not before: the last test's runs are that near
        made = sorted(_run(api, [{"id": 1}, {"id": 2, "fail": True}]) for _ in range(12))
        asked = {"pipeline": PIPELINE, "from": since}
        wrong: List[Any] = []
        answers = 0
        done = threading.Event()

        def watch(read: Callable[[httpx.Client], Any], right: Any) -> None:
            nonlocal answers
            with httpx.Client(base_url=API_URL, timeout=60.0) as client:
                while not done.is_set():
                    answer = read(client)
                    answers += 1
                    if answer != right:
                        wrong.append(answer)

        def total(client: httpx.Client) -> Any:
            return _get(client, "/analytics/executions/counts", **asked)["total"]

        def listed(client: httpx.Client) -> Any:
            rows = _get(client, "/analytics/executions", limit=200, **asked)["executions"]
            return sorted(r["execution_id"] for r in rows)

        with ThreadPoolExecutor(4) as pool:
            watching = [pool.submit(watch, total, len(made)) for _ in range(2)]
            watching += [pool.submit(watch, listed, made) for _ in range(2)]
            try:
                for _ in range(2):
                    for execution_id in made:
                        assert _ended(api, execution_id)["state"] == "failed"
                        _copied(execution_id)
                        retried = api.post(f"/executions/{execution_id}/retry-failed")
                        assert retried.status_code == 200, retried.text
                for execution_id in made:
                    assert _ended(api, execution_id)["state"] == "failed"
            finally:
                done.set()
            for one in watching:
                one.result()
        assert answers > 20 and wrong == []

    def test_a_page_is_full_while_a_run_of_it_is_retried(self, api: httpx.Client) -> None:
        """The copy of the retried run still says failed, and that it was the shorter one: each
        page goes on to the run after it."""
        since = _now().isoformat()  # not before: the last test's runs are that near
        older = _run(api, [{"id": 1, "seconds": 12}, {"id": 2, "fail": True}])
        ended = _ended(api, older)
        lasted = _utc(ended["completed_at"]) - _utc(ended["created_at"])
        # Its job runs for some seconds each time, so that it is running while the list is read.
        retried = _run(api, [{"id": 1, "seconds": 8}, {"id": 2, "fail": True}])
        began = _utc(_ended(api, retried)["created_at"])
        wait_until_copied([older, retried])
        asked = {"pipeline": PIPELINE, "from": since, "limit": 1}
        shortest = {**asked, "sort": "duration", "order": "asc"}

        def page(**params: Any) -> Tuple[List[str], Optional[str]]:
            answer = _get(api, "/analytics/executions", **params)
            return [r["execution_id"] for r in answer["executions"]], answer["next_cursor"]

        assert page(**asked, state="failed")[0] == [retried]
        assert page(**shortest)[0] == [retried]
        # Open again it lasts until now, but for the time it lay ended: longer than the other one.
        assert api.post(f"/executions/{retried}/retry-failed").status_code == 200
        [idle] = _get(api, f"/executions/{retried}/stats")["idle_periods"]
        between = _utc(idle["reopened_at"]) - _utc(idle["ended_at"])
        _eventually(lambda: _now() - began - between, lambda so_far: so_far > lasted)
        failed, first = page(**asked, state="failed"), page(**shortest)
        second = page(**shortest, cursor=first[1])
        assert _get(api, f"/executions/{retried}/stats")["state"] == "running"
        assert failed == ([older], None)
        assert first[0] == [older] and first[1]
        assert second == ([retried], None)
        assert _ended(api, retried)["state"] == "failed"


def _utc(value: str) -> datetime:
    moment = datetime.fromisoformat(value)
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


class TestLineage:
    def test_a_runs_child_runs_with_their_states(self, api: httpx.Client) -> None:
        parent = _start("e2e_start_parent", {})
        assert _ended(api, parent)["state"] == "completed"

        def lineage() -> Dict[str, Any]:
            return _get(api, f"/analytics/executions/{parent}/lineage")

        # A child's run and the row that asked for it are two streams of the sync: the run's
        # end can be there while the row is still the copy made before it was started.
        answer = _eventually(
            lineage,
            lambda found: len(found["children"]) == 2
            and all(
                (c["status"], c["state"]) == ("started", "completed") for c in found["children"]
            ),
        )
        children = {c["pipeline"]: c for c in answer["children"]}
        assert sorted(children) == ["e2e_start_child", "e2e_start_plain_child"], answer
        assert not answer["truncated"]
        child = children["e2e_start_child"]
        assert (child["status"], child["state"], child["depth"]) == ("started", "completed", 1)
        assert (child["records"], child["parent_execution_id"]) == (5, parent)
        # a child is a run of its own: its history names its parent
        detail = _get(api, f"/analytics/executions/{child['execution_id']}")
        assert detail["execution"]["parent_execution_id"] == parent
        assert detail["execution"]["triggered_by"] == "pipeline_start"
        assert _get(api, f"/analytics/executions/{child['execution_id']}/lineage")["children"] == []


class TestStatusAndLimits:
    def test_the_status_says_how_far_the_sync_is(
        self, api: httpx.Client, finished: Finished
    ) -> None:
        status = _eventually(
            lambda: _get(api, "/analytics/status"),
            lambda answer: answer["last_error_type"] is None
            and all(s["lag_seconds"] < 30 for s in answer["streams"]),
        )
        assert status["enabled"] is True and status["telemetry"] is True
        assert (status["database"], status["retention_days"]) == (DATABASE, 30)
        assert status["max_range_days"] == 30 and status["sync_owner"]
        streams = {s["stream"]: s for s in status["streams"]}
        assert sorted(streams) == ["executions", "jobs", "pipeline_starts"]
        assert streams["jobs"]["synced_until"] is not None
        assert streams["executions"]["last_copied_at"] is not None
        assert status["last_error_type"] is None, status

    def test_a_job_no_worker_ran_says_why_it_has_no_trace(self, api: httpx.Client) -> None:
        params = {"run": f"untraced-{uuid.uuid4().hex[:8]}", "jobs": 60, "plan_seconds": 0.5}
        run = f"{REFLOW_MANAGER_URL}/executions/{_start('e2e_traces', params)}"
        assert httpx.post(f"{run}/pause", timeout=60).status_code == 200
        waiting: List[Dict[str, Any]] = []
        deadline = time.time() + 60
        while not waiting and time.time() < deadline:
            time.sleep(POLL_INTERVAL)
            found = httpx.get(f"{run}/jobs", params={"limit": 100}, timeout=60).json()
            waiting = [j for j in found if j["state"] == "pending"]
        path = f"/analytics/jobs/{waiting[-1]['job_id']}/trace"
        untraced = {"available": False, "traces": []}
        assert _get(api, path) == {**untraced, "reason": "the job has not finished"}
        assert httpx.post(f"{run}/cancel", timeout=60).status_code == 200
        assert _get(api, path) == {**untraced, "reason": "the job was not traced"}

    def test_what_needs_telemetry_says_it_is_not_there(self) -> None:
        """The manager's app in its own container, with that one setting off."""
        ask = """
import json
from fastapi.testclient import TestClient
from reflowfy.reflow_manager.app import app
client = TestClient(app)
paths = ("jobs/any/trace", "system", "status")
print(json.dumps([client.get(f"/analytics/{path}").json() for path in paths]))
"""
        command = ["docker", "exec", "-e", "TELEMETRY_ENABLED=false", MANAGER_CONTAINER]
        ran = subprocess.run(
            [*command, "python", "-c", ask], capture_output=True, text=True, timeout=120
        )
        assert ran.returncode == 0, ran.stderr
        trace, system, status = json.loads(ran.stdout.splitlines()[-1])
        assert trace == system and trace["available"] is False
        assert "telemetry is off" in trace["reason"]
        assert status["enabled"] is True and status["telemetry"] is False

    @pytest.mark.parametrize(
        ("path", "params", "said"),
        [
            ("/analytics/overview", {"from": "2020-01-01T00:00:00"}, "at most 30 days"),
            (
                "/analytics/overview",
                {"from": "2026-01-02T00:00:00", "to": "2026-01-01T00:00:00"},
                "from must be before to",
            ),
            ("/analytics/overview", {"to": "0001-01-01T05:00:00"}, "times are from"),
            (f"/analytics/pipelines/{PIPELINE}/timeseries", {"metric": "rows"}, "metric is one of"),
            (
                f"/analytics/pipelines/{PIPELINE}/timeseries",
                {"interval": "1s"},
                "interval is one of",
            ),
            ("/analytics/executions", {"state": "done"}, "state is one or more of"),
            ("/analytics/executions", {"triggered_by": "cron"}, "triggered_by is one or more of"),
            ("/analytics/executions", {"cursor": "%%%"}, "cursor"),
        ],
    )
    def test_a_request_that_cannot_be_answered_as_asked_is_a_422(
        self, api: httpx.Client, path: str, params: Dict[str, str], said: str
    ) -> None:
        response = api.get(path, params=params)
        assert response.status_code == 422, response.text
        assert said in response.json()["detail"]

    def test_too_many_points_is_a_422(self, api: httpx.Client) -> None:
        response = api.get(
            f"/analytics/pipelines/{PIPELINE}/timeseries",
            params={"interval": "5m", "from": (_now() - timedelta(days=29)).isoformat()},
        )
        assert response.status_code == 422 and "at most 2000 points" in response.json()["detail"]

    def test_what_history_does_not_hold_is_a_404(self, api: httpx.Client) -> None:
        for path in (
            "/analytics/executions/no-such-run",
            "/analytics/executions/no-such-run/jobs",
            "/analytics/jobs/no-such-job",
            "/analytics/jobs/no-such-job?execution_id=no-such-run",
        ):
            response = api.get(path)
            assert response.status_code == 404, f"{path}: {response.text}"
        assert _get(api, "/analytics/executions/no-such-run/lineage")["children"] == []

    def test_the_reader_cannot_write(self) -> None:
        """The stack's query user is what a deployment's is: SELECT only."""
        from tests.e2e.clickhouse_history import CLICKHOUSE_PASSWORD, CLICKHOUSE_URL

        refused = httpx.post(
            CLICKHOUSE_URL,
            content=f"TRUNCATE TABLE {DATABASE}.job_steps",
            auth=("reflowfy_reader", CLICKHOUSE_PASSWORD),
            timeout=30,
        )
        assert refused.status_code >= 400 and "ACCESS_DENIED" in refused.text

    def test_the_routes_read_as_that_user(self, api: httpx.Client, finished: Finished) -> None:
        """ClickHouse's own log of who asked: the history statements came from the
        reader, read-only."""
        marker = f"/analytics/executions/{finished.execution_id}/jobs"
        _get(api, marker)
        query("SYSTEM FLUSH LOGS")
        asked = query(
            "SELECT user, Settings['readonly'] AS readonly, count() AS statements "
            "FROM system.query_log "
            "WHERE type = 'QueryFinish' AND query LIKE {like:String} "
            "AND query LIKE '%job_outcomes%' AND query NOT LIKE '%system.query_log%' "
            "GROUP BY user, readonly",
            like=f"%{finished.execution_id}%",
        )
        readers = [row for row in asked if row["user"] == "reflowfy_reader"]
        assert readers and all(str(row["readonly"]) == "2" for row in readers), asked


def test_clickhouse_not_answering_is_a_503_and_the_status_says_why(
    api: httpx.Client, finished: Finished
) -> None:
    """ClickHouse stopped: a history route answers 503 through the API (not its 502: the
    manager is up), and the status, read from Postgres, still answers and names the
    sync's failure once a run ended that it could not copy. Back up, the failure clears
    and the run is history. A table renamed away: the route that reads it is a 503, the
    others answer. Stops ClickHouse and renames a table: serial."""
    subprocess.run(
        ["docker", "stop", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
    )
    try:
        down = api.get("/analytics/overview")
        assert down.status_code == 503, down.text
        assert "ClickHouse did not answer" in down.json()["detail"]
        assert api.get(f"/analytics/executions/{finished.execution_id}").status_code == 503
        execution_id = _run(api, [{"id": 1}])
        assert _ended(api, execution_id)["state"] == "completed"
        status = _eventually(
            lambda: _get(api, "/analytics/status"), lambda answer: answer["last_error_type"]
        )
        assert status["last_error_type"] and status["last_error_at"], status
        assert status["last_error_stream"] in ("schema", "executions", "jobs")
        # not copied, so the list still has it from Postgres... once ClickHouse answers
        assert api.get("/analytics/executions", params={"pipeline": PIPELINE}).status_code == 503
    finally:
        subprocess.run(
            ["docker", "start", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
        )
        wait_until_up()
    wait_until_copied([execution_id])
    cleared = _eventually(
        lambda: _get(api, "/analytics/status"), lambda answer: answer["last_error_type"] is None
    )
    assert cleared["last_error_type"] is None, cleared
    assert _get(api, f"/analytics/executions/{execution_id}")["execution"]["state"] == "completed"

    query(f"RENAME TABLE {DATABASE}.job_steps TO {DATABASE}.job_steps_away")
    try:
        gone = api.get(f"/analytics/pipelines/{PIPELINE}/steps")
        assert gone.status_code == 503, gone.text
        assert api.get(f"/analytics/pipelines/{PIPELINE}/errors").status_code == 200
    finally:
        query(f"RENAME TABLE {DATABASE}.job_steps_away TO {DATABASE}.job_steps")
    assert api.get(f"/analytics/pipelines/{PIPELINE}/steps").status_code == 200


class TestTheJobsOfARun:
    """The Jobs tab of a run in the console: filters, order and counts are of all its jobs."""

    def test_filters_order_and_counts_are_of_every_job(self, api: httpx.Client) -> None:
        execution_id = _run(api, [{"id": n, "fail": n == 7} for n in range(1, 8)])
        assert _ended(api, execution_id)["state"] == "failed"
        path = f"/executions/{execution_id}/jobs"

        def rows_of(**params: Any) -> List[Dict[str, Any]]:
            answer = api.get(path, params=params)
            assert answer.status_code == 200, answer.text
            return list(answer.json())

        every = rows_of()
        [failed] = [j for j in every if j["state"] == "failed"]
        kind = failed["stats"]["error_type"]
        ids = [j["job_id"] for j in every]
        assert len(ids) > 2

        def listed(**params: Any) -> List[str]:
            rows: List[Dict[str, Any]] = []
            while page := rows_of(limit=2, offset=len(rows), **params):
                rows += page
            assert _get(api, f"{path}/counts", **params)["total"] == len(rows)
            return [j["job_id"] for j in rows]

        value = {
            "records": lambda j: j["stats"]["records_input"],
            "duration": lambda j: j["stats"]["duration_seconds"],
        }
        for sort, of in value.items():
            for order in ("asc", "desc"):
                # The same value goes by id whichever way the list is sorted; the failed job
                # read nothing, and comes last by records both ways.
                rows = sorted(every, key=lambda j: j["job_id"])
                rows.sort(key=of, reverse=order == "desc")
                rows.sort(key=lambda j: not of(j))
                assert listed(sort=sort, order=order) == [j["job_id"] for j in rows]
        assert listed(order="desc") == ids[::-1]
        assert listed(error_type=[kind, ""]) == [failed["job_id"]]
        assert listed(state="completed,failed") == ids
        assert listed(job=failed["job_id"].upper()) == [failed["job_id"]]
        batch = str(every[0]["batch_number"])
        assert every[0]["job_id"] in listed(job=batch)

        counts = _get(api, f"{path}/counts", state="completed")
        assert counts == {
            "total": len(ids) - 1,
            "states": {"completed": len(ids) - 1, "failed": 1},
            "error_types": {},
        }
        assert _get(api, f"{path}/counts", error_type=kind)["states"] == {"failed": 1}
        assert _get(api, f"{path}/counts", job="zz")["total"] == 0  # none of a run that is there
        assert api.get(f"/executions/{uuid.uuid4()}/jobs/counts").status_code == 404
