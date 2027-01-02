"""``/analytics/*`` through the public API, for runs whose jobs ran on real workers.

The history routes read ClickHouse as a user that may only SELECT; the list also reads
Postgres for the runs ClickHouse does not hold yet. Here the jobs were sent over Kafka:
what the routes answer must be the jobs the manager reports, each once (in the breakdown,
in the pages of the job list, in the counts over time), a run in progress must be in the
list from Postgres and, ended, from ClickHouse, never twice. The chaos case stops
ClickHouse: the routes answer 503 through the API while the status, read from Postgres,
keeps answering.
"""

import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator, List, Optional

import httpx
import pytest

from tests.e2e.clickhouse_history import wait_until_copied, wait_until_up
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

PIPELINE = "dist_analytics"
API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
ENDED = ("completed", "failed", "cancelled")
Params = Callable[..., Dict[str, Any]]


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


def _records(n: int, fail_at: int = -1) -> List[Dict[str, Any]]:
    return [{"id": i, **({"fail": True} if i == fail_at else {})} for i in range(n)]


def _since() -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()


def _get(api: httpx.Client, path: str, **params: Any) -> Dict[str, Any]:
    response = api.get(path, params=params)
    assert response.status_code == 200, f"{path}: {response.status_code} {response.text}"
    return dict(response.json())


def _eventually(read: Callable[[], Any], accept: Callable[[Any], bool], timeout: float = 90) -> Any:
    deadline = time.time() + timeout
    answer = read()
    while not accept(answer) and time.time() < deadline:
        time.sleep(0.5)
        answer = read()
    return answer


def _listed(api: httpx.Client, since: str, execution_id: str) -> List[Dict[str, Any]]:
    """The rows the list holds for one run, through every page."""
    rows: List[Dict[str, Any]] = []
    cursor: Optional[str] = None
    while True:
        extra = {"cursor": cursor} if cursor else {}
        page = _get(
            api, "/analytics/executions", pipeline=PIPELINE, limit=5, **{"from": since}, **extra
        )
        rows += [e for e in page["executions"] if e["execution_id"] == execution_id]
        cursor = page["next_cursor"]
        if cursor is None:
            return rows


def test_the_jobs_the_workers_ran_are_the_history_the_api_answers(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    since = _since()
    records = _records(20, fail_at=7)
    execution_id = manager.run(PIPELINE, params(records=records))
    stats = manager.wait(execution_id, states=ENDED, timeout=180)
    assert stats["state"] == "failed" and stats["total_jobs"] == 10, stats
    jobs = {str(j["job_id"]): str(j["state"]) for j in manager.jobs(execution_id)}
    wait_until_copied([execution_id])
    wait_until_copied(list(jobs), "job_outcomes", "job_id")

    detail = _get(api, f"/analytics/executions/{execution_id}")
    execution = detail["execution"]
    assert (execution["state"], execution["source"]) == ("failed", "history")
    assert (execution["mode"], execution["total_jobs"]) == ("distributed", 10)
    assert (execution["jobs_completed"], execution["jobs_failed"]) == (9, 1)
    assert detail["jobs_by_outcome"] == {"completed": 9, "failed": 1}
    assert detail["failures"] == 1 and len(detail["slowest_jobs"]) == 10

    # every job once, in pages of four
    paged: Dict[str, str] = {}
    cursor: Optional[str] = None
    pages = 0
    while True:
        extra = {"cursor": cursor} if cursor else {}
        page = _get(api, f"/analytics/executions/{execution_id}/jobs", limit=4, **extra)
        assert not set(paged) & {j["job_id"] for j in page["jobs"]}
        paged.update({j["job_id"]: j["outcome"] for j in page["jobs"]})
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert (paged, pages) == (jobs, 3)

    [failed] = [job_id for job_id, state in jobs.items() if state == "failed"]
    [attempt] = _get(api, f"/analytics/jobs/{failed}", execution_id=execution_id)["attempts"]
    assert (attempt["outcome"], attempt["error_type"]) == ("failed", "KeyError")
    [done] = _get(api, f"/analytics/executions/{execution_id}/jobs", limit=1)["jobs"]
    [ran] = _get(api, f"/analytics/jobs/{done['job_id']}")["attempts"]
    assert [(s["name"], s["records_in"]) for s in ran["steps"]] == [("dist_analytics_check", 2)]
    assert (ran["records_input"], ran["records_output"]) == (2, 2)

    path = f"/analytics/pipelines/{PIPELINE}/timeseries"
    counted = _get(api, path, metric="jobs", interval="5m", **{"from": since})
    assert sum(p["value"] for p in counted["points"]) >= 10
    path = f"/analytics/pipelines/{PIPELINE}/errors"
    errors = _get(api, path, parts=4, **{"from": since})["errors"]
    assert [e["error_type"] for e in errors] == ["KeyError"]
    assert len(errors[0]["over_time"]) == 4
    assert sum(errors[0]["over_time"]) == errors[0]["failures"]
    across = _get(api, "/analytics/errors", parts=4, **{"from": since})["errors"]
    [key] = [e for e in across if e["error_type"] == "KeyError"]
    assert PIPELINE in key["pipelines"] and sum(key["over_time"]) == key["failures"] >= 1
    assert_exactly_once(sink, channel, [r["id"] for r in records if r["id"] not in (6, 7)])


def test_a_job_that_two_workers_failed_differently_counts_under_its_last_error(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    pipeline = "dist_analytics_two_errors"
    since = _since()
    sink.rules(channel, fail_next=1000, fail_status=503)
    execution_id = manager.run(pipeline, params(records=[{"id": 1}]))
    assert manager.wait(execution_id, states=ENDED, timeout=180)["state"] == "failed"
    [job] = manager.jobs(execution_id)
    wait_until_copied([str(job["job_id"])], "job_outcomes", "job_id")

    def types(**until: str) -> Dict[str, Any]:
        path = f"/analytics/pipelines/{pipeline}/errors"
        errors = _get(api, path, **{"from": since}, **until)["errors"]
        return {e["error_type"]: (e["failures"], e["failed_jobs"]) for e in errors}

    between = datetime.now(timezone.utc).isoformat()
    assert types() == {"DestinationError": (1, 1)}
    sink.rules(channel, fail_next=1000, fail_status=404)
    assert api.post(f"/executions/{execution_id}/retry-failed").status_code == 200
    found = _eventually(types, lambda t: len(t) == 2)
    assert found == {"DestinationError": (1, 0), "PermanentDestinationError": (1, 1)}
    # Of a range before the retry, its failure there; as a failed job it is where it ended last.
    assert types(to=between) == {"DestinationError": (1, 0)}


def test_a_pipeline_whose_runs_had_no_job_has_no_durations(
    manager: Manager, api: httpx.Client
) -> None:
    """No job, so no row to take a percentile of: the answer is null, not a number."""
    since = _since()
    execution_id = manager.run("dist_analytics_idle", {})
    stats = manager.wait(execution_id, states=ENDED, timeout=60)
    assert (stats["state"], stats["no_data"]) == ("completed", True), stats
    wait_until_copied([execution_id])

    listed = _get(api, "/analytics/pipelines", **{"from": since})["pipelines"]
    [idle] = [p for p in listed if p["pipeline"] == "dist_analytics_idle"]
    assert idle["runs"] >= 1 and idle["jobs"] == 0
    assert (idle["job_p50_ms"], idle["job_p95_ms"]) == (None, None)
    assert idle["success_rate"] == 1.0  # of its runs: each completed


def test_a_time_no_history_can_hold_is_a_422(api: httpx.Client) -> None:
    response = api.get("/analytics/overview", params={"to": "0001-01-01T05:00:00"})
    assert response.status_code == 422, response.text
    assert "times are from" in response.json()["detail"]


def test_a_run_in_progress_is_live_and_ended_it_is_history_once(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    since = _since()
    records = _records(40)
    # 20 jobs at one a second: in progress for the first reads
    execution_id = manager.run(PIPELINE, params(records=records), rate_limit=60)
    manager.wait_jobs(execution_id, at_least=2)
    [live] = _listed(api, since, execution_id)
    assert (live["source"], live["state"], live["mode"]) == ("live", "running", "distributed")
    assert live["completed_at"] is None
    # counted from the jobs table: the run's own counters are written when it pauses or ends
    assert 2 <= live["jobs_completed"] < 20 and live["jobs_failed"] == 0

    assert manager.wait(execution_id, timeout=300)["state"] == "completed"
    rows = _eventually(
        lambda: _listed(api, since, execution_id),
        lambda found: [e["source"] for e in found] == ["history"],
    )
    assert [(e["source"], e["state"], e["total_jobs"]) for e in rows] == [
        ("history", "completed", 20)
    ]
    assert rows[0]["records_out"] == 40
    assert (rows[0]["jobs_completed"], rows[0]["jobs_failed"]) == (20, 0)
    assert_exactly_once(sink, channel, [r["id"] for r in records])


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_with_clickhouse_down_the_history_is_a_503_and_the_status_answers(
    manager: Manager, params: Params, chaos: Any, api: httpx.Client
) -> None:
    execution_id = manager.run(PIPELINE, params(records=_records(4)))
    assert manager.wait(execution_id, timeout=180)["state"] == "completed"
    wait_until_copied([execution_id])
    chaos.stop_clickhouse()
    try:
        down = api.get(f"/analytics/executions/{execution_id}")
        assert down.status_code == 503, down.text
        assert api.get("/analytics/executions").status_code == 503
        later = manager.run(PIPELINE, params(records=_records(2)))
        assert manager.wait(later, timeout=180)["state"] == "completed"
        status = _eventually(
            lambda: _get(api, "/analytics/status"), lambda answer: answer["last_error_type"]
        )
        assert status["enabled"] and status["last_error_type"], status
    finally:
        chaos.start_clickhouse()
        wait_until_up()
    wait_until_copied([later])
    assert _get(api, f"/analytics/executions/{later}")["execution"]["state"] == "completed"
    cleared = _eventually(
        lambda: _get(api, "/analytics/status"), lambda answer: answer["last_error_type"] is None
    )
    assert cleared["last_error_type"] is None, cleared
