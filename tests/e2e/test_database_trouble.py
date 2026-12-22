"""Runs that used to be lost or stuck around the manager's database (local mode).

``e2e_slow_plan`` (test_pipelines/slow_plan_pipeline.py) sleeps while it is planned or
while a job fetches, so each test can act in the middle:

* more runs being planned than the manager has pooled connections (5 + 5): planning used to
  hold one each while the source was enumerated, and every other request waited for one;
* planning that fails part-way: the jobs already saved are cancelled, not left ``pending``;
* a run whose planner is gone: the supervisor fails it without a manager restart;
* ``/pause`` and ``/resume`` during a job: the run used to stall for an hour, then send the
  job's records twice;
* the records of a started pipeline are dropped from ``pipeline_starts`` once the child's
  jobs hold them.
"""

import os
import subprocess
import time
import uuid
from collections import Counter
from typing import Any, Dict, Iterator, List

import httpx
import psycopg2
import pytest

from tests.e2e.conftest import MOCK_HTTP_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

PIPELINE = "e2e_slow_plan"
DATABASE_URL = (
    os.getenv("E2E_DATABASE_URL")
    or os.getenv("SQL_CONNECTION_URL")
    or "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None, check_mock_http: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60) as client:
        yield client


def _sql(query: str, *args: Any) -> List[Any]:
    connection = psycopg2.connect(DATABASE_URL)
    connection.autocommit = True
    try:
        cursor = connection.cursor()
        cursor.execute(query, args)
        return list(cursor.fetchall()) if cursor.description else []
    finally:
        connection.close()


def _run_key() -> str:
    return f"db-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str = PIPELINE, **params: Any) -> str:
    response = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, timeout: float = 120) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats["state"] in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not end in {timeout}s: {stats}")


def _job_states(manager: httpx.Client, execution_id: str) -> Counter:
    response = manager.get(f"/executions/{execution_id}/jobs", params={"limit": 5000})
    assert response.status_code == 200, response.text
    return Counter(job["state"] for job in response.json())


def _written(run: str) -> Counter:
    answer = httpx.get(f"{MOCK_HTTP_URL}/gaps/{run}/records", timeout=30).json()
    return Counter(request["body"]["id"] for request in answer["requests"])


def test_more_slow_plans_than_pooled_connections_leave_the_manager_answering(
    manager: httpx.Client,
) -> None:
    runs = [_run_key() for _ in range(14)]
    executions = [_start(manager, run=run, slices=2, slice_seconds=6) for run in runs]
    time.sleep(1)  # every one of them is inside the source now

    for _ in range(3):
        began = time.time()
        response = manager.get("/executions", params={"pipeline": PIPELINE, "limit": 20})
        assert response.status_code == 200, response.text
        assert time.time() - began < 3, "the request waited for a planner's connection"

    for run, execution_id in zip(runs, executions):
        stats = _wait(manager, execution_id)
        assert (stats["state"], stats["jobs_completed"]) == ("completed", 2), stats
        assert _written(run) == {1: 1, 2: 1}


def test_a_plan_that_fails_part_way_leaves_no_pending_jobs(manager: httpx.Client) -> None:
    # 1000 jobs are one checkpoint batch: it is saved before the source fails.
    execution_id = _start(manager, run=_run_key(), slices=1200, fail_after=1100)

    stats = _wait(manager, execution_id)

    assert stats["state"] == "failed", stats
    assert "the source went away" in stats["error_message"]
    assert _job_states(manager, execution_id) == {"cancelled": 1000}


def test_a_run_whose_planner_is_gone_is_failed_without_a_restart(manager: httpx.Client) -> None:
    execution_id = str(uuid.uuid4())
    _sql(
        """INSERT INTO executions (execution_id, pipeline_name, state, created_at, updated_at,
             driver_id, driver_heartbeat_at, plan_complete, no_data, depth, total_jobs,
             jobs_dispatched, jobs_completed, jobs_failed, deduplicated_jobs)
           SELECT %s, %s, 'running', t, t, 'plan:gone', t, false, false, 0, 0, 0, 0, 0, 0
           FROM (SELECT timezone('utc', now()) - interval '10 minutes' AS t) x""",
        execution_id,
        PIPELINE,
    )

    stats = _wait(manager, execution_id, timeout=120)  # seen stale by two 30 s sweeps

    assert stats["state"] == "failed", stats
    assert "stopped while planning" in stats["error_message"]


def test_pause_and_resume_during_a_job_finishes_the_run_and_writes_once(
    manager: httpx.Client,
) -> None:
    run = _run_key()
    execution_id = _start(manager, run=run, slices=2, job_seconds=4)
    deadline = time.time() + 30
    while not _job_states(manager, execution_id)["running"]:
        assert time.time() < deadline, "no job started"
        time.sleep(POLL_INTERVAL)

    assert manager.post(f"/executions/{execution_id}/pause").status_code == 200
    assert manager.post(f"/executions/{execution_id}/resume").status_code == 200

    stats = _wait(manager, execution_id, timeout=90)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 2), stats
    assert _written(run) == {1: 1, 2: 1}


def test_a_started_pipelines_records_are_kept_only_until_its_jobs_hold_them(
    manager: httpx.Client,
) -> None:
    parent = _start(manager, "e2e_start_parent")
    assert _wait(manager, parent)["state"] == "completed"
    query = """SELECT execution_id, records IS NULL OR json_typeof(records) = 'null'
               FROM pipeline_starts
               WHERE parent_execution_id = %s AND pipeline_name = 'e2e_start_child'"""

    deadline = time.time() + 60
    while not (rows := _sql(query, parent)) or not rows[0][1]:
        assert time.time() < deadline, f"the records are still stored: {rows}"
        time.sleep(POLL_INTERVAL)

    child = _wait(manager, rows[0][0])
    assert (child["state"], child["total_jobs"]) == ("completed", 3), child
    runs = _stats(manager, parent)["child_pipelines"]["runs"]
    assert [r["records"] for r in runs if r["pipeline_name"] == "e2e_start_child"] == [5]


def test_a_limited_run_outlives_a_clock_set_back(manager: httpx.Client) -> None:
    run = _run_key()
    body = {
        "pipeline_name": PIPELINE,
        "runtime_params": {"run": run, "slices": 10},
        "rate_limit": 120,  # jobs a minute: about 5 s of sending
    }
    response = manager.post("/run", json=body)
    assert response.status_code == 202, response.text
    execution_id = str(response.json()["execution_id"])

    # What a clock that ran an hour ahead leaves behind: the bucket used to give nothing
    # until the time caught up.
    ahead = """UPDATE rate_limit_state SET last_update = last_update + interval '1 hour'
               WHERE pipeline_name = %s RETURNING pipeline_name"""
    deadline = time.time() + 60
    while not _sql(ahead, f"{PIPELINE}:{execution_id}"):
        assert time.time() < deadline, "the run has no rate bucket"
        time.sleep(POLL_INTERVAL)

    stats = _wait(manager, execution_id, timeout=60)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 10), stats
    assert _written(run) == {n: 1 for n in range(1, 11)}


def test_a_manager_stopped_during_a_job_leaves_it_to_the_next_one(
    manager: httpx.Client,
) -> None:
    run = _run_key()
    execution_id = _start(manager, run=run, slices=2, job_seconds=4)
    deadline = time.time() + 30
    while not _job_states(manager, execution_id)["running"]:
        assert time.time() < deadline, "no job started"
        time.sleep(POLL_INTERVAL)

    # Stopped by SIGTERM, as a rollout does: the job in hand used to end `failed`
    # ("cannot schedule new futures after shutdown") on the way out.
    subprocess.run(
        ["docker", "restart", "-t", "15", "reflofy-e2e-reflow-manager"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    while True:
        try:
            if manager.get("/health", timeout=2).status_code == 200:
                break
        except httpx.TransportError:
            pass
        assert time.time() < deadline + 60, "the manager did not come back"
        time.sleep(POLL_INTERVAL)

    stats = _wait(manager, execution_id, timeout=90)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 2), stats
    assert _written(run) == {1: 1, 2: 1}


def test_runs_outlive_a_database_outage(manager: httpx.Client) -> None:
    sending = _run_key()
    sent = _start(manager, run=sending, slices=12, job_seconds=1)
    planned = _start(manager, run=_run_key(), slices=15, slice_seconds=1)
    deadline = time.time() + 30
    while not _job_states(manager, sent)["running"]:
        assert time.time() < deadline, "no job started"
        time.sleep(POLL_INTERVAL)

    postgres = "reflofy-e2e-postgres"
    subprocess.run(["docker", "kill", postgres], check=True, stdout=subprocess.DEVNULL)
    try:
        time.sleep(8)
    finally:
        subprocess.run(["docker", "start", postgres], check=True, stdout=subprocess.DEVNULL)
    while True:
        try:
            _sql("SELECT 1")
            break
        except psycopg2.OperationalError:
            assert time.time() < deadline + 60, "PostgreSQL did not come back"
            time.sleep(POLL_INTERVAL)

    stats = _wait(manager, sent)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 12), stats
    assert _written(sending) == {n: 1 for n in range(1, 13)}
    # A plan cannot go on where it stopped, so that run ends, saying why, once there is a
    # database to write it to. It used to stay ``running`` for good.
    stats = _wait(manager, planned)
    assert stats["state"] == "failed" and "OperationalError" in stats["error_message"], stats
    assert "pending" not in _job_states(manager, planned)
