"""Run history copied to ClickHouse, over Kafka and real workers.

The manager's sync (``ANALYTICS_ENABLED`` in the e2e stack, tables made by
``reflowfy analytics init``) copies every ended job and execution. Here the jobs ran on
the workers; the history must hold each job exactly once: one row per job in
``job_outcomes`` read *without* ``FINAL`` (the sync's overlap re-reads only send rows
ClickHouse lacks, and a batch re-sent after a restart carries its dedup token, so a second
copy would show here and in the hourly rollup fed from the inserts), each with the outcome
its Postgres row has. The chaos case restarts the manager mid-run, sync included.

ClickHouse as the test runner sees it: ``E2E_CLICKHOUSE_URL`` (http://localhost:8124).
"""

import os
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.clickhouse_history import (
    DATABASE,
    query,
    shipped,
    sync_behind_by,
    wait_until_copied,
    wait_until_up,
)
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once
from tests.e2e_distributed.test_start_pipelines import wait_children

PIPELINE = "dist_analytics"
DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")
API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
Params = Callable[..., Dict[str, Any]]


def _records(n: int, fail_at: int = -1) -> List[Dict[str, Any]]:
    return [{"id": i, **({"fail": True} if i == fail_at else {})} for i in range(n)]


def _history(execution_id: str) -> Dict[str, List[str]]:
    """The outcomes ClickHouse holds for each job of a run, every copy counted."""
    rows = query(
        f"SELECT job_id, outcome FROM {DATABASE}.job_outcomes "
        "WHERE execution_id = {id:String} ORDER BY job_id",
        id=execution_id,
    )
    history: Dict[str, List[str]] = {}
    for row in rows:
        history.setdefault(str(row["job_id"]), []).append(str(row["outcome"]))
    return history


def _wait_for_jobs(execution_id: str, jobs: int, timeout: float = 120) -> Dict[str, List[str]]:
    deadline = time.time() + timeout
    history = _history(execution_id)
    while len(history) < jobs and time.time() < deadline:
        time.sleep(0.5)
        history = _history(execution_id)
    return history


def test_every_job_a_worker_ran_is_in_the_history_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    records = _records(20, fail_at=7)
    execution_id = manager.run(PIPELINE, params(records=records))
    stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)
    assert stats["state"] == "failed" and stats["total_jobs"] == 10, stats
    wait_until_copied([execution_id])

    history = _wait_for_jobs(execution_id, 10)
    expected = {str(j["job_id"]): [str(j["state"])] for j in manager.jobs(execution_id)}
    assert history == expected
    assert sorted(o for [o] in history.values()) == ["completed"] * 9 + ["failed"]
    [execution] = query(
        f"SELECT state, mode, total_jobs, jobs_completed, jobs_failed, records_in "
        f"FROM {DATABASE}.executions FINAL WHERE execution_id = {{id:String}}",
        id=execution_id,
    )
    assert (execution["state"], execution["mode"]) == ("failed", "distributed")
    assert (execution["total_jobs"], execution["jobs_completed"], execution["jobs_failed"]) == (
        10,
        9,
        1,
    )
    # The failed job sent nothing: the two records of job 4 (ids 6 and 7) never arrived
    assert_exactly_once(sink, channel, [r["id"] for r in records if r["id"] not in (6, 7)])


def test_a_number_its_column_cannot_hold_does_not_stop_the_copy(
    manager: Manager, params: Params
) -> None:
    execution_id = manager.run("dist_analytics_wide", params(records=_records(4)))
    assert manager.wait(execution_id, timeout=180)["state"] == "completed"
    assert len(_wait_for_jobs(execution_id, 2)) == 2
    steps = query(
        f"SELECT concurrency FROM {DATABASE}.job_steps FINAL "
        "WHERE execution_id = {id:String} AND step_name = 'dist_analytics_wide_step'",
        id=execution_id,
    )
    assert [int(s["concurrency"]) for s in steps] == [65_535] * 2


def test_a_cancelled_runs_row_counts_the_jobs_that_finished_after_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    """The jobs in hand at the cancel finish on their workers after the run's row was
    copied: the row goes again with them."""
    execution_id = manager.run(PIPELINE, params(records=[{"id": 0, "seconds": 8}, {"id": 1}]))
    deadline = time.time() + 120
    while time.time() < deadline:
        if [j["state"] for j in manager.jobs(execution_id)] == ["running"]:
            break
        time.sleep(0.2)
    assert manager.post(f"/executions/{execution_id}/cancel").status_code == 200
    wait_until_copied([execution_id])
    assert [j["state"] for j in manager.jobs(execution_id)] == ["running"]

    assert list(_wait_for_jobs(execution_id, 1).values()) == [["completed"]]
    [run] = query(
        f"SELECT state, jobs_completed, records_out FROM {DATABASE}.executions FINAL "
        "WHERE execution_id = {id:String}",
        id=execution_id,
    )
    assert (run["state"], int(run["jobs_completed"]), int(run["records_out"])) == (
        "cancelled",
        1,
        2,
    )
    assert_exactly_once(sink, channel, [0, 1])


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_a_manager_restart_mid_run_copies_each_job_once(
    manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
) -> None:
    # 10 jobs/s: the restart lands with most of the 100 jobs still ahead, and the sync
    # has copied the first ones (every second in the e2e stack) before it.
    records = _records(200)
    execution_id = manager.run(PIPELINE, params(records=records), rate_limit=600)
    manager.wait_jobs(execution_id, at_least=10)
    wait_until_copied(
        [j["job_id"] for j in manager.jobs(execution_id) if j["state"] == "completed"][:5],
        "job_outcomes",
        "job_id",
    )

    chaos.restart_manager()

    assert manager.wait(execution_id, timeout=600)["state"] == "completed"
    wait_until_copied([execution_id])
    history = _wait_for_jobs(execution_id, 100)
    assert history == {str(j["job_id"]): ["completed"] for j in manager.jobs(execution_id)}
    assert_exactly_once(sink, channel, [r["id"] for r in records])


def test_retrying_a_failure_right_away_adds_a_second_row(manager: Manager, params: Params) -> None:
    """``/retry-failed`` right after the run ended: the manager has its sync copy the
    failure first (the re-run overwrites the job's row in Postgres), then requeues; the
    retry's failure is a second row of that job."""
    execution_id = manager.run(PIPELINE, params(records=_records(4, fail_at=1)))
    manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)
    [failed] = [str(j["job_id"]) for j in manager.jobs(execution_id) if j["state"] == "failed"]

    answer = manager.post(f"/executions/{execution_id}/retry-failed")
    assert answer.status_code == 200, answer.text
    assert _history(execution_id)[failed] == ["failed"]  # copied before the requeue
    manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)

    deadline = time.time() + 60
    while _history(execution_id).get(failed) != ["failed", "failed"] and time.time() < deadline:
        time.sleep(0.5)
    assert _history(execution_id)[failed] == ["failed", "failed"]


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_with_clickhouse_down_a_retry_waits_unless_forced(
    manager: Manager, params: Params, chaos: Any
) -> None:
    """ClickHouse stopped: the failure cannot be copied, so the public API's retry
    answers 409; ``force=true`` (forwarded by the API) retries all the same, and once
    ClickHouse is back only the retry's failure is history."""
    api = httpx.Client(base_url=API_URL, timeout=60.0)
    chaos.stop_clickhouse()
    try:
        # A manager says a failure at most once a minute: a new one says its first at once.
        restarted = datetime.now(timezone.utc).isoformat()
        chaos.restart_manager()
        said = shipped("analytics_sync_failed", restarted)
        assert "Postgres keeps the rows" in said["message"], said

        execution_id = manager.run(PIPELINE, params(records=_records(4, fail_at=1)))
        manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)
        [failed] = [str(j["job_id"]) for j in manager.jobs(execution_id) if j["state"] == "failed"]

        refused = api.post(f"/executions/{execution_id}/retry-failed")
        assert refused.status_code == 409, refused.text
        assert "not synced yet" in refused.text
        forced = api.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
        assert forced.status_code == 200, forced.text
        assert forced.json()["requeued"] == 1
        stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)
        assert stats["state"] == "failed", stats
    finally:
        api.close()
        chaos.start_clickhouse()
        wait_until_up()

    deadline = time.time() + 120
    while _history(execution_id).get(failed) != ["failed"] and time.time() < deadline:
        time.sleep(1)
    assert _history(execution_id)[failed] == ["failed"]


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_the_history_outlives_the_postgres_purge(
    manager: Manager, params: Params, chaos: Any
) -> None:
    """A run ended 30 h ago (past EXECUTION_RETENTION_HOURS, 24) and copied is deleted
    by the sweep at the manager's start; ClickHouse keeps every row of it."""
    assert (
        DATABASE_URL
    ), "set E2E_DIST_DATABASE_URL (the deployment's Postgres as the tests reach it)"
    execution_id = manager.run(PIPELINE, params(records=_records(6)))
    assert manager.wait(execution_id, timeout=180)["state"] == "completed"
    wait_until_copied([execution_id])
    copied = _wait_for_jobs(execution_id, 3)
    assert len(copied) == 3

    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE executions SET completed_at ="
                    " now() AT TIME ZONE 'utc' - interval '30 hours' WHERE execution_id = :id"
                ),
                {"id": execution_id},
            )
        chaos.restart_manager()
        deadline = time.time() + 60
        left = 1
        while left and time.time() < deadline:
            with engine.connect() as conn:
                left = conn.execute(
                    text("SELECT count(*) FROM executions WHERE execution_id = :id"),
                    {"id": execution_id},
                ).scalar_one()
            time.sleep(1)
        assert left == 0, "the sweep kept a run it had copied"
    finally:
        engine.dispose()
    assert _history(execution_id) == copied


def test_a_child_run_request_is_history(manager: Manager, params: Params) -> None:
    """What a worker's job asked to start (``pipeline_starts``) reaches ClickHouse with
    its parent, target, status and record count, once the manager started it."""
    parent = manager.run("dist_start_parent", params(total=40, per_job=20, via="call"))
    assert manager.wait(parent)["state"] == "completed"
    runs = wait_children(manager, parent, runs=2)
    expected = sorted((str(r["execution_id"]), "dist_start_child", "started", 20) for r in runs)

    deadline = time.time() + 60
    found: List[Any] = []
    while time.time() < deadline:
        found = sorted(
            (str(r["child_execution_id"]), r["target"], r["status"], r["records"])
            for r in query(
                f"SELECT child_execution_id, target, status, records "
                f"FROM {DATABASE}.pipeline_starts FINAL "
                "WHERE parent_execution_id = {id:String}",
                id=parent,
            )
        )
        if found == expected:
            break
        time.sleep(0.5)
    assert found == expected


def _ended_hours_ago(engine: Any, execution_id: str, hours: int) -> None:
    with engine.begin() as conn:
        for table in ("executions", "jobs"):
            conn.execute(
                text(
                    f"UPDATE {table} SET completed_at ="
                    " now() AT TIME ZONE 'utc' - make_interval(hours => :h)"
                    " WHERE execution_id = :id"
                ),
                {"h": hours, "id": execution_id},
            )


def _kept(engine: Any, execution_id: str) -> bool:
    with engine.connect() as conn:
        return bool(
            conn.execute(
                text("SELECT count(*) FROM executions WHERE execution_id = :id"),
                {"id": execution_id},
            ).scalar_one()
        )


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_the_purge_holds_a_run_history_lacks_for_at_most_the_hold(
    manager: Manager, params: Params, chaos: Any
) -> None:
    """ClickHouse down and the sync days behind: the sweep at the manager's start keeps
    an expired run that is not copied (30 h ago, within retention 24 h + hold 72 h) and
    deletes one past the hold (120 h ago), counted as history dropped."""
    assert (
        DATABASE_URL
    ), "set E2E_DIST_DATABASE_URL (the deployment's Postgres as the tests reach it)"
    held = manager.run(PIPELINE, params(records=_records(2)))
    dropped = manager.run(PIPELINE, params(records=_records(2)))
    for execution_id in (held, dropped):
        assert manager.wait(execution_id, timeout=180)["state"] == "completed"
    engine = create_engine(DATABASE_URL)
    chaos.stop_clickhouse()
    try:
        _ended_hours_ago(engine, held, 30)
        _ended_hours_ago(engine, dropped, 120)
        with sync_behind_by(DATABASE_URL, 200):
            chaos.restart_manager()
            deadline = time.time() + 60
            while _kept(engine, dropped) and time.time() < deadline:
                time.sleep(1)
            assert not _kept(engine, dropped), "a run past the hold was kept"
            assert _kept(engine, held), "an unsynced run within the hold was deleted"
            counted = [
                float(line.rsplit(" ", 1)[1])
                for line in manager.http.get("/metrics").text.splitlines()
                if line.startswith('reflowfy_analytics_rows_dropped_total{stream="executions"}')
            ]
            assert counted and counted[0] >= 1, counted
    finally:
        engine.dispose()
        chaos.start_clickhouse()
        wait_until_up()
