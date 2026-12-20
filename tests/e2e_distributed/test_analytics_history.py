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
from typing import Any, Callable, Dict, List

import pytest
from sqlalchemy import create_engine, text

from tests.e2e.clickhouse_history import DATABASE, query, wait_until_copied
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

PIPELINE = "dist_analytics"
DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")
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


@pytest.mark.chaos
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


def test_retrying_a_failure_once_it_is_copied_adds_a_second_row(
    manager: Manager, params: Params
) -> None:
    """``/retry-failed`` answers 409 while a failed job is not in ClickHouse yet (the
    re-run would overwrite its row in Postgres before the sync read it); once copied,
    the retry's failure is a second row of that job."""
    execution_id = manager.run(PIPELINE, params(records=_records(4, fail_at=1)))
    manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)
    [failed] = [str(j["job_id"]) for j in manager.jobs(execution_id) if j["state"] == "failed"]

    deadline = time.time() + 60
    answer = manager.post(f"/executions/{execution_id}/retry-failed")
    while answer.status_code == 409 and time.time() < deadline:
        assert "not synced yet" in answer.text, answer.text
        time.sleep(0.5)
        answer = manager.post(f"/executions/{execution_id}/retry-failed")
    assert answer.status_code == 200, answer.text
    manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=180)

    deadline = time.time() + 60
    while _history(execution_id).get(failed) != ["failed", "failed"] and time.time() < deadline:
        time.sleep(0.5)
    assert _history(execution_id)[failed] == ["failed", "failed"]


@pytest.mark.chaos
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
