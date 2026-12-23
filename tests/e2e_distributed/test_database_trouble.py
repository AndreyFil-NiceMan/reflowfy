"""Runs that used to be lost or stuck around the manager's database, over Kafka and workers.

``dist_slow_plan`` (pipelines/dist_slow_plan_pipelines.py) takes long to plan. The tests
reach the deployment's Postgres (``E2E_DIST_DATABASE_URL``; the local stack's by default)
to end one manager connection at the worst moment, as a failover or an administrator does,
and to stand in for a manager that died while planning.
"""

import os
import time
import uuid
from typing import Any, Callable, Dict, List

import psycopg2

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once, job_states

PIPELINE = "dist_slow_plan"
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
TERMINAL = ("completed", "failed", "cancelled")
Params = Callable[..., Dict[str, Any]]


def _sql(query: str, *args: Any) -> List[Any]:
    connection = psycopg2.connect(DATABASE_URL)
    connection.autocommit = True
    try:
        cursor = connection.cursor()
        cursor.execute(query, args or None)
        return list(cursor.fetchall()) if cursor.description else []
    finally:
        connection.close()


def test_more_slow_plans_than_pooled_connections_leave_the_manager_answering(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    tags = [f"r{n}" for n in range(14)]  # the manager's pool holds 5 + 5 connections
    runs = [manager.run(PIPELINE, params(tag=tag, slices=2, slice_seconds=6)) for tag in tags]
    time.sleep(1)  # every one of them is inside the source now

    for _ in range(3):
        began = time.time()
        response = manager.http.get("/executions", params={"pipeline": PIPELINE, "limit": 20})
        assert response.status_code == 200, response.text
        assert time.time() - began < 3, "the request waited for a planner's connection"

    for execution_id in runs:
        stats = manager.wait(execution_id, states=TERMINAL, timeout=180)
        assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [f"{tag}-{n}" for tag in tags for n in (1, 2)])


def test_a_connection_ended_while_sent_jobs_are_marked_does_not_fail_the_run(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution_id = manager.run(PIPELINE, params(slices=40, slice_seconds=0.05))
    # Paused while planned, so the jobs are saved and none is sent until /resume.
    assert manager.post(f"/executions/{execution_id}/pause").status_code == 200
    deadline = time.time() + 60
    while not _sql("SELECT plan_complete FROM executions WHERE execution_id = %s", execution_id)[0][
        0
    ]:
        assert time.time() < deadline, "planning did not finish"
        time.sleep(0.2)

    blocker = psycopg2.connect(DATABASE_URL)
    try:
        blocker.cursor().execute(
            "SELECT job_id FROM jobs WHERE execution_id = %s FOR UPDATE", (execution_id,)
        )
        assert manager.post(f"/executions/{execution_id}/resume").status_code == 200
        # The manager's "these were sent" UPDATE now waits for the row locks (or behind a
        # worker's claim that waits for them; a claim does not set dispatched_at).
        marking = """SELECT pid, pg_terminate_backend(pid) FROM pg_stat_activity
                     WHERE cardinality(pg_blocking_pids(pid)) > 0
                       AND split_part(query, 'WHERE', 1) LIKE 'UPDATE jobs SET%dispatched_at=%'"""
        ended: List[Any] = []
        deadline = time.time() + 60
        while not ended:
            assert time.time() < deadline, "the manager never marked the jobs it sent"
            ended = _sql(marking)
            time.sleep(0.2)
    finally:
        blocker.close()

    stats = manager.wait(execution_id, states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert job_states(manager, execution_id) == {"completed": 40}
    assert_exactly_once(sink, channel, [f"r-{n}" for n in range(1, 41)])


def test_a_run_whose_planner_is_gone_is_failed_without_a_restart(manager: Manager) -> None:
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

    stats = manager.wait(execution_id, states=TERMINAL, timeout=120)  # two 30 s sweeps

    assert stats["state"] == "failed", stats
    assert "stopped while planning" in stats["error_message"]


def test_a_started_pipelines_records_are_kept_only_until_its_jobs_hold_them(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    parent = manager.run("dist_start_parent", params(total=40, per_job=20))
    assert manager.wait(parent, timeout=180)["state"] == "completed"
    query = """SELECT execution_id, records IS NULL OR json_typeof(records) = 'null'
               FROM pipeline_starts WHERE parent_execution_id = %s"""

    deadline = time.time() + 60
    while len(rows := _sql(query, parent)) < 2 or not all(cleared for _, cleared in rows):
        assert time.time() < deadline, f"the records are still stored: {rows}"
        time.sleep(0.5)

    for child, _ in rows:
        assert manager.wait(child, timeout=180)["state"] == "completed"
    assert_exactly_once(sink, channel, list(range(1, 41)))
    children = manager.stats(parent)["child_pipelines"]["runs"]
    assert sorted(r["records"] for r in children) == [20, 20]


def test_a_limited_run_outlives_a_clock_set_back(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # 120 jobs a minute: about 5 s of sending.
    execution_id = manager.run(PIPELINE, params(slices=10), rate_limit=120)

    # What a clock that ran an hour ahead leaves behind: the bucket used to give nothing
    # until the time caught up.
    ahead = """UPDATE rate_limit_state SET last_update = last_update + interval '1 hour'
               WHERE pipeline_name = %s RETURNING pipeline_name"""
    deadline = time.time() + 60
    while not _sql(ahead, f"{PIPELINE}:{execution_id}"):
        assert time.time() < deadline, "the run has no rate bucket"
        time.sleep(0.2)

    stats = manager.wait(execution_id, states=TERMINAL, timeout=60)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 10), stats
    assert_exactly_once(sink, channel, [f"r-{n}" for n in range(1, 11)])
