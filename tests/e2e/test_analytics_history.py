"""E2E: the manager copies run history to ClickHouse (``ANALYTICS_ENABLED`` in the e2e
stack, tables made by ``reflowfy analytics init`` in scripts/e2e_lib.sh).

- What ClickHouse holds for a run matches the Postgres rows: the execution, one outcome
  per job (completed, failed, skipped), one row per step, the hourly rollup.
- ``/retry-failed`` right after the end has the sync copy the failure first: the
  re-run's failure is a second row. With ClickHouse down it answers 409, and
  ``force=true`` retries all the same (ClickHouse stopped: serial).
- A run cancelled with a job in hand: its row counts that job once it has finished.
- A number its column cannot hold is copied as the column's limit, and the copy goes on.
- A job's child-run requests (``pipeline_starts``) are history too, and a retried job's
  error history.
- A row ClickHouse lost behind the watermark is sent again (the overlap; serial).
- A batch ClickHouse refused stays pending and is resent with its token (serial).
- A history table gone: the sync names it, and a retry waits (renames a table: serial).
- A manager that stalled on ClickHouse past its lease copies nothing more while another
  one holds it (pauses ClickHouse: serial).
- The history outlives the Postgres purge (restarts the manager: serial).
- The real tables keep a batch inserted twice with one token once, rollup included.
"""

import os
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.clickhouse_history import (
    DATABASE,
    query,
    sync_behind_by,
    wait_until_copied,
    wait_until_up,
)
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_history_housekeeping import _restart_manager
from tests.e2e.test_reflow_manager import DATABASE_URL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
PIPELINE = "e2e_analytics_history"


@pytest.fixture(scope="module")
def client(check_reflow_manager: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


def _run(client: httpx.Client, records: List[Dict[str, Any]], pipeline: str = PIPELINE) -> str:
    response = client.post(
        "/run", json={"pipeline_name": pipeline, "runtime_params": {"records": records}}
    )
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _ended(client: httpx.Client, execution_id: str, max_wait: float = 120) -> Dict[str, Any]:
    deadline = time.time() + max_wait
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = client.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not end: {stats}")


def _postgres_jobs(execution_id: str) -> List[Dict[str, Any]]:
    engine = create_engine(DATABASE_URL)
    try:
        with engine.connect() as connection:
            rows = connection.execute(
                text(
                    "SELECT job_id, state, stats->>'skip_reason' AS skip_reason, "
                    "(stats->>'records_output')::int AS records_output, "
                    "json_array_length(stats->'steps') AS steps "
                    "FROM jobs WHERE execution_id = :id ORDER BY job_id"
                ),
                {"id": execution_id},
            ).mappings()
            return [dict(r) for r in rows]
    finally:
        engine.dispose()


def _outcomes(execution_id: str) -> List[Dict[str, Any]]:
    return query(
        f"SELECT job_id, outcome, records_output, completed_at "
        f"FROM {DATABASE}.job_outcomes FINAL WHERE execution_id = {{id:String}} "
        "ORDER BY job_id, completed_at",
        id=execution_id,
    )


def _copies(job_id: str) -> List[str]:
    """When each copy of the job's row in ClickHouse was made (as stored: no ``FINAL``)."""
    rows = query(
        f"SELECT synced_at FROM {DATABASE}.job_outcomes WHERE job_id = {{id:String}} "
        "ORDER BY synced_at",
        id=job_id,
    )
    return [str(row["synced_at"]) for row in rows]


MIXED = [
    {"id": 1},
    {"id": 2},
    {"id": 3, "fail": True},
    {"id": 4},
    {"id": 5, "skip": True},
    {"id": 6},
]


def test_a_runs_history_matches_postgres(client: httpx.Client) -> None:
    hourly_before = _hourly_jobs()
    execution_id = _run(client, MIXED)
    stats = _ended(client, execution_id)
    assert stats["state"] == "failed"
    jobs = _postgres_jobs(execution_id)
    # Each stream is copied on its own: wait for the jobs, not only the execution
    wait_until_copied([execution_id])
    wait_until_copied([j["job_id"] for j in jobs], "job_outcomes", "job_id")

    expected = {
        j["job_id"]: "skipped" if j["state"] == "completed" and j["skip_reason"] else j["state"]
        for j in jobs
    }
    assert sorted(expected.values()) == ["completed", "failed", "skipped"]
    outcomes = _outcomes(execution_id)
    assert {o["job_id"]: o["outcome"] for o in outcomes} == expected
    # JSON output quotes 64-bit integers: UInt64 counts come back as strings
    assert {o["job_id"]: int(o["records_output"]) for o in outcomes} == {
        j["job_id"]: j["records_output"] or 0 for j in jobs
    }
    steps = query(
        f"SELECT count() AS n FROM {DATABASE}.job_steps FINAL WHERE execution_id = {{id:String}}",
        id=execution_id,
    )
    assert int(steps[0]["n"]) == sum(j["steps"] or 0 for j in jobs)

    [execution] = query(
        f"SELECT state, total_jobs, jobs_completed, jobs_failed, jobs_skipped, params_redacted "
        f"FROM {DATABASE}.executions FINAL WHERE execution_id = {{id:String}}",
        id=execution_id,
    )
    assert execution["state"] == "failed" and int(execution["total_jobs"]) == 3
    assert (execution["jobs_completed"], execution["jobs_failed"], execution["jobs_skipped"]) == (
        1,
        1,
        1,
    )
    # A push run's records are not history: only their count
    assert '"records": {"count": 6}' in execution["params_redacted"]
    assert _hourly_jobs() - hourly_before == 3


def _hourly_jobs() -> int:
    rows = query(
        f"SELECT countMerge(jobs) AS n FROM {DATABASE}.pipeline_hourly "
        "WHERE pipeline_name = {p:String}",
        p=PIPELINE,
    )
    return int(rows[0]["n"]) if rows else 0


def test_a_cancelled_runs_row_counts_the_job_that_finished_after_it(client: httpx.Client) -> None:
    execution_id = _run(client, [{"id": 1, "seconds": 6}, {"id": 2}])
    deadline = time.time() + 60
    while time.time() < deadline:
        if [j["state"] for j in _postgres_jobs(execution_id)] == ["running"]:
            break
        time.sleep(POLL_INTERVAL)
    assert client.post(f"/executions/{execution_id}/cancel").status_code == 200
    wait_until_copied([execution_id])  # as it was at the cancel: the job still running
    [job] = _postgres_jobs(execution_id)
    assert job["state"] == "running", job

    wait_until_copied([job["job_id"]], "job_outcomes", "job_id")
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


def test_a_number_its_column_cannot_hold_does_not_stop_the_copy(client: httpx.Client) -> None:
    execution_id = _run(client, [{"id": 1}], pipeline="e2e_analytics_wide")
    assert _ended(client, execution_id)["state"] == "completed"
    [job] = _postgres_jobs(execution_id)
    wait_until_copied([job["job_id"]], "job_outcomes", "job_id")
    [step] = query(
        f"SELECT concurrency FROM {DATABASE}.job_steps FINAL "
        "WHERE execution_id = {id:String} AND step_name = 'e2e_history_wide'",
        id=execution_id,
    )
    assert int(step["concurrency"]) == 65_535

    # A count in a map of its own type too: the row again, as if finished once more now.
    engine = create_engine(DATABASE_URL)
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE jobs SET completed_at = timezone('UTC', clock_timestamp()), stats = "
                '(stats::jsonb || \'{"step_retries": {"source:X": 5000000000}}\')::json '
                "WHERE job_id = :job_id"
            ),
            {"job_id": job["job_id"]},
        )
    engine.dispose()
    client.post(
        "/run", json={"pipeline_name": PIPELINE, "runtime_params": {"records": [{"id": 1}]}}
    )
    deadline = time.time() + 60
    retries: List[Dict[str, Any]] = []
    while not retries and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        retries = query(
            f"SELECT step_retries['source:X'] AS n FROM {DATABASE}.job_outcomes "
            "WHERE job_id = {id:String} AND mapContains(step_retries, 'source:X')",
            id=job["job_id"],
        )
    assert [int(r["n"]) for r in retries] == [2**32 - 1]


def test_a_retried_failure_adds_a_second_row(client: httpx.Client) -> None:
    execution_id = _run(client, [{"id": 1, "fail": True}, {"id": 2}])
    _ended(client, execution_id)
    [failed] = [j["job_id"] for j in _postgres_jobs(execution_id) if j["state"] == "failed"]

    # Right after the end, before the sync's next round: the retry has it copy the
    # failure first (catch_up), then requeues; no 409 to wait out. Through the public API,
    # which forwards error_contains: the check and the requeue take the same jobs.
    from tests.e2e.conftest import API_URL

    with httpx.Client(base_url=API_URL, timeout=60.0) as api:
        response = api.post(
            f"/executions/{execution_id}/retry-failed", params={"error_contains": "missing_field"}
        )
    assert response.status_code == 200, response.text
    assert response.json()["requeued"] == 1
    # The failure was copied before the requeue overwrote its row
    assert [o["outcome"] for o in _outcomes(execution_id) if o["job_id"] == failed] == ["failed"]
    _ended(client, execution_id)

    deadline = time.time() + 60
    rows: List[Dict[str, Any]] = []
    while time.time() < deadline:
        rows = [o for o in _outcomes(execution_id) if o["job_id"] == failed]
        if len(rows) == 2:
            break
        time.sleep(POLL_INTERVAL)
    assert [r["outcome"] for r in rows] == ["failed", "failed"], rows
    assert rows[0]["completed_at"] < rows[1]["completed_at"]


def test_history_outlives_the_postgres_purge(client: httpx.Client) -> None:
    execution_id = _run(client, [{"id": 1}, {"id": 2}, {"id": 3}])
    assert _ended(client, execution_id)["state"] == "completed"
    wait_until_copied([execution_id])
    wait_until_copied([j["job_id"] for j in _postgres_jobs(execution_id)], "job_outcomes", "job_id")
    copied = _outcomes(execution_id)
    assert len(copied) == len(_postgres_jobs(execution_id))

    engine = create_engine(DATABASE_URL)
    try:
        # Ended 30 h ago (EXECUTION_RETENTION_HOURS is 24): behind the sync's watermark,
        # copied already, so the sweep at the manager's start deletes it.
        long_ago = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=30)
        with engine.begin() as connection:
            connection.execute(
                text("UPDATE executions SET completed_at = :t WHERE execution_id = :id"),
                {"t": long_ago, "id": execution_id},
            )
        _restart_manager()
        deadline = time.time() + 60
        left = 1
        while time.time() < deadline:
            with engine.connect() as connection:
                left = connection.execute(
                    text("SELECT count(*) FROM executions WHERE execution_id = :id"),
                    {"id": execution_id},
                ).scalar_one()
            if not left:
                break
            time.sleep(POLL_INTERVAL)
        assert left == 0, "the sweep kept a run it had copied"
    finally:
        engine.dispose()

    assert _outcomes(execution_id) == copied
    assert query(
        f"SELECT state FROM {DATABASE}.executions FINAL WHERE execution_id = {{id:String}}",
        id=execution_id,
    ) == [{"state": "completed"}]


def test_a_batch_inserted_twice_with_its_token_is_stored_once() -> None:
    from reflowfy.analytics import schema
    from reflowfy.analytics.client import connect
    from reflowfy.analytics.settings import AnalyticsSettings
    from tests.e2e.clickhouse_history import CLICKHOUSE_PASSWORD, CLICKHOUSE_URL

    pipeline = f"e2e_dedup_{uuid.uuid4().hex[:8]}"
    at = datetime.now(timezone.utc)
    row = dict.fromkeys(schema.JOB_COLUMNS, 0)
    row.update(
        job_id="j1",
        execution_id="e1",
        pipeline_name=pipeline,
        outcome="completed",
        state="completed",
        error_type="",
        error_message="",
        error_traceback="",
        destination_type="",
        duration_ms=1.0,
        destination_write_ms=0.0,
        step_retries={},
        error_history=[],
        skip_reason="",
        skip_reasons={},
        started_pipelines={},
        trace_id="",
        trace_kept=False,
        error_trace_ids=[],
        created_at=at,
        dispatched_at=None,
        completed_at=at,
    )
    client = connect(
        AnalyticsSettings(enabled=True, url=CLICKHOUSE_URL, password=CLICKHOUSE_PASSWORD)
    )
    try:
        values = [tuple(row[c] for c in schema.JOB_COLUMNS)]
        for _ in range(2):  # a batch whose answer was lost, sent again
            client.insert(f"{DATABASE}.job_outcomes", values, schema.JOB_COLUMNS, pipeline)
    finally:
        client.close()

    stored = query(
        f"SELECT count() AS n FROM {DATABASE}.job_outcomes WHERE pipeline_name = {{p:String}}",
        p=pipeline,
    )
    rolled = query(
        f"SELECT countMerge(jobs) AS n FROM {DATABASE}.pipeline_hourly "
        "WHERE pipeline_name = {p:String}",
        p=pipeline,
    )
    assert (int(stored[0]["n"]), int(rolled[0]["n"])) == (1, 1)


CLICKHOUSE_CONTAINER = os.getenv("E2E_CLICKHOUSE_CONTAINER", "reflofy-e2e-clickhouse")


def _dropped(client: httpx.Client, stream: str) -> float:
    """``reflowfy_analytics_rows_dropped_total{stream=...}`` on the manager."""
    for line in client.get("/metrics").text.splitlines():
        if line.startswith(f'reflowfy_analytics_rows_dropped_total{{stream="{stream}"}}'):
            return float(line.rsplit(" ", 1)[1])
    return 0.0


def _clickhouse_up() -> None:
    subprocess.run(
        ["docker", "start", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
    )
    wait_until_up()


def test_a_retry_waits_for_history_unless_forced(client: httpx.Client) -> None:
    """ClickHouse down: the failure cannot be copied, so the retry answers 409 (it would
    take the failure out of Postgres before history has it); ``force=true`` retries all
    the same and counts the row history loses. Asked through the public API, which
    passes the 409 and ``force`` on. Stops ClickHouse: serial."""
    from tests.e2e.conftest import API_URL

    api = httpx.Client(base_url=API_URL, timeout=60.0)
    dropped_before = _dropped(client, "jobs")
    # One failure copied while ClickHouse was up: unreachable, it cannot be confirmed
    # (the overlap behind the watermark is asked of ClickHouse), so it is waited for too
    copied = _run(client, [{"id": 1, "fail": True}])
    assert _ended(client, copied)["state"] == "failed"
    wait_until_copied([j["job_id"] for j in _postgres_jobs(copied)], "job_outcomes", "job_id")
    subprocess.run(
        ["docker", "stop", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
    )
    try:
        unconfirmed = api.post(f"/executions/{copied}/retry-failed")
        assert unconfirmed.status_code == 409, unconfirmed.text

        execution_id = _run(client, [{"id": 1, "fail": True}, {"id": 2}])
        assert _ended(client, execution_id)["state"] == "failed"
        [failed] = [j["job_id"] for j in _postgres_jobs(execution_id) if j["state"] == "failed"]

        refused = api.post(f"/executions/{execution_id}/retry-failed")
        assert refused.status_code == 409, refused.text
        assert "1 failed job(s) is not synced yet" in refused.json()["detail"]
        # Refused: nothing requeued
        assert [j["state"] for j in _postgres_jobs(execution_id) if j["job_id"] == failed] == [
            "failed"
        ]

        forced = api.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
        assert forced.status_code == 200, forced.text
        assert forced.json()["requeued"] == 1
        assert _dropped(client, "jobs") - dropped_before == 1
        assert _ended(client, execution_id)["state"] == "failed"
    finally:
        api.close()
        _clickhouse_up()

    # Back up, the sync copies what Postgres holds: the retry's failure, not the first
    deadline = time.time() + 60
    rows: List[Dict[str, Any]] = []
    while time.time() < deadline:
        rows = [o for o in _outcomes(execution_id) if o["job_id"] == failed]
        if rows:
            break
        time.sleep(POLL_INTERVAL)
    assert [r["outcome"] for r in rows] == ["failed"], rows


def test_a_child_run_request_is_history(client: httpx.Client) -> None:
    """``pipeline_starts`` rows (what a job asked to start, and how it went) reach
    ClickHouse with their parent, target, status and record count."""
    response = client.post("/run", json={"pipeline_name": "e2e_start_parent"})
    assert response.status_code == 202, response.text
    parent = str(response.json()["execution_id"])
    assert _ended(client, parent)["state"] == "completed"

    deadline = time.time() + 60
    runs: List[Dict[str, Any]] = []
    while time.time() < deadline:
        runs = client.get(f"/executions/{parent}/stats").json()["child_pipelines"]["runs"]
        if len(runs) == 2 and all(r["status"] == "started" for r in runs):
            break
        time.sleep(POLL_INTERVAL)
    children = {r["pipeline_name"]: r["execution_id"] for r in runs}
    assert sorted(children) == ["e2e_start_child", "e2e_start_plain_child"], runs
    expected = [
        (children["e2e_start_child"], "e2e_start_child", "started", 5, 1),
        (children["e2e_start_plain_child"], "e2e_start_plain_child", "started", 0, 1),
    ]
    # Copied once as pending, then again once the manager started each child
    deadline = time.time() + 60
    rows: List[Dict[str, Any]] = []
    while time.time() < deadline:
        rows = query(
            f"SELECT child_execution_id, parent_execution_id, target, status, records, depth "
            f"FROM {DATABASE}.pipeline_starts FINAL "
            "WHERE parent_execution_id = {id:String} ORDER BY target",
            id=parent,
        )
        found = [
            (r["child_execution_id"], r["target"], r["status"], r["records"], r["depth"])
            for r in rows
        ]
        if found == expected:
            break
        time.sleep(POLL_INTERVAL)
    assert found == expected, rows
    assert {r["parent_execution_id"] for r in rows} == {parent}


def _shipped(event: str, since: str, timeout: float = 60) -> Dict[str, Any]:
    """The first ``event`` line the services shipped to Elasticsearch since ``since``."""
    from tests.e2e.conftest import ELASTICSEARCH_URL

    body = {
        "query": {
            "bool": {
                "filter": [
                    {"match_phrase": {"event.action": event}},
                    {"range": {"@timestamp": {"gte": since}}},
                ]
            }
        },
        "size": 1,
    }
    deadline = time.time() + timeout
    while time.time() < deadline:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200 and response.json()["hits"]["hits"]:
            return dict(response.json()["hits"]["hits"][0]["_source"])
        time.sleep(1)
    raise AssertionError(f"no {event} line shipped since {since}")


def _ended_hours_ago(execution_id: str, hours: int) -> None:
    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as connection:
            for table in ("executions", "jobs"):
                connection.execute(
                    text(
                        f"UPDATE {table} SET completed_at ="
                        " now() AT TIME ZONE 'utc' - make_interval(hours => :h)"
                        " WHERE execution_id = :id"
                    ),
                    {"h": hours, "id": execution_id},
                )
    finally:
        engine.dispose()


def _exists(execution_id: str) -> bool:
    engine = create_engine(DATABASE_URL)
    try:
        with engine.connect() as connection:
            return bool(
                connection.execute(
                    text("SELECT count(*) FROM executions WHERE execution_id = :id"),
                    {"id": execution_id},
                ).scalar_one()
            )
    finally:
        engine.dispose()


def test_the_purge_holds_a_run_history_lacks_for_at_most_the_hold(client: httpx.Client) -> None:
    """The sync behind (ClickHouse down for days): an expired run it has not copied is
    kept by the sweep, logged; one past the hold too (EXECUTION_RETENTION_HOURS 24 +
    ANALYTICS_MAX_HOLD_HOURS 72) is deleted all the same, logged and counted. The sweep
    runs at the manager's start. Stops ClickHouse and restarts the manager: serial."""
    held, dropped = (_run(client, [{"id": i}]) for i in (1, 2))
    for execution_id in (held, dropped):
        assert _ended(client, execution_id)["state"] == "completed"
    subprocess.run(
        ["docker", "stop", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
    )
    try:
        _ended_hours_ago(held, 30)  # past the 24 h retention, within the hold
        _ended_hours_ago(dropped, 120)  # past 24 + 72
        with sync_behind_by(DATABASE_URL, 200):
            restarted = datetime.now(timezone.utc).isoformat()
            _restart_manager()
            deadline = time.time() + 60
            while _exists(dropped) and time.time() < deadline:
                time.sleep(POLL_INTERVAL)
            assert not _exists(dropped), "a run past the hold was kept"
            assert _exists(held), "an unsynced run within the hold was deleted"
            assert _shipped("retention_waiting_for_analytics", restarted)["executions_kept"] >= 1
            assert _shipped("analytics_history_dropped", restarted)["executions_dropped"] >= 1
            # A fresh process: what its first sweep dropped (other tests' backdated runs
            # may be past the hold too)
            assert _dropped(client, "executions") >= 1
    finally:
        _clickhouse_up()


def _sync_errors(client: httpx.Client, stream: str) -> float:
    """``reflowfy_analytics_sync_errors_total{stream=...}`` on the manager."""
    for line in client.get("/metrics").text.splitlines():
        if line.startswith(f'reflowfy_analytics_sync_errors_total{{stream="{stream}"}}'):
            return float(line.rsplit(" ", 1)[1])
    return 0.0


def test_a_retried_jobs_error_history_is_history(client: httpx.Client) -> None:
    """A job that failed, was retried by ``job_retry`` and then completed carries its
    earlier error in ``error_history``, in Postgres and in ClickHouse."""
    run = f"history-retry-{uuid.uuid4().hex[:8]}"
    response = client.post(
        "/run",
        json={"pipeline_name": "e2e_gaps_retry", "runtime_params": {"run": run, "fail_first": 1}},
    )
    assert response.status_code == 202, response.text
    execution_id = str(response.json()["execution_id"])
    assert _ended(client, execution_id)["state"] == "completed"
    [job] = client.get(f"/executions/{execution_id}/jobs").json()
    wait_until_copied([job["job_id"]], "job_outcomes", "job_id")

    [row] = query(
        f"SELECT error_history FROM {DATABASE}.job_outcomes FINAL WHERE job_id = {{id:String}}",
        id=job["job_id"],
    )
    stored = job["stats"]["error_history"]
    # Named tuples come back as objects in JSON
    assert [(e["type"], e["message"]) for e in row["error_history"]] == [
        (e["type"], e["message"]) for e in stored
    ], (row, stored)
    assert len(stored) == 1


def test_a_row_clickhouse_lost_is_sent_again(client: httpx.Client) -> None:
    """A job row missing from ClickHouse behind the watermark (as a transaction that
    committed after a later one was copied leaves it) is found in the overlap and sent
    again. A later run moves the watermark past it first. Serial: a tick with nothing
    new is the one that only resends. Told by when the copy was made: the sync looks every
    second, so the row can be back before a read sees it gone."""
    first = _run(client, [{"id": 1}, {"id": 2}, {"id": 3}])
    assert _ended(client, first)["state"] == "completed"
    jobs = [j["job_id"] for j in _postgres_jobs(first)]
    wait_until_copied(jobs, "job_outcomes", "job_id")
    later = _run(client, [{"id": 1}])
    assert _ended(client, later)["state"] == "completed"
    wait_until_copied([j["job_id"] for j in _postgres_jobs(later)], "job_outcomes", "job_id")

    lost = jobs[0]
    (copied_at,) = _copies(lost)
    query(
        f"ALTER TABLE {DATABASE}.job_outcomes DELETE WHERE job_id = {{id:String}} "
        "SETTINGS mutations_sync = 1",
        id=lost,
    )
    # The first copy is deleted: any copy there is now was sent again.
    wait_until_copied([lost], "job_outcomes", "job_id", timeout=30)
    (sent_again_at,) = _copies(lost)
    assert sent_again_at > copied_at
    assert sorted(o["job_id"] for o in _outcomes(first)) == sorted(jobs)


def test_a_history_table_gone_is_named_and_a_retry_waits(client: httpx.Client) -> None:
    """``job_outcomes`` renamed away: a retry of a failure already copied cannot confirm
    it (the query fails), so it answers 409; the next job insert fails, the sync checks
    the schema again and fails on it (counted under stream "schema"), and once the table
    is back the jobs are copied. Renames a table: serial."""
    failed = _run(client, [{"id": 1, "fail": True}])
    assert _ended(client, failed)["state"] == "failed"
    wait_until_copied([j["job_id"] for j in _postgres_jobs(failed)], "job_outcomes", "job_id")
    schema_errors = _sync_errors(client, "schema")
    query(f"RENAME TABLE {DATABASE}.job_outcomes TO {DATABASE}.job_outcomes_away")
    try:
        refused = client.post(f"/executions/{failed}/retry-failed")
        assert refused.status_code == 409, refused.text

        after = _run(client, [{"id": 1}])
        assert _ended(client, after)["state"] == "completed"
        deadline = time.time() + 60
        while time.time() < deadline and _sync_errors(client, "schema") <= schema_errors:
            time.sleep(POLL_INTERVAL)
        assert _sync_errors(client, "schema") > schema_errors
    finally:
        query(f"RENAME TABLE {DATABASE}.job_outcomes_away TO {DATABASE}.job_outcomes")
    wait_until_copied([j["job_id"] for j in _postgres_jobs(after)], "job_outcomes", "job_id")


def _pending_executions_batch() -> Any:
    engine = create_engine(DATABASE_URL)
    try:
        with engine.connect() as connection:
            return connection.execute(
                text("SELECT pending_ids FROM analytics_sync_state WHERE stream = 'executions'")
            ).scalar_one()
    finally:
        engine.dispose()


def test_a_batch_clickhouse_refused_is_resent_with_its_token(client: httpx.Client) -> None:
    """ClickHouse refuses the insert (``parts_to_throw_insert`` = 1 on ``executions``,
    which already holds a part) while it still answers: the batch, saved before the
    insert, stays pending (whichever runs ended first: one batch at a time, this test's
    run or a scheduled one); once inserts are taken again it is resent with the same ids
    and token, and each of its runs is stored once. Changes a table setting: serial."""
    query(f"ALTER TABLE {DATABASE}.executions MODIFY SETTING parts_to_throw_insert = 1")
    try:
        execution_id = _run(client, [{"id": 1}])
        assert _ended(client, execution_id)["state"] == "completed"
        # The runs that end next are saved as the pending batch, sent at the first
        # insert ClickHouse refuses; nothing after it is sent while it waits
        deadline = time.time() + 60
        pending: Any = None
        while time.time() < deadline and not pending:
            pending = _pending_executions_batch()
            time.sleep(POLL_INTERVAL)
        assert pending, "no batch left pending while ClickHouse refused inserts"
        assert not query(
            f"SELECT execution_id FROM {DATABASE}.executions "
            "WHERE has({ids:Array(String)}, execution_id)",
            ids="[" + ",".join(f"'{i}'" for i in pending) + "]",
        )
    finally:
        query(f"ALTER TABLE {DATABASE}.executions RESET SETTING parts_to_throw_insert")
    wait_until_copied(pending)
    deadline = time.time() + 30
    while time.time() < deadline and _pending_executions_batch():
        time.sleep(POLL_INTERVAL)
    # Not FINAL: the stored rows themselves, one each
    stored = query(
        f"SELECT execution_id, count() AS n FROM {DATABASE}.executions "
        "WHERE has({ids:Array(String)}, execution_id) GROUP BY execution_id",
        ids="[" + ",".join(f"'{i}'" for i in pending) + "]",
    )
    assert {r["execution_id"]: int(r["n"]) for r in stored} == dict.fromkeys(pending, 1)


def test_a_manager_killed_and_restarted_copies_at_once(client: httpx.Client) -> None:
    """A manager killed holding the sync's lease (no time to release it) and started
    again on the same host frees that lease at its first tick, instead of standing by
    for ANALYTICS_SYNC_LEASE_SECONDS (60 here). Restarts the manager: serial."""
    # A graceful restart first: the e2e coverage of a process is written as it exits, so
    # the one killed below must not be the one that served the tests before this one.
    _restart_manager()
    wait_until_copied([_run_and_end(client)])  # the sync holds its lease now
    restarted = datetime.now(timezone.utc).isoformat()
    _restart_manager(kill=True)
    execution_id = _run_and_end(client)
    wait_until_copied([execution_id], timeout=30)  # well inside the dead holder's lease
    assert _shipped("analytics_lease_freed", restarted)


def _run_and_end(client: httpx.Client) -> str:
    execution_id = _run(client, [{"id": 1}])
    assert _ended(client, execution_id)["state"] == "completed"
    return execution_id


def test_a_retry_with_clickhouse_not_answering_is_a_409_in_time(client: httpx.Client) -> None:
    """ClickHouse paused: connections open and nothing answers, so every request waits
    out its timeout. Through the public API (10 s to the manager), the retry's history
    check still answers in time, a 409, instead of the API giving up with a 502 while
    the manager goes on. Pauses ClickHouse: serial."""
    from tests.e2e.conftest import API_URL

    execution_id = _run(client, [{"id": 1, "fail": True}])
    assert _ended(client, execution_id)["state"] == "failed"
    subprocess.run(
        ["docker", "pause", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
    )
    try:
        with httpx.Client(base_url=API_URL, timeout=60.0) as api:
            started = time.monotonic()
            answer = api.post(f"/executions/{execution_id}/retry-failed")
            took = time.monotonic() - started
        assert answer.status_code == 409, answer.text
        assert took < 10, took
        assert [j["state"] for j in _postgres_jobs(execution_id)] == ["failed"]  # not requeued
    finally:
        subprocess.run(
            ["docker", "unpause", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
        )
        _clickhouse_up()


OTHER_MANAGER = "e2e-other-manager:1"


def _on_sync_state(*statements: str) -> List[Any]:
    """Run ``statements`` on ``analytics_sync_state`` in one transaction (``:other`` is
    the other manager); the first column of the last one's rows."""
    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as connection:
            rows: List[Any] = []
            for statement in statements:
                result = connection.execute(text(statement), {"other": OTHER_MANAGER})
                rows = list(result.scalars()) if result.returns_rows else []
            return rows
    finally:
        engine.dispose()


def _seconds_since_heartbeat() -> float:
    [age] = _on_sync_state(
        "SELECT extract(epoch FROM timezone('UTC', clock_timestamp()) - heartbeat_at)::float "
        "FROM analytics_sync_state WHERE stream = 'lease'"
    )
    return float(age)


def _copied_jobs(execution_ids: List[str]) -> Dict[str, int]:
    """Rows per job of the runs in ClickHouse, as stored (no ``FINAL``)."""
    rows = query(
        f"SELECT job_id, count() AS n FROM {DATABASE}.job_outcomes "
        "WHERE has({ids:Array(String)}, execution_id) GROUP BY job_id",
        ids="[" + ",".join(f"'{i}'" for i in execution_ids) + "]",
    )
    return {str(r["job_id"]): int(r["n"]) for r in rows}


@pytest.mark.serial
def test_a_manager_that_stalled_past_its_lease_sends_nothing_more(client: httpx.Client) -> None:
    """ClickHouse stops answering while the manager's sync is in a round, and another
    manager takes the lease over meanwhile. When ClickHouse answers again the first one
    sends nothing of what it had left and stands by; once the lease is free it copies the
    runs, each job once. The other manager is its lease row, written here. Pauses
    ClickHouse for a few seconds, well under the sync's 30 s request timeout: serial."""
    # Copied just now, so a round asks ClickHouse about it first (the overlap) and waits
    wait_until_copied([_run_and_end(client)])
    deadline = time.time() + 30
    while client.get("/analytics/status").json()["last_error_type"] and time.time() < deadline:
        time.sleep(POLL_INTERVAL)  # a failure of an earlier test, until a round has passed

    subprocess.run(
        ["docker", "pause", CLICKHOUSE_CONTAINER], check=True, capture_output=True, timeout=60
    )
    paused_at = time.monotonic()
    try:
        try:
            # Its job asks for child runs, so every stream has something to send: whichever
            # one the round waits in, it has rows left when ClickHouse answers.
            started = client.post("/run", json={"pipeline_name": "e2e_start_parent"})
            assert started.status_code == 202, started.text
            stalled = str(started.json()["execution_id"])
            assert _ended(client, stalled)["state"] == "completed"
            # A round starts every second and renews the heartbeat: 3 s old, one is waiting
            while _seconds_since_heartbeat() < 3:
                assert time.monotonic() - paused_at < 20, "the sync did not wait on ClickHouse"
                time.sleep(POLL_INTERVAL)
            taken_over = datetime.now(timezone.utc).isoformat()
            _on_sync_state(
                "UPDATE analytics_sync_state SET owner = :other, "
                "heartbeat_at = timezone('UTC', clock_timestamp()) WHERE stream = 'lease'",
                # A batch of another run, if one was on its way: resent and confirmed
                "UPDATE analytics_sync_state SET watermark_ts = pending_to_ts, "
                "watermark_id = pending_to_id, pending_ids = NULL, pending_to_ts = NULL, "
                "pending_to_id = NULL, pending_token = NULL WHERE pending_token IS NOT NULL",
            )
        finally:
            subprocess.run(
                ["docker", "unpause", CLICKHOUSE_CONTAINER],
                check=True,
                capture_output=True,
                timeout=60,
            )
        # Had the request timed out, the round would have ended as a failure instead
        assert time.monotonic() - paused_at < 30
        wait_until_up()

        line = _shipped("analytics_sync_lease", taken_over)
        assert line["holding"] is False, line
        while_held = _run_and_end(client)  # its end wakes the sync at once
        status = client.get("/analytics/status").json()
        assert status["sync_owner"] == OTHER_MANAGER
        assert status["last_error_type"] is None, status
        assert [s["pending_rows"] for s in status["streams"]] == [0, 0, 0]
        assert {s["stream"]: s["lag_seconds"] > 0 for s in status["streams"]} == {
            "executions": True,
            "jobs": True,
            "pipeline_starts": True,
        }
        # The holder reports the lag: this manager's gauge is gone, not left at its last value
        assert "reflowfy_analytics_sync_lag_seconds{" not in client.get("/metrics").text
        assert _copied_jobs([stalled, while_held]) == {}
        assert not query(
            f"SELECT execution_id FROM {DATABASE}.executions "
            "WHERE has({ids:Array(String)}, execution_id)",
            ids=f"['{stalled}','{while_held}']",
        )
    finally:
        _on_sync_state(
            "UPDATE analytics_sync_state SET owner = NULL, heartbeat_at = NULL "
            "WHERE stream = 'lease' AND owner = :other"
        )

    jobs = [j["job_id"] for i in (stalled, while_held) for j in _postgres_jobs(i)]
    wait_until_copied([stalled, while_held])
    wait_until_copied(jobs, "job_outcomes", "job_id")
    assert _copied_jobs([stalled, while_held]) == dict.fromkeys(jobs, 1)
    assert client.get("/analytics/status").json()["sync_owner"] != OTHER_MANAGER


@pytest.mark.serial
def test_more_late_rows_than_one_batch_are_each_sent_once(client: httpx.Client) -> None:
    """10,001 jobs whose transactions committed after a later one was copied: one more than
    a batch holds. The rest of them waited for the next round, which began with the same
    ones. Serial: every round reads them until they are deleted."""
    execution_id = _run_and_end(client)
    wait_until_copied([j["job_id"] for j in _postgres_jobs(execution_id)], "job_outcomes", "job_id")
    engine = create_engine(DATABASE_URL)
    late = f"late-{uuid.uuid4().hex[:8]}"
    try:
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO jobs (job_id, execution_id, job_payload, batch_number, state,"
                    " processed_records, created_at, updated_at, completed_at)"
                    " SELECT :late || '-' || n, :run, '{}', 1, 'completed', 0, t, t, t"
                    " FROM generate_series(1, 10001) n, (SELECT watermark_ts"
                    " - interval '1 second' AS t FROM analytics_sync_state"
                    " WHERE stream = 'jobs') w"
                ),
                {"late": late, "run": execution_id},
            )
        copied = (
            f"SELECT count() AS n, uniqExact(job_id) AS jobs FROM {DATABASE}.job_outcomes "
            "WHERE startsWith(job_id, {late:String})"
        )
        deadline = time.time() + 60
        while int(query(copied, late=late)[0]["jobs"]) < 10_001:
            assert time.time() < deadline, query(copied, late=late)
            time.sleep(POLL_INTERVAL)
        assert int(query(copied, late=late)[0]["n"]) == 10_001
    finally:
        with engine.begin() as connection:
            connection.execute(
                text("DELETE FROM jobs WHERE starts_with(job_id, :late)"), {"late": late}
            )
        engine.dispose()


@pytest.mark.serial
def test_a_batch_another_manager_confirmed_is_not_confirmed_again(client: httpx.Client) -> None:
    """Between this manager's insert and its confirmation another one, which took a stalled
    lease over, has finished the batch: this one stops its round there. The other manager is
    a statement that confirms a pending batch as soon as there is one. Serial: it would
    confirm the other tests' batches too."""
    since = datetime.now(timezone.utc).isoformat()
    engine = create_engine(DATABASE_URL)
    confirm = text(
        "UPDATE analytics_sync_state SET watermark_ts = pending_to_ts, "
        "watermark_id = pending_to_id, pending_ids = NULL, pending_to_ts = NULL, "
        "pending_to_id = NULL, pending_token = NULL "
        "WHERE stream = 'jobs' AND pending_token IS NOT NULL"
    )
    runs: List[str] = []
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as other:
            deadline = time.time() + 60
            confirmed = False
            while not confirmed:
                assert time.time() < deadline, "no batch was seen on its way"
                started = client.post("/run", json={"pipeline_name": "e2e_start_plain_child"})
                assert started.status_code == 202, started.text
                runs.append(str(started.json()["execution_id"]))
                look_until = time.time() + 3
                while not confirmed and time.time() < look_until:
                    confirmed = other.execute(confirm).rowcount == 1
    finally:
        engine.dispose()

    line = _shipped("analytics_sync_lease", since)
    assert line["holding"] is False, line
    for execution_id in runs:
        assert _ended(client, execution_id)["state"] == "completed"
    runs.append(_run_and_end(client))  # and it goes on: the lease is its own again
    jobs = [j["job_id"] for i in runs for j in _postgres_jobs(i)]
    wait_until_copied(jobs, "job_outcomes", "job_id")
    assert _copied_jobs(runs) == dict.fromkeys(jobs, 1)
