"""The manager answers whatever is open, asked for or stored (pipelines in
``test_pipelines/open_runs_pipelines.py``).

- 45 runs open at once: each used to hold one of the routes' 40 threads, so every route
  but ``/health`` (``/cancel`` too) hung from the 40th on;
- 60 reads at once: more than the database pool's ten connections stopped the event loop,
  ``/health`` included, until the pool timed out;
- ``/errors`` answers a page, not every failed job of the execution;
- a manual run does not swallow a cron run that is already due.
"""

import json
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

# The stack's Postgres (the manager's database) as the tests reach it.
DATABASE_URL = (
    os.getenv("E2E_DATABASE_URL")
    or os.getenv("SQL_CONNECTION_URL")
    or "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
OPEN_RUN = "e2e_open_run"
SCHEDULED = "e2e_due_schedule"
OPEN_RUNS = 45
#: Generous for a busy stack, far below the 30 s a request waited for a connection.
ANSWER_SECONDS = 15.0


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=ANSWER_SECONDS) as client:
        yield client


@pytest.fixture(scope="module")
def api(manager: httpx.Client) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=ANSWER_SECONDS) as client:
        yield client


@pytest.fixture(scope="module")
def database() -> Iterator[Any]:
    engine = create_engine(DATABASE_URL)
    yield engine
    engine.dispose()


def _run(manager: httpx.Client, **request: Any) -> str:
    response = manager.post("/run", json={"pipeline_name": OPEN_RUN, **request})
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _wait_for_state(
    manager: httpx.Client, execution_id: str, state: str, jobs: int = 0
) -> Dict[str, Any]:
    deadline = time.time() + 60
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats["state"] == state and stats["total_jobs"] >= jobs:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"not {state} with {jobs} job(s): {stats}")


def test_open_runs_leave_every_route_answering(manager: httpx.Client, api: httpx.Client) -> None:
    ids: List[str] = []
    try:
        # Every request has ANSWER_SECONDS: the 41st /run used to wait for a run to end.
        accepted = api.post(f"/pipelines/{OPEN_RUN}/run")
        assert accepted.status_code == 200, accepted.text
        ids.append(accepted.json()["execution_id"])
        ids += [_run(manager) for _ in range(OPEN_RUNS - 1)]

        for execution_id in (*ids[:2], ids[-1]):  # the last one is planned and driven too
            _wait_for_state(manager, execution_id, "running", jobs=3)
        assert manager.get("/executions", params={"pipeline": OPEN_RUN}).status_code == 200

        # A run paused and resumed while the others are open goes on.
        assert manager.post(f"/executions/{ids[1]}/pause").status_code == 200
        assert manager.post(f"/executions/{ids[1]}/resume").status_code == 200
        assert manager.post(f"/executions/{ids[0]}/cancel").status_code == 200
        _wait_for_state(manager, ids[0], "cancelled")
    finally:
        for execution_id in ids[1:]:
            manager.post(f"/executions/{execution_id}/cancel")


def test_many_reads_at_once_leave_health_answering(manager: httpx.Client) -> None:
    execution_id = _run(manager, rate_limit=0)
    slowest = 0.0
    done = threading.Event()

    def watch_health() -> None:
        nonlocal slowest
        while not done.is_set():
            asked = time.monotonic()
            httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=120)
            slowest = max(slowest, time.monotonic() - asked)
            time.sleep(0.05)

    watcher = threading.Thread(target=watch_health)
    watcher.start()
    try:
        with ThreadPoolExecutor(60) as pool:
            answers = pool.map(
                lambda _: httpx.get(
                    f"{REFLOW_MANAGER_URL}/executions/{execution_id}/stats", timeout=120
                ).status_code,
                range(60),
            )
            assert set(answers) == {200}
    finally:
        done.set()
        watcher.join()
    assert slowest < ANSWER_SECONDS


def test_failed_jobs_are_read_page_by_page(manager: httpx.Client, api: httpx.Client) -> None:
    execution_id = _run(manager, rate_limit=0, runtime_params={"fail": True})
    _wait_for_state(manager, execution_id, "failed")
    url = f"/executions/{execution_id}/errors"

    for client in (manager, api):
        every = client.get(url).json()
        assert len(every) == 3
        assert all("asked to fail" in row["error_message"] for row in every)
        assert client.get(url, params={"limit": 2}).json() == every[:2]
        assert client.get(url, params={"limit": 2, "offset": 2}).json() == every[2:]
        assert client.get(url, params={"limit": 1001}).status_code == 422

        page = client.get(f"{url}/page", params={"limit": 2}).json()
        rest = client.get(f"{url}/page", params={"limit": 2, "cursor": page["next_cursor"]}).json()
        assert page["items"] + rest["items"] == every
        assert rest["next_cursor"] is None
        assert client.get(f"{url}/page", params={"cursor": "nonsense"}).status_code == 422


def test_errors_of_a_large_failed_run_are_capped(manager: httpx.Client, database: Any) -> None:
    execution_id = f"e2e-capped-{uuid.uuid4().hex[:8]}"
    with database.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO executions (execution_id, pipeline_name, state, runtime_params,"
                " total_jobs, jobs_dispatched, jobs_completed, jobs_failed, deduplicated_jobs,"
                " plan_complete, no_data, depth, created_at, updated_at, completed_at,"
                " hooks_fired_at, hooks_finished_at)"
                " VALUES (:id, :pipeline, 'failed', '{}', 1200, 1200, 0, 1200, 0, true, false, 0,"
                " now(), now(), now(), now(), now())"
            ),
            {"id": execution_id, "pipeline": OPEN_RUN},
        )
        conn.execute(
            text(
                "INSERT INTO jobs (job_id, execution_id, job_payload, batch_number, state,"
                " attempts, processed_records, error_message, created_at, updated_at)"
                " SELECT :id || '-' || lpad(n::text, 4, '0'), :id, CAST(:payload AS json), 1,"
                " 'failed', 1, 0, 'boom', now(), now() FROM generate_series(1, 1200) n"
            ),
            {"id": execution_id, "payload": json.dumps({})},
        )

    first = manager.get(f"/executions/{execution_id}/errors").json()
    rest = manager.get(f"/executions/{execution_id}/errors", params={"offset": 1000}).json()

    assert (len(first), len(rest)) == (1000, 200)
    assert len({row["job_id"] for row in first + rest}) == 1200


def test_a_manual_run_leaves_a_due_cron_run_alone(manager: httpx.Client, database: Any) -> None:
    def schedule() -> Dict[str, Any]:
        (row,) = manager.get(f"/schedules/{SCHEDULED}").json()["schedules"]
        return dict(row)

    before = schedule()["last_execution_id"]
    with database.begin() as conn:  # its cron time has come, and no poll has seen it yet
        conn.execute(
            text(
                "UPDATE pipeline_schedules SET next_run_at ="
                " (now() AT TIME ZONE 'utc') - interval '1 second' WHERE pipeline_name = :name"
            ),
            {"name": SCHEDULED},
        )
    response = manager.post("/run", json={"pipeline_name": SCHEDULED})
    assert response.status_code == 202, response.text

    deadline = time.time() + 40
    while time.time() < deadline:
        fired = schedule()["last_execution_id"]
        if fired != before:
            assert fired != response.json()["execution_id"]
            return
        time.sleep(POLL_INTERVAL)
    raise AssertionError("the cron run that was due never started")
