"""The manager answers and dispatches whatever is open, with the runs' jobs going over
Kafka to real workers (pipelines in ``pipelines/dist_open_runs_pipelines.py``).

Each open run used to hold one of the routes' 40 threads and ten reads at once stopped the
event loop; ``/errors`` read every failed job; a manual run swallowed a due cron run.
"""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List

import httpx
from sqlalchemy import create_engine, text

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
OPEN_RUN = "dist_open_run"
SCHEDULED = "dist_due_schedule"
OPEN_RUNS = 45

Params = Callable[..., Dict[str, Any]]


def test_a_run_goes_through_while_more_runs_are_open_than_the_routes_have_threads(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    idle = params(run=f"{channel}-idle")
    ids: List[str] = []
    try:
        ids += [manager.run(OPEN_RUN, idle) for _ in range(OPEN_RUNS)]

        # Accepted, planned, dispatched and delivered beside them; its reads come at once.
        through = manager.run(OPEN_RUN, params(total=20), rate_limit=0)
        with ThreadPoolExecutor(30) as pool:
            states = list(pool.map(lambda _: manager.stats(through)["state"], range(60)))
        assert set(states) <= {"pending", "running", "completed"}
        assert manager.wait(through, timeout=120)["state"] == "completed"
        assert_exactly_once(sink, channel, range(20))

        assert manager.stats(ids[-1])["state"] == "running"
        assert manager.post(f"/executions/{ids[0]}/cancel").status_code == 200
        assert manager.stats(ids[0])["state"] == "cancelled"
    finally:
        for execution_id in ids[1:]:
            manager.post(f"/executions/{execution_id}/cancel")
        sink.reset(f"{channel}-idle")


def test_the_errors_the_workers_wrote_are_read_page_by_page(
    manager: Manager, params: Params
) -> None:
    with httpx.Client(base_url=API_URL, timeout=60.0) as api:
        listed = api.get("/pipelines").json()["pipelines"]
        path = next(p["run_path"] for p in listed if p["name"] == OPEN_RUN)
        accepted = api.post(path, params=params(total=5, fail=True, rate_limit=0))
        assert accepted.status_code == 200, accepted.text
        execution_id = accepted.json()["execution_id"]
        assert manager.wait(execution_id, timeout=120)["state"] == "failed"

        for client in (manager.http, api):
            url = f"/executions/{execution_id}/errors"
            every = client.get(url).json()
            assert len(every) == 5
            assert all("asked to fail" in row["error_message"] for row in every)
            assert client.get(url, params={"limit": 3, "offset": 3}).json() == every[3:]
            page = client.get(f"{url}/page", params={"limit": 3}).json()
            assert page["items"] == every[:3] and page["next_cursor"]


def test_a_manual_run_leaves_a_due_cron_run_alone(manager: Manager) -> None:
    def last_execution() -> Any:
        (row,) = manager.http.get(f"/schedules/{SCHEDULED}").json()["schedules"]
        return row["last_execution_id"]

    before = last_execution()
    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as conn:  # its cron time has come, and no poll has seen it yet
            conn.execute(
                text(
                    "UPDATE pipeline_schedules SET next_run_at ="
                    " (now() AT TIME ZONE 'utc') - interval '1 second' WHERE pipeline_name = :name"
                ),
                {"name": SCHEDULED},
            )
    finally:
        engine.dispose()
    manual = manager.run(SCHEDULED, {})

    deadline = time.time() + 60
    while last_execution() == before and time.time() < deadline:
        time.sleep(0.25)

    fired = last_execution()
    assert fired not in (before, manual), "the cron run that was due never started"
    assert manager.wait(fired, timeout=120)["state"] == "completed"
