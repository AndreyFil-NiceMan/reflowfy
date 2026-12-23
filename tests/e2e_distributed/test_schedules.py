"""Pausing and resuming a cron schedule, with runs going over Kafka to real workers.

A pause stops only the scheduler's runs: a paused schedule that is due does not fire, a
manual ``/run`` still reaches the workers and delivers, and a resumed schedule fires again
at its next cron time (not at once). Pause and resume go through the public API when
``E2E_DIST_API_URL`` is set (it forwards to the manager), else to the manager directly.
"""

import datetime as dt
import os
import time
from typing import Any, Dict, Iterator, Optional

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

PIPELINE = "dist_scheduled"
API_URL = os.getenv("E2E_DIST_API_URL", "")
# The scheduler polls every PIPELINE_SCHEDULER_POLL_INTERVAL_SECONDS (30 by default; 2 on
# the local E2E stack): a schedule that was going to fire has done so by then.
POLL_SLACK_S = float(os.getenv("E2E_DIST_SCHEDULER_POLL_SECONDS", "30")) + 5
# Optional: the deployment's database as the test host reaches it. With it the test makes
# the schedule due instead of waiting for its cron minute (up to 60 s, twice); without it
# (a remote cluster) it waits as before.
DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def _parse(ts: str) -> dt.datetime:
    return dt.datetime.fromisoformat(ts.rstrip("Z").split("+")[0])


@pytest.fixture
def routes(manager: Manager) -> Iterator[httpx.Client]:
    """Where pause/resume are sent: the API if configured, else the manager."""
    client = httpx.Client(base_url=API_URL, timeout=60.0) if API_URL else manager.http
    yield client
    if API_URL:
        client.close()


@pytest.fixture
def control(routes: httpx.Client) -> Iterator[httpx.Client]:
    """``routes`` for a test that changes the schedule: it is left paused afterwards (see
    dist_schedule_pipelines.py). Only one test does, so the suite can run in parallel."""
    yield routes
    routes.post(f"/schedules/{PIPELINE}/pause", json={"reason": "distributed suite idle"})


def _schedule(manager: Manager) -> Dict[str, Any]:
    response = manager.http.get(f"/schedules/{PIPELINE}")
    assert response.status_code == 200, f"{PIPELINE} has no schedule: {response.text}"
    (schedule,) = response.json()["schedules"]
    return dict(schedule)


def _board_row(manager: Manager) -> Dict[str, Any]:
    """dist_scheduled's row of the console's schedule board (``GET /schedules?upcoming=3``)."""
    board = manager.http.get("/schedules", params={"upcoming": 3}).json()["schedules"]
    (row,) = [s for s in board if s["pipeline_name"] == PIPELINE]
    return dict(row)


def _make_due() -> bool:
    """Set the schedule's next_run_at a second in the past, as if its cron time had come.
    What fires it is unchanged: the scheduler's own query for enabled, unpaused rows with
    next_run_at <= now. False when no database is configured."""
    if not DATABASE_URL:
        return False
    from sqlalchemy import create_engine, text

    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as conn:
            updated = conn.execute(
                text(
                    "UPDATE pipeline_schedules"
                    " SET next_run_at = (now() AT TIME ZONE 'utc') - interval '1 second'"
                    " WHERE pipeline_name = :pipeline"
                ),
                {"pipeline": PIPELINE},
            ).rowcount
    finally:
        engine.dispose()
    assert updated == 1, f"{PIPELINE}: {updated} schedule rows"
    return True


def _wait_for_fire(manager: Manager, after: Optional[str], timeout: float) -> str:
    deadline = time.time() + timeout
    while time.time() < deadline:
        last = _schedule(manager)["last_execution_id"]
        if last and last != after:
            return str(last)
        time.sleep(2)
    raise AssertionError(f"{PIPELINE} did not fire within {timeout}s of its resume")


@pytest.mark.slow
def test_a_paused_schedule_stops_cron_runs_only(
    manager: Manager, sink: Sink, control: httpx.Client, params: Any, channel: str
) -> None:
    # The last run left it paused (see the fixture): resume first, so the pause below
    # holds back a fire time that is still ahead, not one long past.
    assert control.post(f"/schedules/{PIPELINE}/resume").status_code == 200
    response = control.post(f"/schedules/{PIPELINE}/pause", json={"reason": "dist test"})
    assert response.status_code == 200, response.text
    assert response.json()["schedules"][0]["paused"] is True

    # A fire that began before the pause may still land; after that, none may.
    time.sleep(POLL_SLACK_S)
    held = _schedule(manager)
    assert (held["paused"], held["paused_reason"]) == (True, "dist test")
    # The console's board: a paused schedule has no fire times ahead
    assert _board_row(manager)["upcoming_runs"] == []
    last_before = held["last_execution_id"]
    if _make_due():
        time.sleep(POLL_SLACK_S)  # several polls see it due
    else:
        fire_at = _parse(held["next_run_at"])
        while _now() < fire_at + dt.timedelta(seconds=POLL_SLACK_S):
            time.sleep(2)
    still = _schedule(manager)
    assert still["last_execution_id"] == last_before, "a paused schedule fired"

    # A manual run is not a cron run: it goes through Kafka to the workers and delivers.
    execution_id = manager.run(PIPELINE, params(total=6, per_job=2))
    stats = manager.wait(execution_id)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 3), stats
    assert_exactly_once(sink, channel, range(1, 7))

    response = control.post(f"/schedules/{PIPELINE}/resume")
    assert response.status_code == 200, response.text
    (resumed,) = response.json()["schedules"]
    assert resumed["paused"] is False
    assert _parse(resumed["next_run_at"]) > _now() - dt.timedelta(seconds=1)  # not at once
    # Resumed, the board lists its next three fire times: next_run_at, then a minute apart
    # ("* * * * *")
    row = _board_row(manager)  # one read: a fire in between moves both together
    upcoming = [_parse(t) for t in row["upcoming_runs"]]
    assert upcoming[0] == _parse(row["next_run_at"])
    assert [b - a for a, b in zip(upcoming, upcoming[1:])] == [dt.timedelta(minutes=1)] * 2

    _make_due()
    fired = _wait_for_fire(manager, last_before, timeout=60 + 2 * POLL_SLACK_S)
    assert fired.startswith("sched-default-")
    stats = manager.wait(fired)
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 2), stats


def test_pausing_an_unknown_schedule_is_404(routes: httpx.Client) -> None:
    for path in (f"/schedules/{PIPELINE}/nope/pause", "/schedules/dist_no_such/resume"):
        response = routes.post(path)
        assert response.status_code == 404, response.text
