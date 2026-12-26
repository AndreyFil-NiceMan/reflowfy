"""Online recovery must respect ownership, planning and dispatch mode."""

import asyncio
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from reflowfy.reflow_manager import supervisor as sup
from reflowfy.store.models import Base, Execution


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path}/takeover.db")
    Base.metadata.create_all(engine)
    sessions = sessionmaker(engine)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    stale = now - timedelta(seconds=sup.DRIVER_LEASE_SECONDS + 60)
    with sessions.begin() as db:
        for key in (
            "lost",
            "fresh",
            "local",
            "legacy",
            "planning",
            "paused",
            "completed",
            "unclaimed",
            "new",
        ):
            db.add(
                Execution(
                    execution_id=key,
                    pipeline_name="pipe",
                    rate_limit=13,
                    state=key if key in ("paused", "completed") else "running",
                    plan_complete=key != "planning",
                    distributed_plan=None if key == "legacy" else key != "local",
                    driver_id=None if key in ("new", "unclaimed") else "old",
                    driver_heartbeat_at=(
                        None if key in ("new", "unclaimed") else now if key == "fresh" else stale
                    ),
                    updated_at=now if key == "new" else stale,
                )
            )
    yield sessions
    engine.dispose()


def test_only_stale_distributed_plans_are_claimed_once(sessions, monkeypatch):
    manager = Mock()
    monkeypatch.setattr(sup, "make_manager", manager)
    assert sup._candidates(sessions) == ["lost", "unclaimed"]
    for key in ("lost", "lost", "paused", "fresh", "legacy", "local", "planning", "new"):
        sup._take_over(sessions, key)
    with sessions() as db:
        owner = db.get(Execution, "lost").driver_id
    assert owner and owner != "old"
    manager.return_value.pipeline_runner.drive_claimed.assert_called_once_with(
        "lost", "pipe", 13, owner
    )
    assert sup._candidates(sessions) == ["unclaimed"]


def test_unavailable_database_does_not_escape_recovery_thread(caplog):
    sup._take_over(Mock(side_effect=OSError("offline")), "id")
    assert "Could not recover dispatch" in caplog.text


async def test_watch_survives_scan_failure_and_deduplicates_threads(monkeypatch):
    scans = Mock(side_effect=[OSError(), ["lost", "lost"], ["lost"]])
    start = Mock()

    async def tick(seconds):
        assert seconds == 30
        if scans.call_count >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(sup.asyncio, "sleep", tick)
    monkeypatch.setattr(sup, "_candidates", scans)
    monkeypatch.setattr(sup, "on_thread_of_its_own", start)
    with pytest.raises(asyncio.CancelledError):
        await sup._watch(Mock())
    start.assert_called_once()


def test_a_run_taken_over_is_handed_over_when_the_manager_stops(monkeypatch):
    """It runs on a tracked thread, so stop_runs waits for it as for any other run."""
    from reflowfy.reflow_manager import drive_loop, start

    monkeypatch.setattr(drive_loop, "STOPPING", threading.Event())
    monkeypatch.setattr(
        sup, "_take_over", lambda sessions, key: drive_loop.STOPPING.wait(timeout=30)
    )
    monkeypatch.setattr(sup, "_candidates", lambda sessions, *abandoned: ["lost"])
    monkeypatch.setattr(sup, "_fail_plans", lambda sessions, suspects: suspects)
    ticks = Mock(side_effect=[None, asyncio.CancelledError])

    async def tick(seconds):
        ticks()

    monkeypatch.setattr(sup.asyncio, "sleep", tick)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(sup._watch(Mock()))
    [run] = [t for t in start._runs if t.name == "run-lost"]
    assert start.stop_runs(timeout=10) == 0
    assert not run.is_alive()


async def test_the_supervisor_stops_before_the_runs_are_handed_over(monkeypatch):
    from reflowfy.reflow_manager import app as manager_app

    order = []

    @asynccontextmanager
    async def supervise(sessions):
        yield
        order.append("supervisor stopped")

    async def nothing():
        pass

    async def shutdown():
        order.append("shutdown")

    monkeypatch.setattr(sup, "supervise", supervise)
    monkeypatch.setattr(manager_app, "_startup", nothing)
    monkeypatch.setattr(manager_app, "_shutdown", shutdown)
    async with manager_app.lifespan(manager_app.app):
        pass
    assert order == ["supervisor stopped", "shutdown"]


@pytest.mark.parametrize("mode", ["local", "distributed"])
async def test_supervisor_lifetime(monkeypatch, mode):
    monkeypatch.setenv("EXECUTION_MODE", mode)
    before = asyncio.all_tasks()
    async with sup.supervise(Mock()):
        started = asyncio.all_tasks() - before
        assert len(started) == 1  # local mode too: it fails plans whose planner is gone
    assert all(t.done() for t in started)


@pytest.mark.parametrize(
    "value, mode",
    [
        (None, "distributed"),
        ("distributed", "distributed"),
        ("local", "local"),
        ("Kafka", "distributed"),
    ],
)
def test_every_reader_of_execution_mode_agrees(monkeypatch, value, mode):
    """A misspelt value sent the jobs to Kafka, while the supervisor and the health report
    took the manager for a local one."""
    from reflowfy.reflow_manager import factory

    if value is None:
        monkeypatch.delenv("EXECUTION_MODE", raising=False)
    else:
        monkeypatch.setenv("EXECUTION_MODE", value)
    assert factory.execution_mode() == mode
    assert factory.make_manager(Mock()).dispatcher.mode == mode


async def test_a_misspelt_mode_is_supervised_as_a_distributed_one(monkeypatch):
    monkeypatch.setenv("EXECUTION_MODE", "Kafka")
    swept = asyncio.Event()
    loop = asyncio.get_running_loop()
    real_sleep = asyncio.sleep

    def candidates(*_args):
        loop.call_soon_threadsafe(swept.set)
        return []

    monkeypatch.setattr(sup, "_fail_plans", lambda *_args: set())
    monkeypatch.setattr(sup, "_candidates", candidates)
    monkeypatch.setattr(sup.asyncio, "sleep", lambda _seconds: real_sleep(0.01))
    async with sup.supervise(Mock()):
        await asyncio.wait_for(swept.wait(), 5)


def test_a_manager_whose_clock_runs_ahead_leaves_live_runs_alone(sessions, monkeypatch):
    """It judged the others' heartbeats by its own clock: every live run looked abandoned."""
    from reflowfy.reflow_manager import execution

    class Ahead(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(seconds=sup.DRIVER_LEASE_SECONDS + 30)

    for module in (sup, execution):
        monkeypatch.setattr(module, "datetime", Ahead, raising=False)

    assert "fresh" not in sup._candidates(sessions)
    with sessions() as db:
        claimed = execution.ExecutionManager(db).claim_driver
        assert claimed("fresh", "me", sup.DRIVER_LEASE_SECONDS) is False
        assert claimed("lost", "me", sup.DRIVER_LEASE_SECONDS) is True
        # What it writes is the database's time too, not a heartbeat from the future.
        db.expire_all()
        beat = db.get(Execution, "lost").driver_heartbeat_at
    assert beat <= datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(seconds=1)


@pytest.mark.parametrize(
    "role, prefix", [("dispatch", ""), ("plan", "plan:"), ("recover", "recover:")]
)
def test_a_restart_frees_the_leases_of_every_role(sessions, role, prefix):
    """The names are read by managers of other versions too: their form is fixed."""
    import os
    import re
    import socket

    from reflowfy.reflow_manager.execution import ExecutionManager
    from reflowfy.reflow_manager.lease import new_owner

    host = socket.gethostname()
    owner = new_owner(role)
    assert re.fullmatch(rf"{prefix}{re.escape(host)}:{os.getpid()}:[0-9a-f]{{8}}", owner)
    with sessions() as db:
        manager = ExecutionManager(db)
        assert manager.claim_driver("new", owner, 60)
        assert manager.release_drivers_on_host(host) == 1
