"""Online recovery must respect ownership, planning and dispatch mode."""

import threading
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


def test_a_sweep_survives_scan_failure_and_deduplicates_threads(monkeypatch):
    monkeypatch.setattr(sup, "_fail_plans", lambda sessions, suspects: suspects)
    monkeypatch.setattr(
        sup, "_candidates", Mock(side_effect=[OSError(), ["lost", "lost"], ["lost"]])
    )
    start = Mock()
    monkeypatch.setattr(sup, "on_thread_of_its_own", start)
    supervisor = sup.Supervisor(Mock())
    assert supervisor.interval_seconds == 30
    for _ in range(3):
        supervisor.tick()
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
    supervisor = sup.Supervisor(Mock())
    supervisor.tick()
    [run] = [t for t in start._runs if t.name == "run-lost"]
    assert start.stop_runs(timeout=10) == 0
    assert not run.is_alive()
    supervisor.tick()  # one the database held up until now
    assert not [t for t in start._runs if t.name == "run-lost"]


@pytest.mark.parametrize("mode, scans", [("local", 0), ("distributed", 1)])
def test_a_local_manager_only_fails_abandoned_plans(monkeypatch, mode, scans):
    monkeypatch.setenv("EXECUTION_MODE", mode)
    fail_plans, candidates = Mock(return_value={"seen"}), Mock(return_value=[])
    monkeypatch.setattr(sup, "_fail_plans", fail_plans)
    monkeypatch.setattr(sup, "_candidates", candidates)
    sessions = Mock()
    supervisor = sup.Supervisor(sessions)
    supervisor.tick()
    supervisor.tick()
    # Twice in a row is what makes a plan abandoned: the second sweep knows the first's
    assert [c.args for c in fail_plans.call_args_list] == [(sessions, set()), (sessions, {"seen"})]
    assert candidates.call_count == 2 * scans


def test_the_first_sweep_waits_and_a_stop_ends_the_wait(monkeypatch):
    swept = threading.Event()
    monkeypatch.setattr(sup.Supervisor, "tick", lambda self: swept.set())
    idle = sup.Supervisor(Mock())
    idle.start()
    idle.stop()  # at once, not after 30 s
    assert idle._thread is None and not swept.is_set()

    monkeypatch.setattr(sup.Supervisor, "interval_seconds", 0.01)
    supervisor = sup.Supervisor(Mock())
    supervisor.start()
    try:
        assert swept.wait(5)
    finally:
        supervisor.stop()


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


def test_a_misspelt_mode_is_supervised_as_a_distributed_one(monkeypatch):
    monkeypatch.setenv("EXECUTION_MODE", "Kafka")
    candidates = Mock(return_value=[])
    monkeypatch.setattr(sup, "_fail_plans", lambda *_args: set())
    monkeypatch.setattr(sup, "_candidates", candidates)
    sup.Supervisor(Mock()).tick()
    candidates.assert_called_once()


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
