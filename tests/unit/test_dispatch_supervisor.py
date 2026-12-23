"""Online recovery must respect ownership, planning and dispatch mode."""

import asyncio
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
    thread = Mock()

    async def tick(seconds):
        assert seconds == 30
        if scans.call_count >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(sup.asyncio, "sleep", tick)
    monkeypatch.setattr(sup, "_candidates", scans)
    monkeypatch.setattr(sup, "threading", Mock(Thread=thread))
    with pytest.raises(asyncio.CancelledError):
        await sup._watch(Mock())
    thread.return_value.start.assert_called_once()


@pytest.mark.parametrize("mode", ["local", "distributed"])
async def test_supervisor_lifetime(monkeypatch, mode):
    monkeypatch.setenv("EXECUTION_MODE", mode)
    before = asyncio.all_tasks()
    async with sup.supervise(Mock()):
        started = asyncio.all_tasks() - before
        assert len(started) == 1  # local mode too: it fails plans whose planner is gone
    assert all(t.done() for t in started)
