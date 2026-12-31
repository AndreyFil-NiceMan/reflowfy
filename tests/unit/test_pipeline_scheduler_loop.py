"""PipelineScheduler's poll loop against a real (SQLite) pipeline_schedules table.

``test_pipeline_scheduler.py`` covers the registry sync and ``test_scheduler_async_dispatch``
the background dispatch; this file covers what fires: ``_poll_and_trigger`` over due,
not-due and disabled schedules, a trigger that cannot start its run, the failure paths of
the dispatch thread, and the loop's start/stop lifecycle.
"""

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Callable, Dict, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from manager_fakes import with_real_savepoints
import reflowfy.reflow_manager.pipeline_scheduler as ps_mod
import reflowfy.reflow_manager.start as start_mod
from reflowfy.reflow_manager import periodic
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.store.models import Base, Execution, PipelineSchedule
from reflowfy.reflow_manager.pipeline_scheduler import PipelineScheduler
from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun, pipeline_registry


class _Scheduled(AbstractPipeline[RuntimeParams]):
    """Stand-in for a scheduled pipeline: the scheduler checks the name is registered."""

    def define_source(self, runtime_params: Any) -> Any:
        return []

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return None


@pytest.fixture(autouse=True)
def _registered_pipelines() -> Any:
    names = ("due", "p", "later", "off")
    for name in names:
        type(f"_Scheduled_{name}", (_Scheduled,), {"name": name})  # registers itself
    yield
    for name in names:
        pipeline_registry.unregister(name)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


@pytest.fixture
def engine():
    # One shared connection: the poll session holds a write lock (Postgres locks rows,
    # SQLite the whole file) while the trigger creates the execution in its own session.
    eng = create_engine(
        "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
    )

    with_real_savepoints(eng)
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def sessions(engine, monkeypatch) -> Callable[[], Session]:
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(ps_mod, "SessionLocal", factory)
    return factory


def _schedule(
    db: Session,
    pipeline: str,
    name: str = "default",
    *,
    due: bool = True,
    enabled: str = "true",
    paused: bool = False,
    cron: str = "*/5 * * * *",
    **params: Any,
) -> None:
    offset = timedelta(minutes=-1 if due else 10)
    db.add(
        PipelineSchedule(
            pipeline_name=pipeline,
            schedule_name=name,
            cron_expression=cron,
            runtime_params=params,
            next_run_at=_now() + offset,
            enabled=enabled,
            paused=paused,
        )
    )
    db.commit()


def _rows(db: Session) -> Dict[str, PipelineSchedule]:
    db.expire_all()
    return {f"{r.pipeline_name}/{r.schedule_name}": r for r in db.query(PipelineSchedule)}


class _Runner:
    """Real ExecutionManager on the test database; jobs recorded, not run."""

    def __init__(self, sessions: Callable[[], Session], ran: List[Dict[str, Any]]) -> None:
        self.execution_manager = ExecutionManager(sessions())
        self._ran = ran

    def run_pipeline_jobs(self, **kwargs: Any) -> None:
        self._ran.append(kwargs)


@pytest.fixture
def sync_threads(monkeypatch):
    """Run the scheduler's dispatch thread inline, so its outcome is visible at once."""

    class _InlineThread:
        def __init__(self, target, name=None, daemon=None):
            self._target = target

        def start(self):
            self._target()

    monkeypatch.setattr(start_mod.threading, "Thread", _InlineThread)


# ----- _poll_and_trigger ----------------------------------------------------------


def test_poll_fires_only_due_enabled_schedules(sessions, sync_threads):
    db = sessions()
    _schedule(db, "due", region="eu")
    _schedule(db, "later", due=False)
    _schedule(db, "off", enabled="false")
    before = _rows(db)
    later_next, off_next = before["later/default"].next_run_at, before["off/default"].next_run_at
    ran: List[Dict[str, Any]] = []
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, ran))

    scheduler._poll_and_trigger()

    rows = _rows(db)
    fired = rows["due/default"]
    assert fired.last_execution_id and fired.last_execution_id.startswith("sched-default-")
    assert fired.last_triggered_at is not None
    assert fired.next_run_at > _now()  # advanced past now
    assert fired.next_run_at.minute % 5 == 0
    assert (rows["later/default"].next_run_at, rows["later/default"].last_triggered_at) == (
        later_next,
        None,
    )
    assert (rows["off/default"].next_run_at, rows["off/default"].last_execution_id) == (
        off_next,
        None,
    )
    execution = db.query(Execution).one()
    assert execution.execution_id == fired.last_execution_id
    assert (execution.pipeline_name, execution.state) == ("due", "pending")
    assert execution.triggered_by == "schedule"
    assert execution.runtime_params == {"region": "eu"}
    assert ran == [
        {
            "execution_id": fired.last_execution_id,
            "pipeline_name": "due",
            "runtime_params": {"region": "eu"},
        }
    ]


def test_a_schedule_declared_again_does_not_fire_for_the_time_it_was_gone(
    sessions, sync_threads, monkeypatch, caplog
):
    """Its next_run_at was from before it was removed: the first poll ran it at once."""
    declared = SimpleNamespace(
        name="p",
        timezone="UTC",
        schedules=[SimpleNamespace(name="default", cron="*/5 * * * *", params={})],
    )
    monkeypatch.setattr(pipeline_registry, "list_all", lambda: [declared])
    db = sessions()
    _schedule(db, "p", enabled="false")
    scheduler = PipelineScheduler(lambda: None)

    with caplog.at_level(logging.INFO, logger="reflowfy"):
        scheduler.sync_schedules_from_registry(db)

    row = _rows(db)["p/default"]
    assert row.enabled == "true" and row.next_run_at > _now()
    assert [r for r in caplog.records if getattr(r, "event", "") == "schedule_reenabled"]
    kept = row.next_run_at
    scheduler.sync_schedules_from_registry(db)  # a plain restart keeps it
    assert _rows(db)["p/default"].next_run_at == kept


def test_a_paused_schedule_does_not_fire_even_when_due(sessions, sync_threads):
    """Pause stops only cron runs: a paused row that is due is left exactly as it was
    (its timer too, so resume decides when it next fires), while its unpaused sibling
    fires."""
    db = sessions()
    _schedule(db, "due", "held", paused=True)
    _schedule(db, "due", "live")
    held_next = _rows(db)["due/held"].next_run_at
    ran: List[Dict[str, Any]] = []

    PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, ran))._poll_and_trigger()

    rows = _rows(db)
    held = rows["due/held"]
    assert (held.next_run_at, held.last_triggered_at, held.last_execution_id) == (
        held_next,
        None,
        None,
    )
    assert rows["due/live"].last_execution_id is not None
    assert [r["execution_id"] for r in ran] == [rows["due/live"].last_execution_id]


def test_each_due_named_schedule_gets_its_own_execution(sessions, sync_threads):
    db = sessions()
    _schedule(db, "p", "morning", mode="fast")
    _schedule(db, "p", "evening", mode="full")
    ran: List[Dict[str, Any]] = []

    PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, ran))._poll_and_trigger()

    assert sorted(r["runtime_params"]["mode"] for r in ran) == ["fast", "full"]
    assert {e.execution_id.split("-")[1] for e in db.query(Execution)} == {"morning", "evening"}


def test_poll_with_nothing_due_triggers_nothing(sessions, monkeypatch):
    db = sessions()
    _schedule(db, "later", due=False)
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: pytest.fail("not called"))
    calls: List[Any] = []
    monkeypatch.setattr(scheduler, "_trigger_pipeline", lambda *a: calls.append(a))

    scheduler._poll_and_trigger()

    assert calls == []


def test_a_poll_error_rolls_back_and_propagates(sessions, monkeypatch, caplog):
    db = sessions()
    _schedule(db, "due")
    before = _rows(db)["due/default"].next_run_at
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: None)

    def half_then_crash(session, schedule, now):
        schedule.next_run_at = now + timedelta(days=1)
        session.flush()
        raise RuntimeError("db went away")

    monkeypatch.setattr(scheduler, "_trigger_pipeline", half_then_crash)

    with pytest.raises(RuntimeError, match="db went away"):
        scheduler._poll_and_trigger()

    assert _rows(db)["due/default"].next_run_at == before  # nothing half-applied
    assert not any(r.levelno == logging.ERROR for r in caplog.records)  # the loop logs it


# ----- _trigger_pipeline ----------------------------------------------------------


def test_trigger_of_a_pipeline_that_is_gone_still_advances_the_timer(sessions, caplog):
    db = sessions()
    _schedule(db, "gone")

    with caplog.at_level(logging.ERROR, logger=ps_mod.__name__):
        PipelineScheduler(lambda: None)._poll_and_trigger()

    row = _rows(db)["gone/default"]
    assert row.last_execution_id is None  # nothing was started
    assert row.last_triggered_at is not None
    assert row.next_run_at > _now()  # no tight retry loop on a permanent error
    assert db.query(Execution).count() == 0
    assert any(
        "Failed to trigger scheduled pipeline 'gone'" in r.getMessage() for r in caplog.records
    )


def test_trigger_whose_execution_cannot_be_created_advances_and_dispatches_nothing(
    sessions, monkeypatch
):
    db = sessions()
    _schedule(db, "due")
    ran: List[Dict[str, Any]] = []

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("insert failed")

    monkeypatch.setattr(ps_mod, "stage_execution", refuse)
    PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, ran))._poll_and_trigger()

    row = _rows(db)["due/default"]
    assert row.last_execution_id is None
    assert row.next_run_at > _now()
    assert ran == []


def test_a_run_is_logged_as_dispatched_only_once_it_is_committed(
    sessions, sync_threads, monkeypatch, caplog
):
    db = sessions()
    _schedule(db, "due")
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, []))

    def dispatched() -> List[Any]:
        return [r for r in caplog.records if getattr(r, "event", "") == "schedule_dispatched"]

    def lost(self: Session) -> None:
        raise RuntimeError("commit lost")

    caplog.set_level(logging.INFO, logger="reflowfy")
    with monkeypatch.context() as patched:
        patched.setattr(Session, "commit", lost)
        with pytest.raises(RuntimeError, match="commit lost"):
            scheduler._poll_and_trigger()
    assert not dispatched()

    scheduler._poll_and_trigger()
    (line,) = dispatched()
    assert (line.pipeline_name, line.schedule_name) == ("due", "default")
    assert line.execution_id == _rows(db)["due/default"].last_execution_id


def test_the_run_starts_only_after_the_poll_commits(sessions, monkeypatch):
    """F4: the execution and the advanced timer are one commit, and the run starts
    after it. A commit that fails leaves the schedule due and starts nothing."""
    db = sessions()
    _schedule(db, "due")
    before = _rows(db)["due/default"].next_run_at
    started: List[str] = []
    monkeypatch.setattr(start_mod, "start_in_background", lambda f, e, *a, **k: started.append(e))
    real = Session.commit

    def failing_commit(self: Session) -> None:
        raise RuntimeError("commit lost")

    monkeypatch.setattr(Session, "commit", failing_commit)
    with pytest.raises(RuntimeError, match="commit lost"):
        PipelineScheduler(pipeline_runner_factory=lambda: None)._poll_and_trigger()
    monkeypatch.setattr(Session, "commit", real)

    assert started == []
    assert _rows(db)["due/default"].next_run_at == before
    assert db.query(Execution).count() == 0

    seen: List[str] = []

    def check(factory: Any, execution_id: str, *_: Any, **__: Any) -> None:
        other = sessions()
        try:
            row = other.query(PipelineSchedule).one()
            execution = other.query(Execution).one()
            seen.append(f"{row.last_execution_id == execution_id}:{execution.state}")
        finally:
            other.close()

    monkeypatch.setattr(start_mod, "start_in_background", check)
    PipelineScheduler(pipeline_runner_factory=lambda: None)._poll_and_trigger()
    assert seen == ["True:pending"]


def test_a_new_tick_fires_while_the_previous_run_is_still_active(sessions, sync_threads):
    """Overlap is allowed: an execution still running does not hold the next tick back."""
    db = sessions()
    _schedule(db, "p", cron="* * * * *")
    ran: List[Dict[str, Any]] = []
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, ran))
    scheduler._poll_and_trigger()
    first = _rows(db)["p/default"].last_execution_id
    ExecutionManager(db).update_execution_state(first, "running")
    db.query(PipelineSchedule).update({"next_run_at": _now() - timedelta(seconds=1)})
    db.commit()

    scheduler._poll_and_trigger()

    second = _rows(db)["p/default"].last_execution_id
    assert second != first
    db.expire_all()
    assert {e.execution_id: e.state for e in db.query(Execution)} == {
        first: "running",
        second: "pending",
    }
    assert len(ran) == 2


def test_a_failed_dispatch_marks_the_execution_failed(sessions, sync_threads):
    db = sessions()
    _schedule(db, "due")
    closed: List[bool] = []

    class _Failing(_Runner):
        def __init__(self) -> None:
            super().__init__(sessions, [])
            real_close = self.execution_manager.db.close
            self.execution_manager.db.close = lambda: closed.append(True) or real_close()

        def run_pipeline_jobs(self, **kwargs: Any) -> None:
            raise RuntimeError("source unreachable")

    PipelineScheduler(pipeline_runner_factory=_Failing)._poll_and_trigger()

    db.expire_all()
    execution = db.query(Execution).one()
    assert execution.state == "failed"
    assert execution.error_message == "source unreachable"
    assert closed  # the dispatch thread's own session is closed


def test_dispatch_thread_swallows_errors_while_recording_the_failure(sync_threads):
    """A database that is down for the failure record and the close must not raise
    out of the daemon thread (the scheduler would not see it anyway)."""

    def broken(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("db down")

    runner = SimpleNamespace(
        run_pipeline_jobs=broken,
        execution_manager=SimpleNamespace(
            end_execution=broken, db=SimpleNamespace(close=broken, rollback=broken)
        ),
    )

    start_mod.start_in_background(lambda: runner, "sched-x", "p", {})  # must not raise


def test_a_runner_that_cannot_be_built_fails_the_execution(sessions, sync_threads, monkeypatch):
    db = sessions()
    ExecutionManager(db).create_execution(execution_id="sched-y", pipeline_name="p")
    monkeypatch.setattr("reflowfy.reflow_manager.database.SessionLocal", sessions)

    def boom() -> Any:
        raise RuntimeError("no database")

    start_mod.start_in_background(boom, "sched-y", "p", {})

    db.expire_all()
    execution = db.query(Execution).one()
    assert (execution.state, execution.error_message) == ("failed", "no database")


# ----- lifecycle ------------------------------------------------------------------


def _counting_poll(monkeypatch, fail_first: bool = False) -> Dict[str, Any]:
    state: Dict[str, Any] = {"n": 0, "event": threading.Event()}

    def poll(self):
        state["n"] += 1
        state["event"].set()
        if fail_first and state["n"] == 1:
            raise RuntimeError("transient")

    monkeypatch.setattr(PipelineScheduler, "_poll_and_trigger", poll)
    monkeypatch.setattr(PipelineScheduler, "sync", lambda self: None)  # no database here
    return state


def _wait_for(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate() and time.monotonic() < deadline:
        time.sleep(0.005)
    assert predicate()


def test_start_and_stop_are_idempotent(monkeypatch, caplog):
    polls = _counting_poll(monkeypatch)
    scheduler = PipelineScheduler(lambda: None, poll_interval=3600)

    scheduler.stop()  # never started: no-op
    scheduler.start()
    thread = scheduler._thread
    with caplog.at_level(logging.WARNING, logger=ps_mod.__name__):
        scheduler.start()
    assert scheduler._thread is thread  # no second thread
    assert any("already running" in r.getMessage() for r in caplog.records)
    assert polls["event"].wait(5)

    scheduler.stop()
    assert scheduler._thread is None and not scheduler._running
    assert not thread.is_alive()  # the long poll wait was interrupted, not waited out
    scheduler.stop()
    assert polls["n"] == 1


def test_a_poll_exception_does_not_kill_the_loop(monkeypatch, caplog):
    polls = _counting_poll(monkeypatch, fail_first=True)
    scheduler = PipelineScheduler(lambda: None, poll_interval=0)

    with caplog.at_level(logging.ERROR, logger=ps_mod.__name__):
        scheduler.start()
        try:
            _wait_for(lambda: polls["n"] >= 3)
        finally:
            scheduler.stop()

    assert any(r.getMessage() == "Pipeline Scheduler error" for r in caplog.records)


def test_launched_it_is_found_until_it_is_stopped(monkeypatch, sessions):
    _counting_poll(monkeypatch)

    def factory() -> None:
        return None

    scheduler = PipelineScheduler(factory, poll_interval=3600)
    periodic.launch(scheduler)
    try:
        assert periodic.running(PipelineScheduler) is scheduler
        assert scheduler._running and scheduler.pipeline_runner_factory is factory
    finally:
        periodic.stop_all()

    assert periodic.running(PipelineScheduler) is None
    assert not scheduler._running
    periodic.stop_all()  # nothing to stop: no-op


def test_the_code_is_read_before_the_first_poll(monkeypatch, sessions):
    """A schedule the new version no longer declares ran once more as it started."""
    with sessions() as db:
        _schedule(db, "due", "removed")
    due_at_first_poll: List[List[str]] = []
    polled = threading.Event()

    def poll(self: PipelineScheduler) -> None:
        with sessions() as db:
            rows = _rows(db)
            due_at_first_poll.append([n for n, r in rows.items() if r.enabled == "true"])
        polled.set()

    monkeypatch.setattr(PipelineScheduler, "_poll_and_trigger", poll)
    scheduler = PipelineScheduler(lambda: None)
    scheduler.start()
    try:
        assert polled.wait(10)
    finally:
        scheduler.stop()
    assert "due/removed" not in due_at_first_poll[0]


def test_a_database_away_at_startup_does_not_end_the_schedules(monkeypatch, sessions, caplog):
    """The code is read again at the next poll, and nothing old runs before it is."""
    from sqlalchemy.exc import OperationalError

    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    did: List[str] = []
    polled = threading.Event()

    def sync(self: PipelineScheduler, db: Any) -> None:
        did.append("sync")
        if len(did) < 3:
            raise OperationalError("SELECT 1", {}, Exception("the database is starting"))

    def poll(self: PipelineScheduler) -> None:
        did.append("poll")
        polled.set()

    monkeypatch.setattr(PipelineScheduler, "sync_schedules_from_registry", sync)
    monkeypatch.setattr(PipelineScheduler, "_poll_and_trigger", poll)
    monkeypatch.setattr(PipelineScheduler, "interval_seconds", 0.01)
    scheduler = PipelineScheduler(lambda: None)
    scheduler.start()
    try:
        assert polled.wait(10)
    finally:
        scheduler.stop()
    assert did[:4] == ["sync", "sync", "sync", "poll"]
    assert "schedule_sync_failed" in [getattr(r, "event", "") for r in caplog.records]


def _with_schedules(name: str, *runs: Any) -> None:
    pipeline_registry.get(name).schedules = list(runs)


def test_one_schedule_the_database_refuses_leaves_the_others(sessions, caplog, monkeypatch):
    """It stopped every schedule of every pipeline. ``due`` ran an older version before."""
    # Other test files declare schedules too.
    two = [pipeline_registry.get(name) for name in ("due", "p")]
    monkeypatch.setattr(pipeline_registry, "list_all", lambda: two)
    with sessions() as db:
        _schedule(db, "due", "bad")
        _with_schedules(
            "due",
            ScheduledRun("bad", "0 9 * * *", {"since": datetime(2026, 1, 1)}),
            ScheduledRun("good", "0 9 * * *"),
        )
        _with_schedules("p", ScheduledRun("good", "0 9 * * *"))
        scheduler = PipelineScheduler(pipeline_runner_factory=lambda: None)
        assert scheduler.up_to_date
        scheduler.sync_schedules_from_registry(db)
        db.commit()
        rows = _rows(db)
        assert {k: r.enabled for k, r in rows.items()} == {
            "due/bad": "false",
            "due/good": "true",
            "p/good": "true",
        }
        assert not scheduler.up_to_date
        [refused] = [r for r in caplog.records if getattr(r, "event", "") == "schedule_refused"]
        assert (refused.pipeline_name, refused.schedule_name) == ("due", "bad")
        assert "2026" not in refused.getMessage()

        _with_schedules("due", ScheduledRun("bad", "0 9 * * *"))
        scheduler.sync_schedules_from_registry(db)
        db.commit()
        assert scheduler.up_to_date and _rows(db)["due/bad"].enabled == "true"


@pytest.mark.parametrize("synced", [False, True])
def test_health_names_a_scheduler_that_has_not_read_the_code(monkeypatch, synced):
    from reflowfy.reflow_manager import app as app_module

    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: None)
    scheduler._sync_first = not synced
    monkeypatch.setitem(periodic._running, PipelineScheduler, scheduler)
    monkeypatch.setattr(app_module, "_failed_components", ["DLQ Scheduler"])
    expected = ["DLQ Scheduler"] + ([] if synced else [scheduler.label])
    assert app_module._components_failing() == expected


def test_a_database_away_during_the_sync_is_no_refusal(sessions, monkeypatch):
    from sqlalchemy.exc import OperationalError

    _with_schedules("p", ScheduledRun("good", "0 9 * * *"))
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: None)

    def away(*_: Any) -> None:
        raise OperationalError("SELECT 1", {}, Exception("gone"))

    monkeypatch.setattr(scheduler, "_sync_schedule", away)
    with sessions() as db, pytest.raises(OperationalError):
        scheduler.sync_schedules_from_registry(db)
    assert scheduler.up_to_date  # nothing refused; the caller tries again


def test_one_due_run_the_database_refuses_leaves_the_others(sessions, sync_threads, monkeypatch):
    """Its insert broke the transaction of the poll: no schedule fired, at any poll."""
    from sqlalchemy import text

    real = ExecutionManager.create_execution

    def create(self: ExecutionManager, execution_id: str, **row: Any) -> Any:
        if execution_id.startswith("sched-bad"):
            self.db.execute(text("INSERT INTO executions (execution_id) VALUES (NULL)"))
        return real(self, execution_id=execution_id, **row)

    monkeypatch.setattr(ExecutionManager, "create_execution", create)
    with sessions() as db:
        _schedule(db, "due", "bad")
        _schedule(db, "due", "good")
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, []))
    scheduler._poll_and_trigger()
    with sessions() as db:
        [execution] = db.query(Execution).all()
        assert execution.execution_id.startswith("sched-good-")
        rows = _rows(db)
        assert rows["due/bad"].last_execution_id is None
        assert all(row.next_run_at > _now() for row in rows.values())


def test_the_longest_name_makes_an_id_that_fits_its_column(sessions, sync_threads):
    with sessions() as db:
        _schedule(db, "due", "n" * 255)
    PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, []))._poll_and_trigger()
    with sessions() as db:
        [execution] = db.query(Execution).all()
        assert len(execution.execution_id) <= 255


def test_a_schedules_name_makes_an_id_that_fits_a_url(sessions, sync_threads):
    with sessions() as db:
        _schedule(db, "due", "daily/eu #1")
    scheduler = PipelineScheduler(pipeline_runner_factory=lambda: _Runner(sessions, []))
    scheduler._poll_and_trigger()
    with sessions() as db:
        [execution] = db.query(Execution).all()
        assert execution.execution_id.startswith("sched-daily-eu-1-")
