"""ReflowManager service lifecycle in app.py: `_startup`, `_recover_interrupted_executions`,
`_resume_execution_sync` and `_shutdown`, on a real SQLite database.

What recovery must get right after a manager restart: resume what was dispatching, fail a
plan whose planner is gone (a plan cannot be continued), and leave alone a plan whose
planner is still alive (another pod, mid-rollout).
"""

import asyncio
import socket
import threading
import time
from unittest.mock import Mock
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.app as app_module
import reflowfy.reflow_manager.drive_loop as loop_mod
import reflowfy.reflow_manager.start as start_module
from reflowfy.reflow_manager import periodic
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.store.models import Base, Execution, Job
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner

HOST = socket.gethostname()


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(
        f"sqlite:///{tmp_path}/startup.db",
        connect_args={"timeout": 30, "check_same_thread": False},
    )
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def factory(engine, monkeypatch):
    f = sessionmaker(bind=engine)
    monkeypatch.setattr(app_module, "SessionLocal", f)
    monkeypatch.setenv("EXECUTION_MODE", "local")
    return f


@pytest.fixture
def db(factory) -> Session:
    session = factory()
    yield session
    session.close()


@pytest.fixture
def registry(monkeypatch):
    """Every pipeline name resolves (recovery fails executions whose pipeline is gone)."""
    from reflowfy.core.registry import pipeline_registry

    monkeypatch.setattr(pipeline_registry, "get", lambda name: SimpleNamespace(rate_limit=None))


def _execution(db: Session, eid: str, state: str, **cols: Any) -> None:
    db.add(Execution(execution_id=eid, pipeline_name="p", state=state, **cols))
    db.commit()


def _row(db: Session, eid: str) -> Execution:
    db.expire_all()
    return db.query(Execution).filter(Execution.execution_id == eid).one()


# ----- _startup ---------------------------------------------------------------------


@pytest.fixture
def startup_spies(monkeypatch, factory) -> Dict[str, Any]:
    """Replace every side effect of `_startup` with a recorder."""
    from reflowfy.core import pipeline_discovery

    calls: Dict[str, Any] = {"order": []}

    def record(name: str, result: Any = None):
        def fn(*args: Any, **kwargs: Any) -> Any:
            calls["order"].append(name)
            calls.setdefault(name + "_args", args)
            return result

        return fn

    async def recover() -> None:
        calls["order"].append("recover")

    monkeypatch.setattr(app_module, "_db_ready", False)
    monkeypatch.setattr(app_module.process, "start", record("logging"))
    monkeypatch.setattr(app_module, "init_db", record("init_db"))
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", record("discover"))
    monkeypatch.setattr(app_module, "_recover_interrupted_executions", recover)
    monkeypatch.setattr(app_module, "_failed_components", [])
    monkeypatch.setattr(AnalyticsSettings, "from_env", lambda: AnalyticsSettings(enabled=True))

    def launch(task: periodic.PeriodicTask) -> None:
        calls["order"].append(task.label)
        calls[task.label] = task

    monkeypatch.setattr(periodic, "launch", launch)
    return calls


async def test_startup_migrates_loads_recovers_then_starts_the_schedulers(startup_spies):
    await app_module._startup()

    assert startup_spies["order"] == [
        "logging",
        "init_db",
        "discover",
        "recover",
        "DLQ Scheduler",
        "Pipeline Scheduler",
        "Pipeline Start Poller",
        "Analytics Sync",  # before the sweeper: its first sweep holds what is not copied
        "Content Dedup Sweeper",
        "Hook Sweeper",
        "Dispatch Supervisor",
    ]
    assert app_module._db_ready is True  # /health turns healthy only after init_db
    # schedulers build runners on fresh sessions
    for name in ("DLQ Scheduler", "Pipeline Scheduler", "Pipeline Start Poller"):
        task = startup_spies[name]
        assert task.pipeline_runner_factory is app_module._pipeline_runner_factory


async def test_startup_survives_a_scheduler_that_fails_to_start(startup_spies, monkeypatch):
    def boom(*args: Any) -> Any:
        raise RuntimeError("no thread for you")

    monkeypatch.setattr(app_module.dlq_scheduler, "DLQScheduler", boom)
    monkeypatch.setattr(app_module.pipeline_scheduler, "PipelineScheduler", boom)

    await app_module._startup()

    # the rest still started
    assert startup_spies["order"][-5:] == [
        "Pipeline Start Poller",
        "Analytics Sync",
        "Content Dedup Sweeper",
        "Hook Sweeper",
        "Dispatch Supervisor",
    ]
    assert app_module._failed_components == ["DLQ Scheduler", "Pipeline Scheduler"]
    assert app_module._db_ready is True


async def test_startup_fails_loudly_when_the_database_never_comes_up(startup_spies, monkeypatch):
    def no_db(*args: Any) -> None:
        raise RuntimeError("database unreachable")

    monkeypatch.setattr(app_module, "init_db", no_db)

    with pytest.raises(RuntimeError, match="database unreachable"):
        await app_module._startup()
    assert app_module._db_ready is False
    assert "recover" not in startup_spies["order"]


async def test_a_bad_park_time_stops_the_manager_before_it_recovers_runs(
    startup_spies, monkeypatch
):
    """A run in local mode parks its jobs in the manager."""
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "30s")
    with pytest.raises(ValueError, match="RECORD_RATE_PARK_SECONDS"):
        await app_module._startup()
    assert "recover" not in startup_spies["order"]


def test_pipeline_runner_factory_builds_on_a_fresh_session(factory):
    runner = app_module._pipeline_runner_factory()
    assert isinstance(runner, PipelineRunner)


# ----- _recover_interrupted_executions ----------------------------------------------


async def test_recovery_frees_own_host_leases_and_schedules_interrupted_runs(db, monkeypatch):
    resumed: List[str] = []
    monkeypatch.setattr(app_module, "_resume_execution_sync", resumed.append)
    stamp = _now()
    _execution(
        db,
        "running",
        "running",
        plan_complete=True,
        driver_id=f"{HOST}:123:abcd",
        driver_heartbeat_at=stamp,
    )
    _execution(
        db,
        "unplanned",
        "pending",
        plan_complete=False,
        driver_id="other-host:9:ffff",
        driver_heartbeat_at=stamp,
    )
    _execution(db, "planned-pending", "pending", plan_complete=True)
    _execution(db, "done", "completed", plan_complete=True)
    _execution(db, "paused", "paused", plan_complete=True)

    await app_module._recover_interrupted_executions()
    await asyncio.sleep(0)  # let the executor threads start
    deadline = time.monotonic() + 5
    while len(resumed) < 2 and time.monotonic() < deadline:
        await asyncio.sleep(0.01)

    assert sorted(resumed) == ["running", "unplanned"]
    # this host's dead loop gave its lease up; another host's lease is its own business
    assert _row(db, "running").driver_id is None
    assert _row(db, "unplanned").driver_id == "other-host:9:ffff"


async def test_recovery_resumes_each_run_on_a_daemon_thread_of_its_own(db, monkeypatch):
    """Not the loop's default executor: the interpreter joins its threads at exit, so a
    stop waited for every recovered run to end."""
    threads: List[threading.Thread] = []
    monkeypatch.setattr(
        app_module,
        "_resume_execution_sync",
        lambda _eid: threads.append(threading.current_thread()),
    )
    _execution(db, "running", "running", plan_complete=True)

    await app_module._recover_interrupted_executions()
    deadline = time.monotonic() + 5
    while not threads and time.monotonic() < deadline:
        await asyncio.sleep(0.01)

    assert [(t.daemon, t.name) for t in threads] == [(True, "run-running")]


async def test_recovery_with_nothing_interrupted(db, monkeypatch):
    resumed: List[str] = []
    monkeypatch.setattr(app_module, "_resume_execution_sync", resumed.append)
    _execution(db, "done", "completed", plan_complete=True)

    await app_module._recover_interrupted_executions()

    assert resumed == []


# ----- _resume_execution_sync (what recovery runs per execution) ---------------------


def test_resume_drives_a_running_execution_with_pending_jobs(db, registry, monkeypatch):
    driven: List[Any] = []
    monkeypatch.setattr(
        PipelineRunner, "_drive_execution", lambda self, *a: driven.append(a) or (0, 0, 0)
    )
    _execution(db, "e", "running", plan_complete=True, rate_limit=30)
    db.add(Job(job_id="j1", execution_id="e", job_payload={}, state="pending", batch_number=1))
    db.add(Job(job_id="j2", execution_id="e", job_payload={}, state="running", batch_number=1))
    db.commit()

    app_module._resume_execution_sync("e")

    assert driven == [("e", "p", 30)]  # with the persisted /run rate_limit
    db.expire_all()
    # A running job is put back by the drive loop, once it holds the lease: until then the
    # loop that runs the job may still be alive.
    assert db.query(Job).filter(Job.job_id == "j2").one().state == "running"


def test_resume_settles_an_execution_whose_jobs_all_finished(db, registry, monkeypatch):
    monkeypatch.setattr(
        PipelineRunner, "_drive_execution", lambda *a: pytest.fail("nothing to dispatch")
    )
    _execution(db, "e", "running", plan_complete=True, total_jobs=1)
    db.add(Job(job_id="j1", execution_id="e", job_payload={}, state="completed", batch_number=1))
    db.commit()

    app_module._resume_execution_sync("e")

    assert _row(db, "e").state == "completed"


def test_resume_fails_an_execution_whose_pipeline_is_gone(db, monkeypatch):
    from reflowfy.core.registry import pipeline_registry

    monkeypatch.setattr(pipeline_registry, "get", lambda name: None)
    _execution(db, "e", "running", plan_complete=True)

    app_module._resume_execution_sync("e")

    execution = _row(db, "e")
    assert execution.state == "failed" and "not found in registry" in execution.error_message


def test_resume_fails_a_plan_whose_planner_is_gone(db, registry, monkeypatch):
    """Planning lease stale and the execution older than one lease: the planner died."""
    monkeypatch.setattr(loop_mod, "DRIVER_RETRY_SECONDS", 0.01)  # it looks twice
    old = _now() - timedelta(seconds=loop_mod.DRIVER_LEASE_SECONDS * 3)
    _execution(
        db,
        "e",
        "pending",
        plan_complete=False,
        created_at=old,
        driver_id="plan:dead-pod:1:aaaa",
        driver_heartbeat_at=old,
    )
    db.add(Job(job_id="j1", execution_id="e", job_payload={}, state="pending", batch_number=1))
    db.commit()

    app_module._resume_execution_sync("e")

    execution = _row(db, "e")
    assert execution.state == "failed"
    assert "stopped while planning" in execution.error_message
    assert "1 of its jobs" in execution.error_message
    assert execution.driver_id is None  # the recovery lease was released
    db.expire_all()
    assert db.query(Job).one().state == "cancelled"  # the fragment was never dispatched


def test_resume_leaves_a_plan_with_a_live_planner_alone(db, registry, monkeypatch):
    """A fresh planning lease means a planner (another pod) is still at work: recovery
    waits instead of failing the execution or dispatching its partial plan."""

    waits: List[float] = []

    def wait(seconds: float) -> bool:
        waits.append(seconds)
        raise RuntimeError("stop waiting")  # end the wait loop after its first round

    monkeypatch.setattr(loop_mod.STOPPING, "wait", wait)
    monkeypatch.setattr(
        PipelineRunner, "_drive_execution", lambda *a: pytest.fail("partial plan dispatched")
    )
    old = _now() - timedelta(seconds=loop_mod.DRIVER_LEASE_SECONDS * 3)
    _execution(
        db,
        "e",
        "pending",
        plan_complete=False,
        created_at=old,
        driver_id="plan:live-pod:1:bbbb",
        driver_heartbeat_at=_now(),
    )

    app_module._resume_execution_sync("e")  # logs the interruption, does not raise or fail it

    assert waits == [loop_mod.DRIVER_RETRY_SECONDS]  # it was waiting on the lease
    execution = _row(db, "e")
    assert execution.state == "pending" and execution.error_message is None
    assert execution.driver_id == "plan:live-pod:1:bbbb"  # lease untouched


def test_resume_of_an_unknown_execution_is_a_no_op(db, registry):
    app_module._resume_execution_sync("nope")  # must not raise
    assert db.query(Execution).count() == 0


def test_resume_swallows_and_logs_errors(factory, monkeypatch, caplog):
    def broken(db: Session, mode: Any = None) -> Any:
        raise RuntimeError("cannot build manager")

    monkeypatch.setattr(app_module, "make_manager", broken)
    app_module._resume_execution_sync("e")  # a recovery thread must not crash
    assert "Failed to resume execution" in caplog.text


@pytest.mark.parametrize("mode", ["local", "distributed", None])
def test_resume_keeps_the_mode_the_run_was_planned_for(db, monkeypatch, mode):
    """A mode=local run resumed by a distributed manager went on over Kafka."""
    asked: List[Any] = []
    runner = SimpleNamespace(resume_execution=lambda eid: None)
    monkeypatch.setattr(
        app_module,
        "make_manager",
        lambda session, mode=None: asked.append(mode) or SimpleNamespace(pipeline_runner=runner),
    )
    _execution(db, "e", "running", plan_complete=True, mode=mode)

    app_module._resume_execution_sync("e")

    assert asked == [mode]


def _broken_resume(monkeypatch, exc: Exception) -> None:
    def resume(self: Any, execution_id: str) -> None:
        raise exc

    monkeypatch.setattr(PipelineRunner, "resume_execution", resume)


def test_a_resume_that_raises_ends_the_run_failed(db, monkeypatch):
    """It was logged only: the run stayed `running` with nothing driving it."""
    _broken_resume(monkeypatch, KeyError("tenant"))
    _execution(db, "e", "running", plan_complete=True)
    db.add(Job(job_id="j1", execution_id="e", job_payload={}, state="pending", batch_number=1))
    db.commit()

    app_module._resume_execution_sync("e")

    execution = _row(db, "e")
    assert (execution.state, execution.error_message) == ("failed", "'tenant'")
    assert execution.driver_id is None
    # Failed with it, not left pending: /retry-failed runs it.
    assert db.query(Job).one().state == "failed"


def test_a_resume_that_raises_leaves_a_run_another_loop_drives(db, monkeypatch):
    _broken_resume(monkeypatch, KeyError("tenant"))
    _execution(db, "e", "running", plan_complete=True, driver_id="live", driver_heartbeat_at=_now())

    app_module._resume_execution_sync("e")

    execution = _row(db, "e")
    assert (execution.state, execution.driver_id) == ("running", "live")


def test_a_resume_the_database_broke_leaves_the_run_for_the_next_recovery(db, monkeypatch):
    from sqlalchemy.exc import OperationalError

    _broken_resume(monkeypatch, OperationalError("SELECT 1", {}, Exception("gone")))
    _execution(db, "e", "running", plan_complete=True)

    app_module._resume_execution_sync("e")

    assert _row(db, "e").state == "running"


# ----- _shutdown --------------------------------------------------------------------


def _tasks_that_only_say_they_stopped(monkeypatch: Any, order: List[str]) -> None:
    """Every task of the manager as if launched, none with a thread."""
    monkeypatch.setattr(AnalyticsSettings, "from_env", lambda: AnalyticsSettings(enabled=True))
    monkeypatch.setattr(periodic, "_running", {})
    for _, build in app_module._BACKGROUND_TASKS:
        task = build()
        assert task is not None
        monkeypatch.setattr(task, "stop", lambda name=task.label: order.append(name))
        periodic._running[type(task)] = task


async def test_shutdown_hands_the_runs_over_once_nothing_starts_one(monkeypatch):
    import reflowfy.observability.tracing as tracing_mod
    import reflowfy.reflow_manager.start as start_mod

    order: List[str] = []
    _tasks_that_only_say_they_stopped(monkeypatch, order)
    monkeypatch.setattr(start_mod, "stop_runs", lambda timeout: order.append(f"runs {timeout}"))
    monkeypatch.setattr(
        app_module.lifecycle, "wait_for_hooks", lambda timeout: order.append("hooks done") or True
    )
    monkeypatch.setattr(tracing_mod, "shutdown_tracing", lambda: order.append("spans"))
    monkeypatch.setenv("RUN_STOP_TIMEOUT_SECONDS", "7")

    await app_module._shutdown()

    # every scheduler that starts a run is stopped before the runs are handed over; the
    # history sync after the runs and hooks that may still finish rows, and the spans of
    # all of them last
    assert order == [
        "Dispatch Supervisor",
        "Hook Sweeper",
        "Content Dedup Sweeper",
        "Pipeline Start Poller",
        "Pipeline Scheduler",
        "DLQ Scheduler",
        "runs 7.0",
        "hooks done",
        "Analytics Sync",
        "spans",
    ]


async def test_shutdown_really_stops_running_tasks(monkeypatch):
    monkeypatch.setattr(periodic.PeriodicTask, "_run_loop", lambda self: None)
    monkeypatch.setattr(app_module.supervisor.Supervisor, "_run_loop", lambda self: None)
    monkeypatch.setattr(app_module.pipeline_scheduler.PipelineScheduler, "sync", lambda self: None)
    monkeypatch.setattr(app_module, "_failed_components", [])
    for name, build in app_module._BACKGROUND_TASKS:
        app_module._start_component(name, build)
    tasks = list(periodic._running.values())
    assert [t.label for t in tasks] == [
        name for name, _ in app_module._BACKGROUND_TASKS if name != "Analytics Sync"  # it is off
    ]
    assert app_module._failed_components == [] and all(t._running for t in tasks)

    await app_module._shutdown()

    assert periodic._running == {} and not any(t._running for t in tasks)


def test_no_read_with_a_database_session_runs_on_the_event_loop() -> None:
    """A plain ``def`` runs in a thread. An ``async def`` that waits for Postgres holds the
    whole manager meanwhile: the stats that every reader polls did, and on a busy manager
    the Kafka check of ``/system/health`` timed out between them (Kafka shown as down)."""
    import inspect

    from fastapi.dependencies.models import Dependant
    from fastapi.routing import APIRoute

    from reflowfy.reflow_manager.database import get_db

    def needs_a_session(dependant: Dependant) -> bool:
        return any(d.call is get_db or needs_a_session(d) for d in dependant.dependencies)

    reads = [
        route
        for route in app_module.app.routes
        if isinstance(route, APIRoute)
        and ("GET" in (route.methods or set()) or route.path == "/dlq/schedule")
        and needs_a_session(route.dependant)
    ]
    assert "/executions/{execution_id}/stats" in {route.path for route in reads}
    assert [r.path for r in reads if inspect.iscoroutinefunction(r.endpoint)] == []


@pytest.mark.parametrize("marking_works", [True, False])
def test_a_run_that_cannot_be_resumed_ends_failed(db, registry, monkeypatch, caplog, marking_works):
    """It stayed ``running`` with no loop behind it."""
    _execution(db, "e", "running", plan_complete=True)
    monkeypatch.setattr(PipelineRunner, "resume_execution", Mock(side_effect=KeyError("bug")))
    if not marking_works:
        monkeypatch.setattr(start_module, "fail_run", Mock(side_effect=RuntimeError("no")))
    app_module._resume_execution_sync("e")
    execution = _row(db, "e")
    if marking_works:
        assert execution.state == "failed" and execution.driver_id is None
        assert "bug" in (execution.error_message or "")
    else:
        assert "execution_mark_failed_error" in [getattr(r, "event", "") for r in caplog.records]
