"""Lifecycle hooks and chaining, against a real (SQLite) database."""

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pytest
from typing_extensions import Annotated, NotRequired
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.app as app_module
from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.execution_summary import ExecutionSummary
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.runtime_params import Param, RuntimeParams
from reflowfy.reflow_manager import lifecycle
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.store.idle import Retry
from reflowfy.store.models import Base, Execution, Job, RateLimitState
from reflowfy.sources.static import StaticSource


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


PIPE = "lifecycle_hooks_pipeline"


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class _Calls:
    def __init__(self) -> None:
        self.calls: List[Any] = []
        self.lock = threading.Lock()
        self.raise_error: Optional[BaseException] = None
        self.held: Optional[threading.Event] = None
        self.chain: Optional[Dict[str, Any]] = None


CALLS = _Calls()


class _HookPipeline(AbstractPipeline[RuntimeParams]):
    name = PIPE

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("not sent")

    def _record(self, kind: str, summary: ExecutionSummary, params: Any) -> None:
        with CALLS.lock:
            CALLS.calls.append((kind, summary, dict(params)))
        if CALLS.held is not None:
            CALLS.held.wait(30)
        if CALLS.raise_error is not None:
            raise CALLS.raise_error
        if CALLS.chain is not None:
            CALLS.chain["child"] = lifecycle.run_pipeline(PIPE, {"step": 2})

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: Any) -> None:
        self._record("complete", summary, runtime_params)

    def on_execution_failed(self, summary: ExecutionSummary, runtime_params: Any) -> None:
        self._record("failed", summary, runtime_params)

    def on_execution_cancelled(self, summary: ExecutionSummary, runtime_params: Any) -> None:
        self._record("cancelled", summary, runtime_params)


class _NoHooksPipeline(_HookPipeline):
    name = "lifecycle_no_hooks_pipeline"
    on_execution_complete = AbstractPipeline.on_execution_complete  # type: ignore[assignment]
    on_execution_failed = AbstractPipeline.on_execution_failed  # type: ignore[assignment]
    on_execution_cancelled = AbstractPipeline.on_execution_cancelled  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    CALLS.__init__()  # type: ignore[misc]
    pipelines = {PIPE: _HookPipeline(), _NoHooksPipeline.name: _NoHooksPipeline()}
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipelines.get(name))
    yield
    lifecycle.wait_for_hooks(timeout=10)


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(
        f"sqlite:///{tmp_path}/hooks.db",
        connect_args={"timeout": 30, "check_same_thread": False},
    )
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def db(engine) -> Session:
    session = sessionmaker(bind=engine)()
    yield session
    session.close()


def _execution(db: Session, state: str, eid: str = "e", pipeline: str = PIPE, **cols: Any) -> None:
    cols.setdefault("plan_complete", True)
    cols.setdefault("created_at", _now() - timedelta(seconds=10))
    db.add(
        Execution(
            execution_id=eid,
            pipeline_name=pipeline,
            state=state,
            runtime_params=cols.pop("runtime_params", {"day": "mon"}),
            **cols,
        )
    )
    db.commit()


def _job(db: Session, job_id: str, state: str, eid: str = "e", **cols: Any) -> None:
    db.add(Job(job_id=job_id, execution_id=eid, job_payload={}, state=state, **cols))
    db.commit()


def _row(db: Session, eid: str = "e") -> Execution:
    db.expire_all()
    return db.query(Execution).filter(Execution.execution_id == eid).one()


# ----- summary ---------------------------------------------------------------------------


def test_the_summary_counts_jobs_and_records(db) -> None:
    _execution(db, "failed", error_message="1 job failed", completed_at=_now())
    _job(
        db,
        "a",
        "completed",
        processed_records=8,
        stats={"records_input": 10, "records_skipped": 2, "retry_count": 1},
    )
    _job(db, "b", "completed", processed_records=0, stats={"records_input": 0, "skip_reason": "x"})
    _job(db, "c", "deduplicated", stats={"records_input": 5, "records_deduplicated": 5})
    _job(
        db, "d", "failed", processed_records=3, error_message="E" * 400, stats={"records_input": 3}
    )
    _job(db, "f", "failed", error_message="boom", stats="not a dict")
    _job(db, "g", "cancelled")

    summary = lifecycle.build_summary(db, _row(db))

    assert summary.state == "failed" and not summary.succeeded
    assert (summary.jobs_total, summary.jobs_completed, summary.jobs_failed) == (6, 2, 2)
    assert (summary.jobs_deduplicated, summary.jobs_cancelled, summary.jobs_skipped) == (1, 1, 1)
    assert (summary.records_in, summary.records_out) == (18, 8)  # a failed job sent nothing
    assert (summary.records_skipped, summary.records_deduplicated, summary.retries) == (2, 5, 1)
    assert summary.duration_seconds is not None and 9 <= summary.duration_seconds <= 12
    assert summary.error_message == "1 job failed"
    assert len(summary.first_errors) == 2
    assert {len(e) for e in summary.first_errors} == {300, 4}
    assert summary.to_dict()["first_errors"] == summary.first_errors


@pytest.mark.parametrize("no_data", [True, False])
def test_the_summary_says_whether_the_run_had_no_data(db, no_data) -> None:
    _execution(db, "completed", completed_at=_now(), no_data=no_data)

    summary = lifecycle.build_summary(db, _row(db))

    assert summary.no_data is no_data and summary.succeeded
    assert summary.to_dict()["no_data"] is no_data


# ----- firing ----------------------------------------------------------------------------


def test_the_hook_for_the_state_runs_once_with_the_summary_and_params(db, engine, caplog) -> None:
    caplog.set_level("INFO", logger="reflowfy")
    _execution(db, "completed", completed_at=_now())
    _job(db, "a", "completed", processed_records=1, stats={"records_input": 1})

    assert lifecycle.fire_execution_hooks(engine, "e") is True
    assert lifecycle.fire_execution_hooks(engine, "e") is False  # already fired

    [(kind, summary, params)] = CALLS.calls
    assert kind == "complete"
    assert summary.execution_id == "e" and summary.records_out == 1
    assert params == {"day": "mon"}
    row = _row(db)
    assert row.hooks_fired_at is not None and row.hook_error is None
    assert row.hooks_finished_at is not None
    assert row.state == "completed"
    assert "hook_fired" in [getattr(r, "event", None) for r in caplog.records]


def test_the_params_a_hook_gets_are_data_not_templates(db, engine) -> None:
    _execution(db, "completed", completed_at=_now(), runtime_params={"id": "{{ 6*7 }}"})
    assert lifecycle.fire_execution_hooks(engine, "e") is True
    [(_, _, params)] = CALLS.calls
    assert parameter_resolver.resolve({"q": params["id"]}, {}) == {"q": "{{ 6*7 }}"}


@pytest.mark.parametrize("state, kind", [("failed", "failed"), ("cancelled", "cancelled")])
def test_failed_and_cancelled_hooks(db, engine, state: str, kind: str) -> None:
    _execution(db, state)
    lifecycle.fire_execution_hooks(engine, "e")
    assert [c[0] for c in CALLS.calls] == [kind]


def test_exactly_once_under_two_concurrent_callers(db, engine) -> None:
    _execution(db, "completed")
    barrier = threading.Barrier(2)
    results: List[bool] = []

    def fire() -> None:
        barrier.wait()
        results.append(lifecycle.fire_execution_hooks(engine, "e"))

    threads = [threading.Thread(target=fire) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(results) == [False, True]
    assert len(CALLS.calls) == 1


def test_an_execution_still_running_or_unknown_fires_nothing(db, engine) -> None:
    _execution(db, "running")
    assert lifecycle.fire_execution_hooks(engine, "e") is False
    assert lifecycle.fire_execution_hooks(engine, "nope") is False
    assert _row(db).hooks_fired_at is None
    assert CALLS.calls == []


def test_a_pipeline_without_hooks_is_only_marked(db, engine) -> None:
    _execution(db, "completed", pipeline=_NoHooksPipeline.name)
    assert lifecycle.fire_execution_hooks(engine, "e") is True
    assert _row(db).hooks_fired_at is not None
    # An unregistered pipeline has no hooks either.
    _execution(db, "completed", eid="e2", pipeline="gone")
    assert lifecycle.fire_execution_hooks(engine, "e2") is True


def test_a_pipeline_object_without_apply_defaults_gets_the_stored_params(
    db, engine, monkeypatch
) -> None:
    """A registered object that is not an AbstractPipeline (no apply_defaults) still
    has its hook run, with the execution's params as stored."""
    seen: List[Any] = []

    class DuckPipeline:
        name = "duck"

        def on_execution_complete(self, summary: ExecutionSummary, params: Any) -> None:
            seen.append((summary.execution_id, params))

    monkeypatch.setattr(pipeline_registry, "get", lambda name: DuckPipeline())
    _execution(db, "completed", pipeline="duck", runtime_params={"raw": 1})
    assert lifecycle.fire_execution_hooks(engine, "e") is True
    assert seen == [("e", {"raw": 1})]


def test_a_failing_hook_is_stored_and_never_changes_the_state(db, engine, caplog) -> None:
    CALLS.raise_error = RuntimeError("warehouse down")
    _execution(db, "completed")

    assert lifecycle.fire_execution_hooks(engine, "e") is True

    row = _row(db)
    assert row.state == "completed"
    assert row.hook_error == "on_execution_complete raised RuntimeError: warehouse down"
    assert "hook_failed" in [getattr(r, "event", None) for r in caplog.records]


def test_a_hooks_error_is_kept_without_the_passwords_it_quotes(db, engine, caplog) -> None:
    CALLS.raise_error = RuntimeError("cannot connect to postgresql://app:hunter2@db:5432/x")
    _execution(db, "completed")

    lifecycle.fire_execution_hooks(engine, "e")

    stored = _row(db).hook_error or ""
    assert "hunter2" not in stored and "app:***@db" in stored
    (line,) = [r for r in caplog.records if getattr(r, "event", None) == "hook_failed"]
    assert "hunter2" not in line.getMessage()


def test_a_run_reopened_right_after_the_claim_fires_nothing(db, engine, monkeypatch) -> None:
    """/retry-failed between the claim and the hook: the run is going again."""
    _execution(db, "failed")
    claim = ExecutionManager.claim_hooks

    def claim_then_reopen(self, execution_id):
        claimed = claim(self, execution_id)
        assert self.reopen_execution(execution_id, Retry(1))
        return claimed

    monkeypatch.setattr(ExecutionManager, "claim_hooks", claim_then_reopen)
    assert lifecycle.fire_execution_hooks(engine, "e") is False
    row = _row(db)
    assert CALLS.calls == [] and (row.state, row.hooks_finished_at) == ("running", None)


def test_a_hook_that_calls_sys_exit_does_not_end_the_manager(db, engine) -> None:
    CALLS.raise_error = SystemExit(1)
    _execution(db, "failed")
    lifecycle.fire_execution_hooks(engine, "e")
    assert "SystemExit" in (_row(db).hook_error or "")


def test_a_hook_that_runs_too_long_is_reported(db, engine, monkeypatch) -> None:
    monkeypatch.setenv("HOOK_TIMEOUT_SECONDS", "0.05")
    held = CALLS.held = threading.Event()
    _execution(db, "completed")

    lifecycle.fire_execution_hooks(engine, "e")

    [hook] = [t for t in threading.enumerate() if t.name == "hook-e"]  # it was not waited out
    assert _row(db).hook_error == "on_execution_complete timed out after 0.05s"
    # It ends here: left asleep, it woke up in a later test and did what that one's hooks do.
    held.set()
    hook.join(10)
    assert not hook.is_alive()


# ----- every terminal transition fires them ------------------------------------------------


def test_installed_listener_fires_on_terminal_transitions_and_drops_the_bucket(db) -> None:
    lifecycle.install()
    lifecycle.install()  # idempotent
    _execution(db, "running")
    db.add(
        RateLimitState(
            pipeline_name=f"{PIPE}:e", tokens=1, max_tokens=1, refill_rate=1, last_update=_now()
        )
    )
    db.commit()

    ExecutionManager(db).end_execution("e", "completed")
    assert lifecycle.wait_for_hooks(timeout=10)

    assert [c[0] for c in CALLS.calls] == ["complete"]
    assert db.query(RateLimitState).count() == 0

    # Not terminal: nothing.
    ExecutionManager(db).update_execution_state("e", "paused")
    assert lifecycle.wait_for_hooks(timeout=10)
    assert len(CALLS.calls) == 1


def test_cancel_fires_after_the_jobs_are_cancelled(db) -> None:
    lifecycle.install()
    _execution(db, "running")
    _job(db, "a", "pending")
    _job(db, "b", "completed", stats={"records_input": 1})

    result = ReflowManager(db, execution_mode="local").cancel_execution("e")
    assert result is not None and result.cancelled_jobs == 1
    assert lifecycle.wait_for_hooks(timeout=10)

    [(kind, summary, _)] = CALLS.calls
    assert kind == "cancelled" and summary.jobs_cancelled == 1


def test_retry_failed_reopens_the_hooks(db, engine) -> None:
    _execution(db, "failed")
    lifecycle.fire_execution_hooks(engine, "e")
    ExecutionManager(db).finish_hooks("e", "x")
    ExecutionManager(db).reopen_execution("e", Retry(1))
    row = _row(db)
    assert row.hooks_fired_at is None and row.hook_error is None
    assert row.hooks_finished_at is None


def test_a_listener_that_raises_does_not_break_the_transition(db, caplog) -> None:
    from reflowfy.reflow_manager.execution import add_terminal_listener, remove_terminal_listener

    def broken(bind: Any, eid: str, state: str) -> None:
        raise RuntimeError("listener bug")

    add_terminal_listener(broken)
    try:
        _execution(db, "running")
        assert ExecutionManager(db).end_execution("e", "failed") is not None
    finally:
        remove_terminal_listener(broken)
        remove_terminal_listener(broken)  # no-op the second time
    assert "Terminal-state listener failed" in caplog.text


def test_terminal_work_never_raises(monkeypatch, caplog) -> None:
    def boom(*args: Any) -> None:
        raise RuntimeError("db down")

    monkeypatch.setattr(lifecycle, "_drop_rate_bucket", boom)
    monkeypatch.setattr(lifecycle, "fire_execution_hooks", boom)
    lifecycle.run_terminal_work(None, "e")
    assert "Could not delete the rate-limit bucket" in caplog.text
    assert "Lifecycle hooks could not be fired" in caplog.text


def test_wait_for_hooks_times_out(monkeypatch) -> None:
    release = threading.Event()
    monkeypatch.setattr(lifecycle, "run_terminal_work", lambda bind, eid: release.wait(5))
    lifecycle.on_terminal(None, "e", "completed")
    assert lifecycle.wait_for_hooks(timeout=0.05) is False
    release.set()
    assert lifecycle.wait_for_hooks() is True


# ----- chaining -------------------------------------------------------------------------------


def test_run_pipeline_from_a_hook_records_the_parent(db, engine, monkeypatch) -> None:
    driven: List[Any] = []
    started = threading.Event()

    def drive(*args: Any) -> None:
        driven.append(args)
        started.set()

    monkeypatch.setattr(lifecycle, "_drive_child", drive)
    CALLS.chain = {}
    _execution(db, "completed")

    lifecycle.fire_execution_hooks(engine, "e")

    child_id = CALLS.chain["child"]
    child = _row(db, child_id)
    assert child.parent_execution_id == "e"
    assert child.state == "pending" and child.runtime_params == {"step": 2}
    # The child is started in its own thread: wait for it rather than poll for a fixed
    # second, which a loaded machine (coverage, a busy CI runner) overran.
    assert started.wait(timeout=30)
    assert driven[0][1:] == (child_id, PIPE, {"step": 2}, None)


def test_a_chained_run_is_one_deeper_than_its_parent(engine, monkeypatch) -> None:
    """It used to be recorded at depth 0, so nothing bounded a hook that chains itself."""
    import reflowfy.reflow_manager.database as database

    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=engine))
    monkeypatch.setattr(lifecycle, "_drive_child", lambda *args: None)
    with Session(bind=engine) as db:
        _execution(db, "completed", eid="parent", depth=2)

    lifecycle.run_pipeline(PIPE, {}, parent_execution_id="parent", execution_id="child")

    with Session(bind=engine) as db:
        assert _row(db, "child").depth == 3
        assert _row(db, "child").triggered_by == "run_pipeline"


def test_a_chained_run_is_a_run_of_its_own_that_a_stopping_manager_hands_over(
    engine, monkeypatch
) -> None:
    """It ran on a plain non-daemon thread: stop_runs neither waited for it nor counted
    it, and a chained run still planning held the interpreter's exit up."""
    import reflowfy.reflow_manager.database as database
    import reflowfy.reflow_manager.start as start_mod

    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=engine))
    release = threading.Event()
    seen: List[threading.Thread] = []

    def drive(*_args: Any) -> None:
        seen.append(threading.current_thread())
        release.wait(5)

    monkeypatch.setattr(lifecycle, "_drive_child", drive)

    lifecycle.run_pipeline(PIPE, {}, execution_id="chained")

    deadline = time.monotonic() + 5
    while not seen and time.monotonic() < deadline:
        time.sleep(0.01)
    assert seen and seen[0].daemon and seen[0].name == "run-chained"
    assert seen[0] in start_mod._runs  # stop_runs waits for it and counts it
    release.set()
    assert start_mod.stop_runs(timeout=5) == 0


def test_a_chain_past_the_depth_limit_is_refused(engine, monkeypatch, caplog) -> None:
    import reflowfy.reflow_manager.database as database
    from reflowfy.core.pipeline_starts import PipelineStartError

    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=engine))
    monkeypatch.setattr(lifecycle, "_drive_child", lambda *args: None)
    monkeypatch.setenv("PIPELINE_START_MAX_DEPTH", "3")
    with Session(bind=engine) as db:
        _execution(db, "completed", eid="deep", depth=3)

    with pytest.raises(PipelineStartError, match=r"already 3 pipelines deep.*\(3\)"):
        lifecycle.run_pipeline(PIPE, {}, parent_execution_id="deep", execution_id="next")

    with Session(bind=engine) as db:
        assert db.query(Execution).filter(Execution.execution_id == "next").first() is None


def test_run_pipeline_rejects_unknown_pipelines_and_bad_params() -> None:
    with pytest.raises(ValueError, match="not found in registry"):
        lifecycle.run_pipeline("nope")

    class _Strict:
        def apply_defaults(self, params: Any) -> Any:
            return params

        def validate_parameters(self, params: Any) -> List[str]:
            return ["day is required"]

    pipeline_registry.get = lambda name: _Strict()  # type: ignore[method-assign]
    with pytest.raises(ValueError, match="Invalid parameters: day is required"):
        lifecycle.run_pipeline("strict")


class _ModeParams(RuntimeParams, total=False):
    mode: Annotated[NotRequired[str], Param("Mode", default="fast")]


class _TypedPipeline(AbstractPipeline[_ModeParams]):
    name = "lifecycle_typed_pipeline"

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("not sent")


def test_run_pipeline_refuses_an_undeclared_param_and_a_negative_rate(monkeypatch) -> None:
    target = _TypedPipeline()
    monkeypatch.setattr(pipeline_registry, "get", lambda name: target)
    with pytest.raises(ValueError, match=r"not declared by .*'mdoe' \(did you mean 'mode'"):
        lifecycle.run_pipeline(target.name, {"mdoe": "slow"})
    with pytest.raises(ValueError, match="rate_limit must be >= 0"):
        lifecycle.run_pipeline(target.name, {"mode": "slow"}, rate_limit=-5)


def test_run_pipeline_outside_a_hook_uses_the_manager_database(engine, monkeypatch) -> None:
    import reflowfy.reflow_manager.database as database

    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=engine))
    driven: List[Any] = []
    monkeypatch.setattr(lifecycle, "_drive_child", lambda *args: driven.append(args))

    eid = lifecycle.run_pipeline(
        PIPE,
        {"x": 1},
        parent_execution_id="p",
        rate_limit=5,
        execution_id="c1",
    )

    assert eid == "c1"
    with Session(bind=engine) as db:
        row = db.query(Execution).one()
        assert (row.parent_execution_id, row.rate_limit) == ("p", 5)


def test_drive_child_runs_the_plan_and_fails_the_execution_on_error(db, engine, monkeypatch):
    import reflowfy.reflow_manager.factory as factory

    _execution(db, "pending")
    seen: List[Any] = []

    class _Manager:
        def run_pipeline_jobs(self, **kwargs: Any) -> None:
            seen.append(kwargs)

    monkeypatch.setattr(factory, "make_manager", lambda db, mode=None: _Manager())
    lifecycle._drive_child(engine, "e", PIPE, {"a": 1}, "local")
    assert seen == [
        {
            "execution_id": "e",
            "pipeline_name": PIPE,
            "runtime_params": {"a": 1},
        }
    ]

    class _Broken:
        def run_pipeline_jobs(self, **kwargs: Any) -> None:
            raise RuntimeError("plan blew up")

    monkeypatch.setattr(factory, "make_manager", lambda db, mode=None: _Broken())
    lifecycle._drive_child(engine, "e", PIPE, {}, None)
    row = _row(db)
    assert row.state == "failed" and row.error_message == "plan blew up"


def test_drive_child_survives_a_failure_to_mark_failed(engine, monkeypatch, caplog):
    import reflowfy.reflow_manager.factory as factory

    def broken_manager(db: Any, mode: Any = None) -> Any:
        raise RuntimeError("no kafka config")

    monkeypatch.setattr(factory, "make_manager", broken_manager)
    monkeypatch.setattr(
        ExecutionManager,
        "end_execution",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("db down")),
    )
    lifecycle._drive_child(engine, "e", PIPE, {}, None)
    assert "Failed to mark execution as failed" in caplog.text


def test_make_manager_reads_the_environment(db, monkeypatch) -> None:
    from reflowfy.reflow_manager.factory import make_manager

    monkeypatch.setenv("EXECUTION_MODE", "distributed")
    assert make_manager(db, mode="local").dispatcher.mode == "local"
    assert make_manager(db).dispatcher.mode == "distributed"


# ----- service wiring ---------------------------------------------------------------------------


def test_execution_stats_report_the_hooks(db) -> None:
    _execution(db, "failed", rate_limit=30.0, parent_execution_id="p")
    _job(db, "a", "pending", next_attempt_at=_now() + timedelta(minutes=1))
    ExecutionManager(db).claim_hooks("e")
    ExecutionManager(db).finish_hooks("e", "on_execution_failed raised ValueError: bad")

    stats = ReflowManager(db, execution_mode="local").get_execution_stats("e")

    assert stats is not None
    assert stats["hooks"]["error"] == "on_execution_failed raised ValueError: bad"
    assert stats["hooks"]["fired_at"] is not None
    assert (stats["rate_limit"], stats["parent_execution_id"]) == (30.0, "p")
    assert stats["jobs_retry_scheduled"] == 1
    as_dict = _row(db).to_dict()
    assert as_dict["hook_error"]


async def test_startup_installs_the_hooks(monkeypatch, caplog) -> None:
    from reflowfy.reflow_manager.execution import _terminal_listeners

    # The removed MAX_JOBS_PER_MINUTE setting is not read, and not warned about.
    monkeypatch.setenv("MAX_JOBS_PER_MINUTE", "6000")
    monkeypatch.setattr(app_module, "init_db", lambda: None)
    monkeypatch.setattr(app_module.process, "start", lambda service: None)
    monkeypatch.setattr(
        "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", lambda: None
    )

    async def no_recovery() -> None:
        return None

    monkeypatch.setattr(app_module, "_recover_interrupted_executions", no_recovery)
    monkeypatch.setattr(app_module, "_BACKGROUND_TASKS", [])

    await app_module._startup()

    assert lifecycle.on_terminal in _terminal_listeners
    assert "MAX_JOBS_PER_MINUTE" not in caplog.text


async def test_shutdown_waits_for_hooks_in_flight(monkeypatch, caplog) -> None:
    monkeypatch.setattr(lifecycle, "wait_for_hooks", lambda timeout=None: False)
    await app_module._shutdown()
    assert "lifecycle hooks still running" in caplog.text


# ----- lost hooks (F3) ----------------------------------------------------------------


def test_the_sweep_fires_hooks_a_dead_manager_never_claimed(db, engine, caplog) -> None:
    """The manager died between the terminal commit and the claim."""
    caplog.set_level("INFO", logger="reflowfy")
    _execution(db, "completed", completed_at=_now() - timedelta(minutes=5))
    _execution(db, "completed", eid="fresh", completed_at=_now())  # its own thread's job
    _execution(db, "completed", eid="old", completed_at=_now() - timedelta(days=3))
    _execution(db, "running", eid="open")

    assert lifecycle.sweep_lost_hooks(engine) == (1, 0)

    assert [(kind, summary.execution_id) for kind, summary, _ in CALLS.calls] == [("complete", "e")]
    assert _row(db).hooks_finished_at is not None
    assert _row(db, "fresh").hooks_fired_at is None
    assert _row(db, "old").hooks_fired_at is None  # outside the window
    assert "hook_recovered" in [getattr(r, "event", None) for r in caplog.records]
    assert lifecycle.sweep_lost_hooks(engine) == (0, 0)  # never twice


def test_the_sweep_reports_a_hook_cut_short_and_does_not_rerun_it(db, engine, caplog) -> None:
    """The manager died while the hook ran: claimed, never finished."""
    long_ago = _now() - timedelta(minutes=10)
    _execution(db, "completed", completed_at=long_ago, hooks_fired_at=long_ago)
    _execution(db, "completed", eid="running_hook", completed_at=_now(), hooks_fired_at=_now())
    _execution(
        db,
        "failed",
        eid="done",
        completed_at=long_ago,
        hooks_fired_at=long_ago,
        hooks_finished_at=long_ago,
    )

    assert lifecycle.sweep_lost_hooks(engine) == (0, 1)

    assert CALLS.calls == []
    row = _row(db)
    assert row.hook_error == lifecycle.LOST_HOOK_ERROR and row.hooks_finished_at is not None
    assert _row(db, "running_hook").hooks_finished_at is None  # may still be running
    assert _row(db, "done").hook_error is None
    assert "hook_lost" in [getattr(r, "event", None) for r in caplog.records]
    assert lifecycle.sweep_lost_hooks(engine) == (0, 0)


def test_a_failing_recovery_does_not_stop_the_sweep(db, engine, monkeypatch, caplog) -> None:
    for eid in ("a", "b"):
        _execution(db, "completed", eid=eid, completed_at=_now() - timedelta(minutes=5))
    real = lifecycle.fire_execution_hooks

    def flaky(bind: Any, execution_id: str) -> bool:
        if execution_id == "a":
            raise RuntimeError("db hiccup")
        return real(bind, execution_id)

    monkeypatch.setattr(lifecycle, "fire_execution_hooks", flaky)
    assert lifecycle.sweep_lost_hooks(engine) == (1, 0)
    assert "hook_failed" in [getattr(r, "event", None) for r in caplog.records]


def test_the_hook_sweeper_runs_on_its_interval(engine, monkeypatch) -> None:
    ticks: List[Any] = []
    done = threading.Event()

    def sweep(bind: Any, now: Any = None) -> Any:
        ticks.append(bind)
        done.set()
        return (0, 0)

    monkeypatch.setattr(lifecycle, "sweep_lost_hooks", sweep)
    sweeper = lifecycle.HookSweeper(engine)
    sweeper.start()
    try:
        assert done.wait(5)
        assert sweeper.interval_seconds == lifecycle.HOOK_SWEEP_INTERVAL_SECONDS
    finally:
        sweeper.stop()
    sweeper.stop()  # idempotent
    assert ticks == [engine]
