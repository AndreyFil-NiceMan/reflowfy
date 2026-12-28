"""DLQScheduler: the "run this pipeline later with these params" queue.

Polling picks up due pending jobs only, groups them per pipeline and runs each group
through ``start.stage_execution`` (in the poll's transaction) and, once that commits,
``start.start_in_background`` (both faked here). A run that cannot be started reschedules its jobs with exponential backoff and
archives them once ``max_retries`` is reached. The on-demand ``process_*_immediately``
paths behind ``/dlq/.../dispatch`` share that failure handling. All on SQLite.
"""

import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from manager_fakes import with_real_savepoints
import reflowfy.reflow_manager.dlq_scheduler as dlq_mod
import reflowfy.reflow_manager.pipeline_scheduler as ps_mod
import reflowfy.reflow_manager.start as start_mod
from reflowfy.reflow_manager import periodic
from reflowfy.observability import metrics
from reflowfy.reflow_manager.dlq_scheduler import DLQScheduler
from reflowfy.store.models import Base, DLQJob, DLQJobArchive


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


@pytest.fixture
def sessions(monkeypatch) -> Callable[[], Session]:
    engine = create_engine(
        "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
    )
    with_real_savepoints(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(dlq_mod, "SessionLocal", factory)
    yield factory
    engine.dispose()


@pytest.fixture
def db(sessions) -> Session:
    session = sessions()
    yield session
    session.close()


def _dlq(
    db: Session,
    pipeline: str = "p",
    *,
    due: bool = True,
    status: str = "pending",
    retry_count: int = 0,
    max_retries: int = 5,
    controls: Optional[Dict[str, Any]] = None,
    **payload: Any,
) -> int:
    job = DLQJob(
        job_payload=payload,
        pipeline_name=pipeline,
        scheduled_at=_now() + (timedelta(minutes=-1) if due else timedelta(hours=1)),
        delay_minutes=60,
        status=status,
        retry_count=retry_count,
        max_retries=max_retries,
        **(controls or {}),
    )
    db.add(job)
    db.commit()
    return job.id


def _job(db: Session, job_id: int) -> Optional[DLQJob]:
    db.expire_all()
    return db.query(DLQJob).filter(DLQJob.id == job_id).first()


class _Fake:
    """Stands in for ``stage_execution`` / ``start_in_background`` in this module.

    ``calls`` gets one entry per staged run; ``error`` (or ``fail_if(params)``) makes
    staging raise; ``started`` lists the execution ids started after the commit."""

    def __init__(self) -> None:
        self.calls: List[Dict[str, Any]] = []
        self.triggers: List[str] = []
        self.controls: List[Dict[str, Any]] = []
        self.error: Optional[Exception] = None
        self.fail_if: Optional[Callable[[Dict[str, Any]], bool]] = None
        self.started: List[str] = []
        self.on_start: Optional[Callable[[str], None]] = None

    def stage(
        self,
        db: Session,
        execution_id: str,
        pipeline_name: str,
        params: Dict[str, Any],
        *,
        triggered_by: str,
        **controls: Any,
    ):
        self.controls.append(controls)
        self.calls.append(
            {"pipeline": pipeline_name, "params": params, "execution_id": execution_id}
        )
        self.triggers.append(triggered_by)
        if self.error:
            raise self.error
        if self.fail_if and self.fail_if(params):
            raise RuntimeError(f"failed for {params}")
        return start_mod.StagedRun(execution_id, pipeline_name, params)

    def start(self, factory: Any, execution_id: str, pipeline_name: str, params: Any, **_: Any):
        if self.on_start:
            self.on_start(execution_id)
        self.started.append(execution_id)


_FAKE = _Fake()


@pytest.fixture(autouse=True)
def _fake_start(monkeypatch) -> _Fake:
    global _FAKE
    _FAKE = _Fake()
    monkeypatch.setattr(dlq_mod, "stage_execution", lambda *a, **k: _FAKE.stage(*a, **k))
    monkeypatch.setattr(start_mod, "start_in_background", lambda *a, **k: _FAKE.start(*a, **k))
    return _FAKE


def _scheduler(calls: List[Dict[str, Any]], error: Optional[Exception] = None) -> DLQScheduler:
    _FAKE.calls = calls
    _FAKE.error = error
    return DLQScheduler(pipeline_runner_factory=lambda: None)


# ----- _poll_and_process ----------------------------------------------------------


def test_poll_runs_only_due_pending_jobs_grouped_by_pipeline(db):
    a1 = _dlq(db, "a", ids=[1])
    a2 = _dlq(db, "a", ids=[1])
    later = _dlq(db, "a", due=False, ids=[9])
    done = _dlq(db, "a", status="completed", ids=[8])
    b1 = _dlq(db, "b", region="eu")
    calls: List[Dict[str, Any]] = []

    _scheduler(calls)._poll_and_process()

    assert metrics.dlq_depth._value.get() == 4  # pending jobs at poll time, due or not
    by_pipeline = {c["pipeline"]: c for c in calls}
    assert sorted(by_pipeline) == ["a", "b"]  # one execution per pipeline
    assert _FAKE.triggers == ["dlq", "dlq"]  # each run says the DLQ started it
    assert by_pipeline["a"]["params"] == {"ids": [1], "_dlq_source": True, "_dlq_job_ids": [a1, a2]}
    assert by_pipeline["b"]["params"] == {"region": "eu", "_dlq_source": True, "_dlq_job_ids": [b1]}
    for job_id, pipeline in ((a1, "a"), (a2, "a"), (b1, "b")):
        job = _job(db, job_id)
        assert job.status == "completed"
        assert job.processed_at is not None
        assert job.execution_id == by_pipeline[pipeline]["execution_id"]
        assert job.execution_id.startswith("dlq-")
    assert _job(db, later).status == "pending"
    assert _job(db, done).execution_id is None  # an already-processed job is left alone


def test_poll_with_nothing_due_runs_nothing(db):
    _dlq(db, due=False)
    calls: List[Dict[str, Any]] = []

    _scheduler(calls)._poll_and_process()

    assert calls == []
    assert metrics.dlq_depth._value.get() == 1


def test_every_due_job_runs_with_its_own_params(db):
    _dlq(db, "a", slice_id=1)
    _dlq(db, "a", slice_id=2)
    calls: List[Dict[str, Any]] = []

    _scheduler(calls)._poll_and_process()

    assert sorted(c["params"]["slice_id"] for c in calls) == [1, 2]


@pytest.mark.parametrize("manual", [False, True])
def test_due_jobs_share_a_run_only_with_the_same_limits(db, manual):
    """The reason does not split them: a run has every distinct one of its jobs'."""
    limits = {"rate_limit": 5.0, "record_rate_limit": 60.0}
    ids = [
        _dlq(db, k=1, controls={**limits, "reason": "audit"}),
        _dlq(db, k=1, controls={**limits, "reason": "outage"}),
        _dlq(db, k=1, controls={**limits, "reason": "audit"}),
        _dlq(db, k=1, controls=limits),
        _dlq(db, k=1, controls={**limits, "record_rate_limit": 30.0}),
        _dlq(db, k=1, controls={**limits, "rate_limit": 0.0}),
        _dlq(db, k=1),  # the pipeline's own limits, which are not "no limit"
    ]
    scheduler = _scheduler([])

    if manual:
        assert scheduler.process_pipeline_immediately(db, "p")[0] == len(ids)
    else:
        scheduler._poll_and_process()

    assert _FAKE.controls == [
        {**limits, "reason": "audit; outage"},
        {"rate_limit": 5.0, "record_rate_limit": 30.0, "reason": None},
        {"rate_limit": 0.0, "record_rate_limit": 60.0, "reason": None},
        {"rate_limit": None, "record_rate_limit": None, "reason": None},
    ]
    runs = [_job(db, i).execution_id for i in ids]
    assert len(set(runs[:4])) == 1 and len(set(runs)) == 4


def test_a_failed_run_reschedules_with_backoff(db):
    job_id = _dlq(db)
    calls: List[Dict[str, Any]] = []
    before = _now()

    _scheduler(calls, RuntimeError("pipeline exploded"))._poll_and_process()

    job = _job(db, job_id)
    assert (job.status, job.retry_count, job.error_message) == ("pending", 1, "pipeline exploded")
    assert before + timedelta(minutes=5) <= job.scheduled_at <= _now() + timedelta(minutes=5)
    assert job.execution_id is None and job.processed_at is None
    assert db.query(DLQJobArchive).count() == 0


def test_jobs_of_a_pipeline_that_is_gone_are_retried_not_lost(db, monkeypatch):
    monkeypatch.setattr(dlq_mod, "stage_execution", start_mod.stage_execution)
    job_id = _dlq(db)

    _scheduler([])._poll_and_process()

    job = _job(db, job_id)
    assert (job.status, job.retry_count) == ("pending", 1)
    assert "not found in registry" in job.error_message


def test_backoff_doubles_from_five_minutes():
    scheduler = _scheduler([])
    assert [scheduler._calculate_backoff(n) for n in range(1, 6)] == [5, 10, 20, 40, 80]


def test_a_job_is_retried_then_archived_after_max_retries(db):
    controls = {"rate_limit": 5.0, "record_rate_limit": 60.0, "reason": "audit"}
    job_id = _dlq(db, max_retries=3, controls=controls, ids=[7])
    created_at = _job(db, job_id).created_at
    calls: List[Dict[str, Any]] = []
    scheduler = _scheduler(calls, RuntimeError("still broken"))

    for attempt in (1, 2):
        scheduler._poll_and_process()
        job = _job(db, job_id)
        assert (job.status, job.retry_count) == ("pending", attempt)
        job.scheduled_at = _now() - timedelta(seconds=1)  # let the backoff elapse
        db.commit()

    scheduler._poll_and_process()

    assert len(calls) == 3
    assert _job(db, job_id) is None  # moved out of the live queue
    archived = db.query(DLQJobArchive).one()
    assert archived.id == job_id
    assert (archived.pipeline_name, archived.job_payload) == ("p", {"ids": [7]})
    assert (archived.retry_count, archived.max_retries) == (3, 3)
    assert archived.error_message == "still broken"
    assert archived.created_at == created_at
    assert archived.archived_at is not None
    assert {k: archived.to_dict()[k] for k in controls} == controls


def test_a_poll_error_rolls_back_and_propagates(db, monkeypatch, caplog):
    job_id = _dlq(db)
    scheduler = _scheduler([])

    def crash(session, pipeline_name, jobs, trigger):
        for job in jobs:
            job.status = "completed"
        session.flush()
        raise RuntimeError("db went away")

    monkeypatch.setattr(scheduler, "_stage_groups", crash)

    with pytest.raises(RuntimeError, match="db went away"):
        scheduler._poll_and_process()

    assert _job(db, job_id).status == "pending"  # rolled back
    assert _FAKE.started == []
    assert not any(r.levelno == logging.ERROR for r in caplog.records)  # the loop logs it


@pytest.mark.parametrize(
    "module, kind, event",
    [
        (dlq_mod, DLQScheduler, "dlq_poll_error"),
        (ps_mod, ps_mod.PipelineScheduler, "scheduler_poll_error"),
    ],
)
def test_a_failed_poll_is_one_error_line(monkeypatch, caplog, module, kind, event):
    scheduler = kind(lambda: None, poll_interval=0)

    class _Down:
        def query(self, *_: Any) -> Any:
            scheduler._running = False  # one poll
            raise RuntimeError("db went away")

        def rollback(self) -> None: ...

        def close(self) -> None: ...

    monkeypatch.setattr(module, "SessionLocal", _Down)
    monkeypatch.setattr(module, "database_now", lambda db: None)
    scheduler._running = True

    scheduler._run_loop()

    (line,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert line.event == event and line.exc_info


# ----- process_job_immediately ----------------------------------------------------


def test_process_job_immediately_runs_one_job(db):
    job_id = _dlq(db, due=False, ids=[3])  # on demand: not due yet
    _dlq(db, due=False)
    calls: List[Dict[str, Any]] = []

    execution_id = _scheduler(calls).process_job_immediately(db, job_id)

    assert execution_id and execution_id.startswith("dlq-")
    assert calls == [
        {
            "pipeline": "p",
            "execution_id": execution_id,
            "params": {"ids": [3], "_dlq_source": True, "_dlq_job_ids": [job_id]},
        }
    ]
    job = _job(db, job_id)
    assert (job.status, job.execution_id) == ("completed", execution_id)
    assert job.processed_at is not None


def test_process_job_immediately_for_an_unknown_job_returns_none(db):
    calls: List[Dict[str, Any]] = []
    assert _scheduler(calls).process_job_immediately(db, 404) is None
    assert calls == []


@pytest.mark.parametrize("status", ["cancelled", "completed"])
def test_process_job_immediately_refuses_a_job_that_is_not_pending(db, status):
    job_id = _dlq(db, status=status)
    calls: List[Dict[str, Any]] = []

    with pytest.raises(ValueError, match=f"not pending \\(status: {status}\\)"):
        _scheduler(calls).process_job_immediately(db, job_id)

    assert calls == []
    assert _job(db, job_id).status == status


def test_process_job_immediately_failure_is_retried_and_re_raised(db):
    job_id = _dlq(db, due=False)

    with pytest.raises(RuntimeError, match="nope"):
        _scheduler([], RuntimeError("nope")).process_job_immediately(db, job_id)

    job = _job(db, job_id)
    assert (job.status, job.retry_count, job.error_message) == ("pending", 1, "nope")


def test_process_job_immediately_failure_on_the_last_retry_archives(db):
    job_id = _dlq(db, retry_count=4, max_retries=5)

    with pytest.raises(RuntimeError):
        _scheduler([], RuntimeError("nope")).process_job_immediately(db, job_id)

    assert _job(db, job_id) is None
    assert db.query(DLQJobArchive).one().retry_count == 5


# ----- process_pipeline_immediately -----------------------------------------------


def test_process_pipeline_immediately_runs_that_pipelines_pending_jobs(db):
    mine = [_dlq(db, "a", due=False, k=1), _dlq(db, "a", k=1)]
    finished = _dlq(db, "a", status="completed")
    other = _dlq(db, "b")
    calls: List[Dict[str, Any]] = []

    count, execution_ids = _scheduler(calls).process_pipeline_immediately(db, "a")

    assert count == 2
    assert len(execution_ids) == 1  # same params: one execution
    execution_id = execution_ids[0]
    assert [c["pipeline"] for c in calls] == ["a"]
    assert calls[0]["params"]["_dlq_job_ids"] == mine
    for job_id in mine:
        assert (_job(db, job_id).status, _job(db, job_id).execution_id) == (
            "completed",
            execution_id,
        )
    assert _job(db, finished).execution_id is None
    assert _job(db, other).status == "pending"


def test_process_pipeline_immediately_with_nothing_pending(db):
    _dlq(db, "a", status="completed")
    calls: List[Dict[str, Any]] = []
    assert _scheduler(calls).process_pipeline_immediately(db, "a") == (0, [])
    assert calls == []


def test_process_pipeline_immediately_runs_each_distinct_params_once(db):
    ids = [_dlq(db, "a", k=1), _dlq(db, "a", k=2), _dlq(db, "a", k=1)]
    calls: List[Dict[str, Any]] = []

    count, execution_ids = _scheduler(calls).process_pipeline_immediately(db, "a")

    assert count == 3 and len(execution_ids) == 2
    assert sorted(c["params"]["k"] for c in calls) == [1, 2]
    assert _job(db, ids[0]).execution_id == _job(db, ids[2]).execution_id == execution_ids[0]
    assert _job(db, ids[1]).execution_id == execution_ids[1]


def test_process_pipeline_immediately_a_failed_group_does_not_cost_the_others(db):
    ids = [_dlq(db, "a", k=1), _dlq(db, "a", k=2), _dlq(db, "a", k=3)]
    calls: List[Dict[str, Any]] = []

    scheduler = _scheduler(calls)
    _FAKE.fail_if = lambda params: params["k"] == 2
    count, execution_ids = scheduler.process_pipeline_immediately(db, "a")

    # The group after the failing one still ran, and is not charged a retry.
    assert sorted(c["params"]["k"] for c in calls) == [1, 2, 3]
    assert count == 2 and len(execution_ids) == 2
    assert [_job(db, i).status for i in ids] == ["completed", "pending", "completed"]
    assert (_job(db, ids[1]).retry_count, _job(db, ids[2]).retry_count) == (1, 0)


def test_process_pipeline_immediately_failure_retries_every_job(db):
    ids = [_dlq(db, "a"), _dlq(db, "a", retry_count=4, max_retries=5)]

    with pytest.raises(RuntimeError, match="down"):
        _scheduler([], RuntimeError("down")).process_pipeline_immediately(db, "a")

    first = _job(db, ids[0])
    assert (first.status, first.retry_count) == ("pending", 1)
    assert _job(db, ids[1]) is None  # that one was on its last retry
    assert db.query(DLQJobArchive).one().id == ids[1]


# ----- lifecycle ------------------------------------------------------------------


def _counting_poll(monkeypatch, fail_first: bool = False) -> Dict[str, Any]:
    state: Dict[str, Any] = {"n": 0, "event": threading.Event()}

    def poll(self):
        state["n"] += 1
        state["event"].set()
        if fail_first and state["n"] == 1:
            raise RuntimeError("transient")

    monkeypatch.setattr(DLQScheduler, "_poll_and_process", poll)
    return state


def test_start_and_stop_are_idempotent_and_stop_interrupts_the_wait(monkeypatch, caplog):
    polls = _counting_poll(monkeypatch)
    scheduler = DLQScheduler(lambda: None, poll_interval=3600)

    scheduler.stop()  # never started
    scheduler.start()
    thread = scheduler._thread
    with caplog.at_level(logging.WARNING, logger=dlq_mod.__name__):
        scheduler.start()
    assert scheduler._thread is thread
    assert any("already running" in r.getMessage() for r in caplog.records)
    assert polls["event"].wait(5)

    started = time.monotonic()
    scheduler.stop()
    assert time.monotonic() - started < 5  # did not sit out the 1 h poll interval
    assert not thread.is_alive()
    assert scheduler._thread is None and not scheduler._running
    scheduler.stop()
    assert polls["n"] == 1


def test_a_poll_exception_does_not_kill_the_loop(monkeypatch, caplog):
    polls = _counting_poll(monkeypatch, fail_first=True)
    scheduler = DLQScheduler(lambda: None, poll_interval=0)

    with caplog.at_level(logging.ERROR, logger=dlq_mod.__name__):
        scheduler.start()
        try:
            deadline = time.monotonic() + 5
            while polls["n"] < 3 and time.monotonic() < deadline:
                time.sleep(0.005)
        finally:
            scheduler.stop()

    assert polls["n"] >= 3
    assert any(r.getMessage() == "DLQ Scheduler error" for r in caplog.records)


def test_launched_it_is_found_until_it_is_stopped(monkeypatch):
    _counting_poll(monkeypatch)

    def factory() -> None:
        return None

    scheduler = DLQScheduler(factory, poll_interval=3600)
    periodic.launch(scheduler)
    try:
        assert periodic.running(DLQScheduler) is scheduler
        assert scheduler._running and scheduler.pipeline_runner_factory is factory
    finally:
        periodic.stop_all()

    assert periodic.running(DLQScheduler) is None
    assert not scheduler._running
    periodic.stop_all()  # nothing to stop: no-op


# ----- a run starts only after its DLQ job is committed (F4) -----------------------


def test_the_run_starts_after_the_dlq_job_is_committed(db, sessions):
    job_id = _dlq(db)
    seen: List[str] = []

    def check(execution_id: str) -> None:
        other = sessions()  # another connection sees only committed rows
        try:
            row = other.query(DLQJob).filter(DLQJob.id == job_id).one()
            seen.append(f"{row.status}:{row.execution_id == execution_id}")
        finally:
            other.close()

    _FAKE.on_start = check
    _scheduler([])._poll_and_process()

    assert seen == ["completed:True"]


def test_a_failed_commit_starts_nothing(db, monkeypatch):
    job_id = _dlq(db)
    real = Session.commit

    def failing_commit(self: Session) -> None:
        raise RuntimeError("commit lost")

    monkeypatch.setattr(Session, "commit", failing_commit)
    with pytest.raises(RuntimeError, match="commit lost"):
        _scheduler([])._poll_and_process()
    monkeypatch.setattr(Session, "commit", real)

    assert _FAKE.started == []  # the next poll still finds the job due, and nothing ran
    assert _job(db, job_id).status == "pending"


def test_a_run_is_logged_as_dispatched_only_once_it_is_committed(db, monkeypatch, caplog):
    _dlq(db)
    _dlq(db)

    def dispatched() -> List[Any]:
        return [r for r in caplog.records if getattr(r, "event", "") == "dlq_dispatched"]

    def lost(self: Session) -> None:
        raise RuntimeError("commit lost")

    caplog.set_level(logging.INFO, logger="reflowfy")
    with monkeypatch.context() as patched:
        patched.setattr(Session, "commit", lost)
        with pytest.raises(RuntimeError, match="commit lost"):
            _scheduler([])._poll_and_process()
    assert not dispatched()

    _scheduler([])._poll_and_process()
    (line,) = dispatched()
    assert (line.jobs_due, line.trigger, line.pipeline_name) == (2, "scheduler", "p")
    assert [line.execution_id] == _FAKE.started


def test_process_job_immediately_starts_after_commit(db, sessions):
    job_id = _dlq(db, due=False)
    seen: List[str] = []

    def check(execution_id: str) -> None:
        other = sessions()
        try:
            seen.append(other.query(DLQJob).filter(DLQJob.id == job_id).one().status)
        finally:
            other.close()

    _FAKE.on_start = check
    _scheduler([]).process_job_immediately(db, job_id)

    assert seen == ["completed"]


def test_stage_and_start_use_the_real_execution_row(db, sessions, monkeypatch):
    """Unfaked staging: the execution row is written in the poll's transaction."""
    from reflowfy.store.models import Execution

    monkeypatch.setattr(dlq_mod, "stage_execution", start_mod.stage_execution)
    monkeypatch.setattr(start_mod, "check_runnable", lambda name, params: None)
    controls = {"rate_limit": 5.0, "record_rate_limit": 60.0, "reason": "audit"}
    job_id = _dlq(db, x=1, controls=controls)

    _scheduler([])._poll_and_process()

    db.expire_all()
    execution = db.query(Execution).one()
    assert execution.execution_id == _job(db, job_id).execution_id
    assert (execution.state, execution.plan_complete) == ("pending", False)
    assert {k: execution.summary_dict()[k] for k in controls} == controls
    assert _FAKE.started == [execution.execution_id]


def test_a_run_the_database_refuses_does_not_undo_the_others(db, monkeypatch):
    """Staged without a savepoint, it broke the poll's transaction: no DLQ job ran, at
    any poll, for as long as that one was due."""
    from reflowfy.store.models import Execution

    monkeypatch.setattr(dlq_mod, "stage_execution", start_mod.stage_execution)
    monkeypatch.setattr(start_mod, "check_runnable", lambda name, params: None)
    create = start_mod.ExecutionManager.create_execution

    def create_execution(self: Any, pipeline_name: str, **row: Any) -> Any:
        name = None if pipeline_name == "refused" else pipeline_name  # a NOT NULL column
        return create(self, pipeline_name=name, **row)

    monkeypatch.setattr(start_mod.ExecutionManager, "create_execution", create_execution)
    good = _dlq(db, pipeline="good")
    refused = _dlq(db, pipeline="refused")
    late = _dlq(db, pipeline="late")

    _scheduler([])._poll_and_process()

    assert _job(db, good).status == _job(db, late).status == "completed"
    assert (_job(db, refused).status, _job(db, refused).retry_count) == ("pending", 1)
    assert {e.pipeline_name for e in db.query(Execution)} == {"good", "late"}
    assert len(_FAKE.started) == 2
