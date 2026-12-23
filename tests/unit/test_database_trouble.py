"""Runs survive a database that stalls, drops connections or runs out of them.

- a slow source holds no pooled connection while it enumerates;
- a pool timeout or a session broken by an earlier error is waited out, like any other
  database error, wherever a run would otherwise end;
- a run that does fail is recorded, and ``/retry-failed`` can bring it back;
- in local mode no second loop touches a job the first one is still running;
- token buckets are kept by the database's clock;
- what started a run is purged with it.
"""

import asyncio
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Iterator, List
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import DataError, OperationalError, PendingRollbackError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.orm import Session, sessionmaker

from reflowfy import AbstractPipeline, RuntimeParams, pipeline_registry
from reflowfy.reflow_manager import content_dedup_scheduler as sweep_mod
from reflowfy.reflow_manager import drive_loop as loop_mod
from reflowfy.reflow_manager import pipeline_runner as runner_mod
from reflowfy.reflow_manager import recovery as recovery_mod
from reflowfy.reflow_manager import start as start_mod
from reflowfy.reflow_manager import supervisor as sup
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.lease_keeper import LeaseKeeper, renew_every
from reflowfy.reflow_manager.local_dispatcher import LocalDispatcher
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner, _PlanLease
from reflowfy.reflow_manager.rate_limiter import RateLimiter
from reflowfy.sources.static import StaticSource
from reflowfy.store import token_bucket
from reflowfy.store.db_errors import next_backoff
from reflowfy.store.models import (
    Base,
    DLQJob,
    DLQJobArchive,
    Execution,
    Job,
    PipelineStart,
    RateLimitState,
)

POOL_TIMEOUT = PoolTimeout("QueuePool limit of size 5 overflow 5 reached")
BROKEN_SESSION = PendingRollbackError("Can't reconnect until invalid transaction is rolled back")
DISCONNECT = OperationalError("SELECT 1", {}, Exception("server closed the connection"))
TRANSIENT = [POOL_TIMEOUT, BROKEN_SESSION, DISCONNECT]


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch) -> None:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


@pytest.fixture(autouse=True)
def waits(monkeypatch) -> List[float]:
    """Every backoff asked for; none is slept."""
    asked: List[float] = []
    real_sleep = asyncio.sleep

    async def no_wait(seconds: float) -> None:
        asked.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr(loop_mod.asyncio, "sleep", no_wait)

    async def not_stopping(seconds: float) -> bool:
        await no_wait(seconds)
        return False

    monkeypatch.setattr(loop_mod, "_wait_unless_stopping", not_stopping)
    monkeypatch.setattr(recovery_mod, "time", SimpleNamespace(sleep=asked.append))
    monkeypatch.setattr(start_mod, "time", SimpleNamespace(sleep=asked.append))
    return asked


@pytest.fixture
def engine(tmp_path) -> Iterator[Any]:
    eng = create_engine(f"sqlite:///{tmp_path}/trouble.db", connect_args={"timeout": 30})
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def db(engine) -> Iterator[Session]:
    with sessionmaker(bind=engine)() as session:
        yield session


@pytest.fixture
def registry(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_registry, "get", lambda name: SimpleNamespace(rate_limit=None))


def _execution(db: Session, state: str = "running", **cols: Any) -> None:
    cols = {"plan_complete": True, **cols}
    db.add(Execution(execution_id="e", pipeline_name="p", state=state, **cols))
    db.commit()


def _jobs(db: Session, *states: str) -> None:
    for i, state in enumerate(states):
        db.add(
            Job(
                job_id=f"j{i}",
                execution_id="e",
                job_payload={"job_id": f"j{i}"},
                batch_number=1,
                state=state,
            )
        )
    db.commit()


def _states(db: Session) -> List[str]:
    db.expire_all()
    return [job.state for job in db.query(Job).order_by(Job.job_id)]


def _row(db: Session) -> Execution:
    db.expire_all()
    return db.query(Execution).one()


def _events(caplog) -> List[str]:
    return [getattr(record, "event", "") for record in caplog.records]


class _Worker:
    """A dispatcher whose jobs finish at once. ``fail_with`` ends the first send."""

    def __init__(self, db: Session, fail_with: Any = None) -> None:
        self.db = db
        self.fail_with = fail_with

    async def dispatch_jobs_batch(self, jobs, on_sent, **_kwargs) -> int:
        for payload in jobs:
            on_sent(payload)
            error, self.fail_with = self.fail_with, None
            if error is not None:
                raise error
            self.db.query(Job).filter(Job.job_id == payload["job_id"]).update(
                {"state": "completed"}
            )
            self.db.commit()
        return len(jobs)

    async def close(self) -> None:
        pass


class _LocalWorker(LocalDispatcher, _Worker):
    def __init__(self, db: Session) -> None:
        _Worker.__init__(self, db)

    dispatch_jobs_batch = _Worker.dispatch_jobs_batch
    close = _Worker.close


def _runner(db: Session, dispatcher: Any = None) -> PipelineRunner:
    return PipelineRunner(ExecutionManager(db), JobManager(db), dispatcher or _Worker(db))


def _failing_first(monkeypatch, target: Any, name: str, *errors: Exception) -> None:
    """``target.name`` raises ``errors`` on its first calls, then works."""
    real, left = getattr(target, name), list(errors)

    def flaky(*args: Any, **kwargs: Any) -> Any:
        if left:
            raise left.pop(0)
        return real(*args, **kwargs)

    monkeypatch.setattr(target, name, flaky)


def test_backoff_doubles_from_five_seconds_up_to_the_longest() -> None:
    assert [next_backoff(0), next_backoff(5), next_backoff(50), next_backoff(5, 7)] == [
        5,
        10,
        60,
        7,
    ]


# ----- a slow source holds no connection ---------------------------------------------


def test_no_transaction_is_open_while_the_plan_or_a_rate_hook_runs(db, monkeypatch) -> None:
    seen: List[bool] = []

    class _Slow(AbstractPipeline[RuntimeParams]):
        name = "database_trouble_slow_plan"

        def define_jobs(self, runtime_params: Any) -> Any:
            for i in range(3):
                seen.append(db.in_transaction())
                yield StaticSource([{"id": i}])

        def define_rate_limit(self, runtime_params: Any) -> Any:
            seen.append(db.in_transaction())
            return None

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            raise AssertionError("not reached")

    try:
        db.add(Execution(execution_id="e", pipeline_name=_Slow.name, state="pending"))
        db.commit()
        monkeypatch.setattr(PipelineRunner, "_drive_execution", lambda *a, **k: (0, 0, 0))
        _runner(db).run_pipeline_jobs("e", _Slow.name, {})
    finally:
        pipeline_registry.unregister(_Slow.name)

    assert seen == [False] * 4
    assert len(_states(db)) == 3


# ----- the dispatch loop waits the database out --------------------------------------


@pytest.mark.parametrize("error", TRANSIENT, ids=lambda e: type(e).__name__)
@pytest.mark.parametrize(
    "where", ["claim_driver", "changed_rate_limit", "heartbeat_snapshot", "store_job_counts"]
)
def test_a_healthy_run_outlives_a_database_error(db, monkeypatch, error, where) -> None:
    _execution(db)
    _jobs(db, "pending", "pending")
    _failing_first(monkeypatch, ExecutionManager, where, error)

    _runner(db)._drive_execution("e", "p", None)

    assert (_row(db).state, _states(db)) == ("completed", ["completed", "completed"])


@pytest.mark.parametrize("error", TRANSIENT, ids=lambda e: type(e).__name__)
def test_an_empty_plan_is_left_to_the_loop_when_the_database_fails(db, monkeypatch, error) -> None:
    _execution(db)
    _failing_first(monkeypatch, ExecutionManager, "update_execution_state", error)
    assert _runner(db)._finish_empty_plan("e", "p") is False


def test_a_rollback_that_fails_is_not_an_error(db) -> None:
    runner = _runner(db)
    runner.job_manager = Mock(db=Mock(rollback=Mock(side_effect=DISCONNECT)))
    runner._rollback()


@pytest.mark.parametrize("error", TRANSIENT, ids=lambda e: type(e).__name__)
def test_a_send_that_ends_in_a_database_error_leaves_its_jobs_pending(
    db, monkeypatch, caplog, error
) -> None:
    """Marking them used the broken session, whose error replaced the real one."""
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    _jobs(db, "pending", "pending")
    marked = Mock()
    monkeypatch.setattr(JobManager, "mark_jobs_dispatched", marked)
    runner = _runner(db, _Worker(db, fail_with=error))

    with caplog.at_level(logging.INFO), pytest.raises(type(error)) as raised:
        asyncio.run(runner._send_jobs("e", "p:e", None, "me", db.query(Job).all()))

    assert raised.value is error
    marked.assert_not_called()
    assert "sent_jobs_unmarked" in _events(caplog)


@pytest.mark.parametrize("marking_fails", [False, True])
def test_any_other_error_still_marks_what_was_sent(db, monkeypatch, caplog, marking_fails) -> None:
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    _jobs(db, "pending", "pending")
    if marking_fails:
        _failing_first(monkeypatch, JobManager, "mark_jobs_dispatched", DISCONNECT)
    runner = _runner(db, _Worker(db, fail_with=RuntimeError("broker bug")))

    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError, match="broker bug"):
        asyncio.run(runner._send_jobs("e", "p:e", None, "me", db.query(Job).all()))

    assert _states(db) == ["pending" if marking_fails else "dispatched", "pending"]
    assert ("mark_sent_error" in _events(caplog)) is marking_fails
    assert ("sent_jobs_unmarked" in _events(caplog)) is marking_fails


# ----- resuming ----------------------------------------------------------------------


@pytest.mark.parametrize("error", TRANSIENT, ids=lambda e: type(e).__name__)
def test_a_resume_waits_the_database_out(db, registry, monkeypatch, waits, caplog, error) -> None:
    _execution(db)
    _jobs(db, "pending")
    _failing_first(monkeypatch, ExecutionManager, "get_execution", error, error)

    _runner(db).resume_execution("e")

    assert _row(db).state == "completed"
    assert waits[:2] == [5, 10]
    assert _events(caplog).count("resume_db_error") == 2


def test_a_value_postgres_refuses_is_not_waited_out(db, registry, monkeypatch, waits) -> None:
    """The same statement is refused every time: the run was tried again for ever."""
    refused = DataError("UPDATE …", {}, Exception("value out of range"))
    _execution(db)
    _jobs(db, "pending")
    with monkeypatch.context() as patched:
        _failing_first(patched, ExecutionManager, "get_execution", refused)
        with pytest.raises(DataError):
            _runner(db).resume_execution("e")
    _failing_first(monkeypatch, PipelineRunner, "_drive_step", refused)
    with pytest.raises(DataError):
        asyncio.run(_runner(db)._drive_async("e", "p", None, "me"))
    assert waits == []


def test_a_resume_with_nothing_left_settles_on_the_counts_it_read(db, registry, monkeypatch):
    """It fell back to zero finished jobs, and failed a run whose jobs were all done."""
    _execution(db)
    _jobs(db, "completed", "deduplicated")
    _failing_first(monkeypatch, ExecutionManager, "store_job_counts", DISCONNECT)

    _runner(db).resume_execution("e")

    assert _row(db).state == "completed"


# ----- a run that fails --------------------------------------------------------------


def _drive_and_fail(db: Session, error: Exception) -> None:
    runner = Mock()
    runner.run_pipeline_jobs.side_effect = error
    start_mod.drive_execution(db, lambda _db: runner, "e", "p", {})


def test_a_failed_run_is_recorded_once_the_database_answers(db, monkeypatch, waits, caplog):
    _execution(db, plan_complete=False)
    _jobs(db, "pending")
    _failing_first(monkeypatch, ExecutionManager, "update_execution_state", *TRANSIENT)

    _drive_and_fail(db, ValueError("no such table"))

    row = _row(db)
    assert (row.state, row.error_message) == ("failed", "no such table")
    assert waits == [5, 10, 20]
    assert _events(caplog).count("execution_mark_failed_retry") == 3
    assert _states(db) == ["cancelled"]  # part of a plan: never run, never retried


def test_the_jobs_of_a_failed_run_can_be_retried(db, registry, caplog) -> None:
    _execution(db)
    _jobs(db, "completed", "pending", "dispatched", "running")

    _drive_and_fail(db, RuntimeError(""))  # an error with no text still says something

    row = _row(db)
    assert (row.state, row.error_message) == ("failed", "RuntimeError")
    assert _states(db) == ["completed", "failed", "failed", "running"]
    assert db.get(Job, "j1").error_message == "The run stopped: RuntimeError"
    assert "jobs_failed_with_run" in _events(caplog)

    # What POST /executions/{id}/retry-failed does.
    db.query(Job).filter(Job.job_id == "j3").update({"state": "completed"})
    db.commit()
    assert JobManager(db).requeue_failed("e") == 2
    assert ExecutionManager(db).reopen_execution("e") is not None
    _runner(db).resume_execution("e")
    assert (_row(db).state, set(_states(db))) == ("completed", {"completed"})


def test_a_run_that_failed_with_nothing_unstarted_is_just_failed(db, caplog) -> None:
    _execution(db)
    _jobs(db, "completed")
    _drive_and_fail(db, RuntimeError("late"))
    assert (_row(db).state, _states(db)) == ("failed", ["completed"])
    assert "jobs_failed_with_run" not in _events(caplog)


def test_the_jobs_of_a_run_that_already_ended_are_left_alone(db) -> None:
    _execution(db, state="cancelled")
    _jobs(db, "pending")
    assert JobManager(db).fail_unstarted_jobs("e", "late error") == 0
    assert _states(db) == ["pending"]


# ----- abandoned plans ---------------------------------------------------------------


@pytest.fixture
def plans(engine, monkeypatch) -> "sessionmaker[Session]":
    sessions = sessionmaker(engine)
    now, old = _now(), _now() - timedelta(seconds=sup.DRIVER_LEASE_SECONDS + 60)
    rows = {
        # name: (state, created, heartbeat, updated)
        "dead": ("running", old, old, old),
        "dead_no_lease": ("running", old, None, old),
        "dead_before_running": ("pending", old, old, old),
        "alive": ("running", old, now, old),
        "queued": ("pending", old, None, old),
        "new": ("running", now, None, now),
        "just_resumed": ("running", old, None, now),
        "paused": ("paused", old, old, old),
        "planning_here": ("running", old, old, old),
    }
    with sessions.begin() as db:
        for local, suffix in ((None, ""), (False, "_planned")):
            for key, (state, created, beat, updated) in rows.items():
                db.add(
                    Execution(
                        execution_id=key + suffix,
                        pipeline_name="p",
                        state=state,
                        plan_complete=bool(suffix),
                        distributed_plan=local,
                        created_at=created,
                        updated_at=updated,
                        driver_id="plan:other:1:x" if beat else None,
                        driver_heartbeat_at=beat,
                    )
                )
    monkeypatch.setattr(sup, "make_manager", lambda db: Mock(pipeline_runner=_runner(db)))
    monkeypatch.setattr(sup, "live_plans", {"planning_here"})
    return sessions


def test_only_plans_seen_abandoned_twice_are_failed(plans) -> None:
    dead = {"dead", "dead_no_lease", "dead_before_running"}
    first = sup._fail_plans(plans, set())
    assert first == dead
    with plans() as db:
        assert db.query(Execution).filter(Execution.state == "failed").count() == 0

    sup._fail_plans(plans, first)

    with plans() as db:
        failed = db.query(Execution).filter(Execution.state == "failed").all()
        assert {row.execution_id for row in failed} == dead
        assert all("stopped while planning" in row.error_message for row in failed)
    assert sup._fail_plans(plans, first) == set()


def test_a_plan_that_cannot_be_failed_is_tried_again(plans, monkeypatch, caplog) -> None:
    monkeypatch.setattr(sup, "make_manager", Mock(side_effect=POOL_TIMEOUT))
    assert "dead" in sup._fail_plans(plans, {"dead"})
    assert "plan_recovery_error" in _events(caplog)


def test_the_supervisor_counts_only_the_plans_it_failed(plans, monkeypatch) -> None:
    monkeypatch.setattr(PipelineRunner, "fail_abandoned_plan", lambda self, key: False)
    before = sup.dispatch_recoveries.labels(result="plan_failed")._value.get()
    sup._fail_plans(plans, {"dead"})
    assert sup.dispatch_recoveries.labels(result="plan_failed")._value.get() == before


async def test_local_mode_sweeps_plans_but_takes_no_loop_over(monkeypatch) -> None:
    monkeypatch.setenv("EXECUTION_MODE", "local")
    swept = Mock(side_effect=[{"x"}, asyncio.CancelledError])
    monkeypatch.setattr(sup, "_fail_plans", swept)
    monkeypatch.setattr(sup, "_candidates", lambda *_: pytest.fail("no takeover in local mode"))
    sessions = Mock()
    with pytest.raises(asyncio.CancelledError):
        await sup._watch(sessions)
    assert swept.call_args.args == (sessions, {"x"})  # what the first sweep saw


def _finish_plan(db: Session) -> None:
    db.query(Execution).update({"plan_complete": True})


def _cancel(db: Session) -> None:
    db.query(Execution).update({"state": "cancelled"})


@pytest.mark.parametrize("meanwhile", [_finish_plan, _cancel])
def test_a_plan_that_moved_on_as_it_was_claimed_is_left_alone(db, monkeypatch, meanwhile) -> None:
    _execution(db, plan_complete=False)
    real = ExecutionManager.claim_driver

    def claim(self, *args: Any) -> bool:
        meanwhile(db)
        return real(self, *args)

    monkeypatch.setattr(ExecutionManager, "claim_driver", claim)
    assert _runner(db).fail_abandoned_plan("e") is False
    row = _row(db)
    assert row.state != "failed" and row.driver_id is None


def test_a_run_cancelled_as_its_plan_is_failed_stays_cancelled(db, monkeypatch, caplog) -> None:
    _execution(db, plan_complete=False)
    monkeypatch.setattr(JobManager, "cancel_unstarted_jobs", lambda self, _: _cancel(db))
    assert _runner(db).fail_abandoned_plan("e") is False
    assert _row(db).state == "cancelled" and "plan_abandoned" not in caplog.text


def test_a_plan_lease_the_database_refused_is_claimed_by_the_next_beat(
    engine, db, monkeypatch, caplog
) -> None:
    """Unprotected, a live planner would look abandoned to the supervisor."""
    _execution(db, plan_complete=False)
    monkeypatch.setattr(runner_mod, "PLAN_HEARTBEAT_SECONDS", 0.01)
    _failing_first(monkeypatch, ExecutionManager, "claim_driver", POOL_TIMEOUT)
    lease = _PlanLease(engine, "e")
    lease.start()
    try:
        assert "plan_lease_error" in _events(caplog)
        assert "e" in runner_mod.live_plans
        deadline = time.monotonic() + 5
        while not lease._claimed and time.monotonic() < deadline:
            time.sleep(0.01)
        assert (_row(db).driver_id or "").startswith("plan:")
    finally:
        lease.stop()
    assert _row(db).driver_id is None and "e" not in runner_mod.live_plans


# ----- local mode: one loop at a time ------------------------------------------------


def test_the_lease_is_renewed_at_least_three_times_in_its_length() -> None:
    assert (renew_every(60), renew_every(6), renew_every(60, 5)) == (10, 2, 5)


def test_a_lease_keeper_renews_from_its_own_thread_and_starts_once(engine, db) -> None:
    old = _now() - timedelta(hours=1)
    _execution(db, driver_id="me", driver_heartbeat_at=old)
    keeper = LeaseKeeper(engine, "e", "me", interval=0.01)
    keeper.start()
    thread = keeper._thread
    keeper.start()
    assert keeper._thread is thread
    deadline = time.monotonic() + 5
    while _row(db).driver_heartbeat_at == old and time.monotonic() < deadline:
        time.sleep(0.01)
    keeper.stop()
    assert _row(db).driver_heartbeat_at > old
    assert thread is not None and not thread.is_alive()


def test_a_lease_keeper_that_never_started_stops(engine) -> None:
    LeaseKeeper(engine, "e", "me", interval=1).stop()


def test_a_resume_leaves_the_job_of_a_live_local_loop_alone(engine, db, registry, monkeypatch):
    """/pause then /resume while a job runs: the first loop never notices and goes on. The
    resume put its job back in the queue, and its records were sent twice."""
    _execution(db, driver_id="first", driver_heartbeat_at=_now(), distributed_plan=False)
    _jobs(db, "running", "pending")
    standing_by, seen = threading.Event(), []
    real_wait = PipelineRunner._wait_for_driver_lease

    async def wait(self, *args: Any) -> bool:
        standing_by.set()
        won = await real_wait(self, *args)
        with sessionmaker(engine)() as other:
            seen.append(_states(other))
        return won

    monkeypatch.setattr(PipelineRunner, "_wait_for_driver_lease", wait)

    def resume() -> None:
        with sessionmaker(engine)() as own:
            _runner(own, _LocalWorker(own)).resume_execution("e")

    second = threading.Thread(target=resume)
    second.start()
    assert standing_by.wait(5)
    time.sleep(0.05)
    assert _states(db) == ["running", "pending"]  # not requeued while the first loop lives

    db.query(Execution).update({"driver_id": None, "driver_heartbeat_at": None})
    db.commit()  # the first loop's process died with its job
    second.join(10)

    assert seen == [["running", "pending"]]
    assert (_row(db).state, _states(db)) == ("completed", ["completed", "completed"])


# ----- the database's clock ----------------------------------------------------------

T0 = datetime(2026, 12, 22, 12, 0, 0)


def _bucket(last_update: datetime, tokens: float = 0.0, rate: float = 10.0) -> RateLimitState:
    return RateLimitState(
        pipeline_name="k",
        tokens=tokens,
        max_tokens=max(1.0, rate),
        refill_rate=rate,
        last_update=last_update,
    )


@pytest.mark.parametrize(
    "ahead, tokens, at, stepped_back",
    [
        (-0.5, 5.0, T0, False),  # half a second passed
        (0.4, 0.0, T0 + timedelta(seconds=0.4), False),  # takers out of order: no new time
        (30.0, 0.0, T0, True),  # the clock was set back: start again from now
    ],
)
def test_accrue(ahead, tokens, at, stepped_back) -> None:
    row = _bucket(T0 + timedelta(seconds=ahead))
    assert token_bucket.accrue(row, T0) == (tokens, at, stepped_back)


def _postgres(**results: Any) -> MagicMock:
    session = MagicMock()
    session.get_bind.return_value.dialect.name = "postgresql"
    return session


def test_postgresql_tells_the_time_and_other_databases_do_not(db, monkeypatch) -> None:
    session = _postgres()
    session.execute.return_value.scalar_one.return_value = T0
    assert token_bucket.database_now(session) == T0
    assert "clock_timestamp()" in str(session.execute.call_args.args[0])
    assert RateLimiter(session)._now() == T0
    monkeypatch.setattr(token_bucket, "utc_now", lambda: T0)
    assert token_bucket.database_now(db) == T0


async def test_a_worker_takes_by_the_clock_that_came_with_the_row(monkeypatch) -> None:
    monkeypatch.setattr(token_bucket, "utc_now", lambda: T0 + timedelta(hours=1))
    session = _postgres()
    row = _bucket(T0 - timedelta(seconds=0.5))
    result = MagicMock()
    result.one_or_none.return_value = (row, T0)
    session.execute = AsyncMock(return_value=result)
    session.commit, session.rollback = AsyncMock(), AsyncMock()

    assert await token_bucket.take(session, "k", 100) == token_bucket.Grant(5, 10.0)
    assert (row.tokens, row.last_update) == (0.0, T0)
    assert "clock_timestamp()" in str(session.execute.call_args.args[0])

    row.last_update = T0 + timedelta(seconds=30)  # set back 30 s: saved with nothing taken
    session.commit.reset_mock()
    assert (await token_bucket.take(session, "k", 100)).count == 0
    session.commit.assert_awaited_once()
    assert row.last_update == T0


def test_the_job_bucket_recovers_from_a_clock_set_back(db, monkeypatch) -> None:
    now = [T0]
    monkeypatch.setattr(token_bucket, "utc_now", lambda: now[0])
    db.add(_bucket(T0 + timedelta(seconds=30), rate=1.0))
    db.commit()
    limiter = RateLimiter(db)
    assert limiter.consume_tokens("k", rate_limit=60) is False
    now[0] += timedelta(seconds=1)
    assert limiter.consume_tokens("k", rate_limit=60) is True


# ----- what started a run is purged with it ------------------------------------------


def test_a_started_child_drops_its_records_once_its_plan_is_saved(db) -> None:
    db.add_all(
        PipelineStart(
            execution_id=key,
            parent_execution_id="parent",
            parent_job_id="j",
            pipeline_name="p",
            records=[{"id": 1}, {"id": 2}],
            records_count=count,
            status="started",
        )
        for key, count in (("e", 2), ("other", 2))
    )
    db.commit()
    _execution(db, plan_complete=False)

    ExecutionManager(db).mark_plan_complete("e")

    db.expire_all()
    done, waiting = db.get(PipelineStart, "e"), db.get(PipelineStart, "other")
    assert done.records is None and done.to_dict()["records"] == 2
    assert len(waiting.records) == 2


def test_the_sweep_purges_what_started_expired_runs(db, monkeypatch, caplog) -> None:
    monkeypatch.setattr(sweep_mod, "START_PURGE_BATCH_SIZE", 2)
    now = _now()
    old, ancient = now - timedelta(hours=30), now - timedelta(days=40)

    def start(key: str, status: str, created: datetime, parent: str = "gone") -> PipelineStart:
        return PipelineStart(
            execution_id=key,
            parent_execution_id=parent,
            parent_job_id="j",
            pipeline_name="p",
            status=status,
            created_at=created,
        )

    def dlq(status: str, updated: datetime) -> DLQJob:
        return DLQJob(
            job_payload={},
            pipeline_name="p",
            scheduled_at=ancient,
            delay_minutes=1,
            status=status,
            created_at=ancient,
            updated_at=updated,
        )

    def archived(key: int, at: datetime) -> DLQJobArchive:
        return DLQJobArchive(
            id=key,
            job_payload={},
            pipeline_name="p",
            delay_minutes=1,
            retry_count=5,
            max_retries=5,
            created_at=ancient,
            archived_at=at,
        )

    _execution(db)  # a parent still running
    db.add_all([start(f"old{i}", "started", old) for i in range(5)])
    db.add_all(
        [
            start("failed", "failed", old),
            start("pending", "pending", old),
            start("recent", "started", now),
            start("has_parent", "started", old, parent="e"),
            dlq("completed", old),
            dlq("cancelled", old),
            dlq("completed", now),
            dlq("pending", old),
            archived(1, ancient),
            archived(2, old),
        ]
    )
    db.commit()

    assert sweep_mod.purge_expired_starts(db, 0) == {}
    assert sweep_mod.purge_expired_starts(db, 24, archive_retention_hours=0, now=now) == {
        "pipeline_starts": 6,
        "dlq_jobs": 2,
    }
    monkeypatch.setattr(sweep_mod, "SessionLocal", sessionmaker(db.get_bind()))
    with caplog.at_level(logging.INFO):
        sweep_mod.ContentDedupScheduler().tick()

    db.expire_all()
    assert {row.execution_id for row in db.query(PipelineStart)} == {
        "pending",
        "recent",
        "has_parent",
    }
    assert sorted(row.status for row in db.query(DLQJob)) == ["completed", "pending"]
    assert [row.id for row in db.query(DLQJobArchive)] == [2]
    assert "run_requests_purged" in _events(caplog)


def test_a_run_being_planned_here_is_never_failed_as_abandoned(db) -> None:
    _execution(db, plan_complete=False, driver_heartbeat_at=_now() - timedelta(hours=1))
    runner_mod.live_plans.add("e")
    try:
        assert _runner(db).fail_abandoned_plan("e") is False
    finally:
        runner_mod.live_plans.discard("e")
    assert _row(db).state != "failed"


def test_recovery_looks_twice_before_it_fails_a_plan_whose_lease_is_old(db, monkeypatch) -> None:
    """After a database outage a live planner's lease is old until its next heartbeat."""
    old = _now() - timedelta(hours=1)
    _execution(db, plan_complete=False, created_at=old, driver_id="plan:x", driver_heartbeat_at=old)
    looks: List[str] = []
    monkeypatch.setattr(
        "reflowfy.reflow_manager.recovery.time.sleep", lambda _: looks.append(_row(db).state)
    )
    assert _runner(db)._recover_plan("e") is False
    assert looks and "failed" not in looks and _row(db).state == "failed"
