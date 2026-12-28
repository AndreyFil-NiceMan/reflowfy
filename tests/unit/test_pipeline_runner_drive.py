"""PipelineRunner internals: resume, the dispatch lease, one drive step, finalization.

Covers the parts of ``reflow_manager/pipeline_runner.py`` that the end-to-end drive-loop
tests (``test_dispatch_recovery_fixes.py``) reach only on their happy path:

- ``resume_execution`` from paused, cancelled mid-loop and replaced by another loop;
- ``_wait_for_driver_lease`` against a fresh lease, a stale one and the same host;
- ``_drive_step``'s in-flight top-up, lease sweep and no-progress warning (frozen clock);
- ``_drive_async``'s database backoff;
- ``_finalize_execution_state`` for every way an execution can end;
- ``run_pipeline`` / ``run_pipeline_jobs`` error handling.

Everything runs on SQLite with fake dispatchers; no clock sleeps longer than a few ms.
"""

import asyncio
import json
import logging
import socket
import sys
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from manager_fakes import FakeDispatcher
import reflowfy.reflow_manager.lease_keeper as lease_keeper
import reflowfy.reflow_manager.drive_loop as loop_mod
from reflowfy.reflow_manager.drive_loop import LoopState
import reflowfy.reflow_manager.pipeline_runner as runner_mod
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.execution.job_runner import job
from reflowfy.observability import metrics
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.store import token_bucket
from reflowfy.store.idle import Retry
from reflowfy.store.models import Base, Execution, Job
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner, _PlanLease

# ----- helpers --------------------------------------------------------------------


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


def _db_error() -> OperationalError:
    return OperationalError("SELECT 1", {}, Exception("connection refused"))


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(f"sqlite:///{tmp_path}/runner.db", connect_args={"timeout": 30})
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def db(engine) -> Session:
    session = sessionmaker(bind=engine)()
    yield session
    session.close()


def _execution(db: Session, state: str = "running", **cols: Any) -> None:
    cols.setdefault("plan_complete", True)
    db.add(Execution(execution_id="e", pipeline_name="p", state=state, total_jobs=0, **cols))
    db.commit()


def _add_jobs(db: Session, n: int, state: str = "pending", **cols: Any) -> List[str]:
    start = db.query(Job).count()
    ids = [f"j{start + i:03d}" for i in range(n)]
    for job_id in ids:
        db.add(
            Job(
                job_id=job_id,
                execution_id="e",
                job_payload={"job_id": job_id, "pipeline_name": "p"},
                batch_number=1,
                state=state,
                **cols,
            )
        )
    db.commit()
    return ids


def _states(db: Session) -> Dict[str, str]:
    db.expire_all()
    return {j.job_id: j.state for j in db.query(Job).order_by(Job.job_id)}


def _exec(db: Session) -> Execution:
    db.expire_all()
    return db.query(Execution).one()


class _Dispatcher(FakeDispatcher):
    """Sends ``per_call`` jobs per call; ``complete`` plays an instant worker.

    ``after_send`` runs once after each call, to change the world mid-loop."""

    def __init__(self, db: Session, complete: bool = True, per_call: int = 10**9) -> None:
        super().__init__(db)
        self.complete = complete
        self.per_call = per_call
        self.sent: List[str] = []
        self.calls = 0
        self.closed = False
        self.after_send: Optional[Any] = None

    async def dispatch_jobs_batch(
        self,
        jobs,
        pipeline_name,
        rate_limit=None,
        on_sent=None,
        should_stop=None,
        on_unsendable=None,
    ):
        self.calls += 1
        sent = 0
        for payload in jobs[: self.per_call]:
            self.sent.append(payload["job_id"])
            on_sent(payload)
            sent += 1
            if self.complete:
                self.db.query(Job).filter(Job.job_id == payload["job_id"]).update(
                    {"state": "completed"}
                )
                self.db.commit()
        if self.after_send:
            self.after_send()
        return sent

    async def close(self) -> None:
        self.closed = True


class _LocalDispatcher(_Dispatcher):
    mode = "local"


def _runner(db: Session, dispatcher: Any = None) -> PipelineRunner:
    return PipelineRunner(
        ExecutionManager(db),
        JobManager(db),
        dispatcher if dispatcher is not None else _Dispatcher(db),
    )


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 0)
    monkeypatch.setattr(loop_mod, "DRIVER_RETRY_SECONDS", 0)


@pytest.fixture
def registry(monkeypatch):
    """Resolve every pipeline name to a stub with the given rate_limit."""
    pipeline = SimpleNamespace(rate_limit=None)
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipeline)
    return pipeline


class _Clock:
    """Frozen replacement for the ``time`` module inside pipeline_runner."""

    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def time(self) -> float:
        return self.now

    def sleep(self, _seconds: float) -> None:
        return None


def _track(at: float, finished: int = -1) -> LoopState:
    return LoopState(progress_at=at, warned_at=at, finished=finished, lease_checked_at=at)


def _step(runner: PipelineRunner, track: LoopState, driver: str = "me") -> Any:
    return asyncio.run(runner._drive_step("e", "p", None, "p:e", driver, track))


# ----- resume_execution -----------------------------------------------------------


def test_resume_of_an_unknown_execution_is_a_no_op(db, registry):
    dispatcher = _Dispatcher(db)
    _runner(db, dispatcher).resume_execution("missing")
    assert dispatcher.calls == 0
    assert db.query(Execution).count() == 0


def test_resume_fails_an_execution_whose_pipeline_is_no_longer_registered(db, monkeypatch):
    monkeypatch.setattr(pipeline_registry, "get", lambda name: None)
    _execution(db)
    _add_jobs(db, 2)
    dispatcher = _Dispatcher(db)

    _runner(db, dispatcher).resume_execution("e")

    execution = _exec(db)
    assert execution.state == "failed"
    assert "Pipeline 'p' not found in registry during recovery" in execution.error_message
    assert execution.completed_at is not None
    assert dispatcher.calls == 0
    assert set(_states(db).values()) == {"cancelled"}  # nothing would ever send them


def test_resume_with_nothing_unfinished_settles_the_state_from_the_jobs(db, registry):
    _execution(db)
    _add_jobs(db, 2, state="completed")
    _add_jobs(db, 1, state="deduplicated")
    dispatcher = _Dispatcher(db)

    _runner(db, dispatcher).resume_execution("e")

    execution = _exec(db)
    assert execution.state == "completed"
    assert (execution.jobs_completed, execution.deduplicated_jobs) == (3, 1)
    assert dispatcher.calls == 0


def test_resume_from_paused_drives_the_rest_to_completion(db, registry):
    """POST /resume flips paused -> running, then the runner restarts the loop."""
    _execution(db, state="paused")
    done = _add_jobs(db, 2, state="completed")
    pending = _add_jobs(db, 3)
    dispatcher = _Dispatcher(db)
    assert ExecutionManager(db).resume_execution("e") is not None

    _runner(db, dispatcher).resume_execution("e")

    assert dispatcher.sent == pending  # finished jobs are not sent again
    assert set(_states(db).values()) == {"completed"}
    execution = _exec(db)
    assert execution.state == "completed"
    assert execution.jobs_completed == len(done) + len(pending)
    assert execution.driver_id is None  # lease released on exit
    assert dispatcher.closed


def test_resume_of_a_still_paused_execution_sends_nothing(db, registry):
    _execution(db, state="paused")
    _add_jobs(db, 3)
    dispatcher = _Dispatcher(db)

    _runner(db, dispatcher).resume_execution("e")

    assert dispatcher.sent == []
    assert _exec(db).state == "paused"
    assert set(_states(db).values()) == {"pending"}


def test_resume_cancelled_mid_loop_stops_and_stays_cancelled(db, registry):
    _execution(db)
    ids = _add_jobs(db, 4)
    dispatcher = _Dispatcher(db, per_call=1)

    def cancel() -> None:
        if ExecutionManager(db).end_execution("e", "cancelled"):
            JobManager(db).cancel_unstarted_jobs("e")

    dispatcher.after_send = cancel

    _runner(db, dispatcher).resume_execution("e")

    assert dispatcher.sent == ids[:1]
    states = _states(db)
    assert states[ids[0]] == "completed"
    assert {states[i] for i in ids[1:]} == {"cancelled"}
    execution = _exec(db)
    assert execution.state == "cancelled"  # not overwritten by the loop's finalize
    assert execution.driver_id is None


def test_resume_stops_when_another_loop_takes_over(db, registry):
    _execution(db)
    ids = _add_jobs(db, 4)
    dispatcher = _Dispatcher(db, per_call=1)

    def steal() -> None:
        db.query(Execution).update({"driver_id": "other", "driver_heartbeat_at": _now()})
        db.commit()

    dispatcher.after_send = steal

    _runner(db, dispatcher).resume_execution("e")

    assert dispatcher.sent == ids[:1]
    assert [s for s in _states(db).values()].count("pending") == 3  # left to the new owner
    execution = _exec(db)
    assert execution.state == "running"  # not finalized by the loop that lost the lease
    assert execution.driver_id == "other"  # and its lease is not released by us


def test_resume_does_not_overwrite_a_cancelled_execution(db, registry):
    _execution(db)
    _add_jobs(db, 1, state="completed")
    _add_jobs(db, 3)
    ExecutionManager(db).end_execution("e", "cancelled")
    JobManager(db).cancel_unstarted_jobs("e")

    _runner(db).resume_execution("e")

    assert _exec(db).state == "cancelled"


def test_resume_of_an_unplanned_execution_that_was_settled_elsewhere_does_nothing(db, registry):
    _execution(db, state="cancelled", plan_complete=False)
    _add_jobs(db, 2, state="cancelled")
    dispatcher = _Dispatcher(db)

    _runner(db, dispatcher).resume_execution("e")

    assert _exec(db).state == "cancelled"
    assert dispatcher.calls == 0


@pytest.mark.parametrize(
    "persisted, class_rate, expected",
    [
        (None, 12.0, 12.0),  # falls back to the pipeline's class rate_limit
        (30.0, 12.0, 30.0),  # the persisted rate wins over the class
        (None, None, None),  # unlimited
    ],
)
def test_resume_rate_limit_precedence(db, registry, monkeypatch, persisted, class_rate, expected):
    registry.rate_limit = class_rate
    _execution(db, rate_limit=persisted)
    _add_jobs(db, 1)
    runner = _runner(db)
    seen: Dict[str, Any] = {}

    def fake_drive(execution_id, pipeline_name, rate):
        seen["rate"] = rate
        return 0, 0, 0

    monkeypatch.setattr(runner, "_drive_execution", fake_drive)
    runner.resume_execution("e")

    assert seen == {"rate": expected}


def test_resume_in_local_mode_requeues_jobs_that_died_with_the_process(db, registry):
    _execution(db)
    dispatched = _add_jobs(db, 1, state="dispatched", dispatched_at=_now())
    running = _add_jobs(db, 1, state="running", updated_at=_now())
    done = _add_jobs(db, 1, state="completed")
    dispatcher = _LocalDispatcher(db)

    _runner(db, dispatcher).resume_execution("e")

    assert sorted(dispatcher.sent) == sorted(dispatched + running)  # sent again, once
    assert done[0] not in dispatcher.sent
    assert set(_states(db).values()) == {"completed"}
    assert _exec(db).state == "completed"


class _SlowLocal(_LocalDispatcher):
    """One job that outlasts the lease; ``during`` looks at the row meanwhile."""

    def __init__(self, db: Session, during: Any) -> None:
        super().__init__(db)
        self.during = during

    async def dispatch_jobs_batch(self, jobs, *args: Any, **kwargs: Any) -> int:
        await self.during()
        return await _Dispatcher.dispatch_jobs_batch(self, jobs, *args, **kwargs)


def test_a_local_job_longer_than_the_lease_keeps_it(db, engine, registry, monkeypatch):
    monkeypatch.setattr(loop_mod, "DRIVER_LEASE_SECONDS", 0.06)
    _execution(db)
    _add_jobs(db, 1)
    beats: List[Any] = []

    async def during() -> None:
        for _ in range(100):
            with Session(engine) as other:
                beats.append(other.query(Execution.driver_heartbeat_at).scalar())
            if len(set(beats)) >= 3:
                return
            await asyncio.sleep(0.02)

    _runner(db, _SlowLocal(db, during)).resume_execution("e")

    assert len(set(beats)) >= 3  # renewed while the job ran
    assert _exec(db).state == "completed"


def test_a_failed_lease_renewal_is_logged_and_tried_again(db, registry, monkeypatch, caplog):
    monkeypatch.setattr(loop_mod, "DRIVER_LEASE_SECONDS", 0.03)
    _execution(db)
    _add_jobs(db, 1)
    renewed = asyncio.Event()
    tries: List[int] = []

    class _Flaky(ExecutionManager):
        def heartbeat_driver(self, execution_id: str, driver_id: str) -> bool:
            tries.append(1)
            if len(tries) == 1:
                raise _db_error()
            loop.call_soon_threadsafe(renewed.set)
            return True

    monkeypatch.setattr(lease_keeper, "ExecutionManager", _Flaky)

    async def during() -> None:
        nonlocal loop
        loop = asyncio.get_running_loop()
        await asyncio.wait_for(renewed.wait(), 5)

    loop: Any = None
    with caplog.at_level(logging.WARNING, logger="reflowfy"):
        _runner(db, _SlowLocal(db, during)).resume_execution("e")

    assert len(tries) >= 2
    assert [r for r in caplog.records if getattr(r, "event", "") == "driver_heartbeat_error"]


@pytest.mark.parametrize("saved, expected", [(None, None), (30.0, 30.0)])
def test_a_planned_run_resumes_at_the_rate_its_plan_saved(
    db, registry, monkeypatch, saved, expected
):
    """define_rate_limit read a param the stored row does not hold: a KeyError on resume."""
    registry.rate_limit = 12.0
    registry.define_rate_limit = lambda params: params["added_by_define_source"]
    _execution(db, mode="distributed", rate_limit=saved)
    _add_jobs(db, 1)
    runner = _runner(db)
    seen: List[Any] = []
    monkeypatch.setattr(
        runner, "_drive_execution", lambda e, p, rate: seen.append(rate) or (0, 0, 0)
    )

    runner.resume_execution("e")

    assert seen == [expected]


def test_resume_in_distributed_mode_leaves_in_flight_jobs_to_their_leases(
    db, registry, monkeypatch
):
    _execution(db)
    running = _add_jobs(db, 1, state="running", updated_at=_now())
    runner = _runner(db)
    seen: Dict[str, str] = {}
    monkeypatch.setattr(
        runner, "_drive_execution", lambda *a: seen.update(_states(db)) or (0, 0, 0)
    )

    runner.resume_execution("e")

    assert seen[running[0]] == "running"


# ----- _wait_for_driver_lease -----------------------------------------------------


def _wait(runner: PipelineRunner, driver: str = "me") -> bool:
    return asyncio.run(runner._wait_for_driver_lease("e", driver))


def test_an_unowned_execution_is_claimed_at_once(db):
    _execution(db)
    assert _wait(_runner(db)) is True
    assert _exec(db).driver_id == "me"


def test_a_stale_lease_is_taken_over_at_once(db):
    _execution(db, driver_id="dead", driver_heartbeat_at=_now() - timedelta(seconds=600))
    assert _wait(_runner(db)) is True
    assert _exec(db).driver_id == "me"


def test_our_own_lease_is_reclaimed(db):
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    assert _wait(_runner(db)) is True


def test_a_fresh_lease_is_waited_on_until_the_execution_stops_running(db, monkeypatch, caplog):
    _execution(db, driver_id="other", driver_heartbeat_at=_now())
    runner = _runner(db)
    real_state = runner._execution_state
    polls = {"n": 0}

    def state(execution_id):
        polls["n"] += 1
        if polls["n"] == 3:
            ExecutionManager(db).pause_execution("e")
        return real_state(execution_id)

    monkeypatch.setattr(runner, "_execution_state", state)
    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        assert _wait(runner) is False

    assert polls["n"] == 3  # stood by twice, then saw the pause
    execution = _exec(db)
    assert execution.driver_id == "other"  # never took the live loop's lease
    assert execution.state == "paused"
    standing_by = [r for r in caplog.records if "standing by" in r.getMessage()]
    assert len(standing_by) == 1  # announced once, not on every retry


def test_a_lease_left_by_this_host_is_freed_by_startup_and_claimed_without_waiting(db):
    host = socket.gethostname()
    _execution(db, driver_id=f"{host}:1:dead", driver_heartbeat_at=_now())
    runner = _runner(db)
    assert runner.execution_manager.claim_driver("e", "me", 60) is False  # still fresh

    assert ExecutionManager(db).release_drivers_on_host(host) == 1
    assert _wait(runner) is True
    assert _exec(db).driver_id == "me"


def test_a_database_error_while_claiming_is_retried(db, monkeypatch):
    _execution(db)
    runner = _runner(db)
    real_claim = runner.execution_manager.claim_driver
    calls = {"claim": 0, "rollback": 0}

    def flaky_claim(*args):
        calls["claim"] += 1
        if calls["claim"] <= 2:
            raise _db_error()
        return real_claim(*args)

    real_rollback = runner.job_manager.db.rollback

    def rollback():
        calls["rollback"] += 1
        real_rollback()

    monkeypatch.setattr(runner.execution_manager, "claim_driver", flaky_claim)
    monkeypatch.setattr(runner.job_manager.db, "rollback", rollback)

    assert _wait(runner) is True
    assert calls == {"claim": 3, "rollback": 2}
    assert _exec(db).driver_id == "me"


# ----- _drive_async ---------------------------------------------------------------


def test_drive_loop_that_never_gets_the_lease_returns_synced_counts(db):
    _execution(db, driver_id="other", driver_heartbeat_at=_now())
    ExecutionManager(db).end_execution("e", "cancelled")
    _add_jobs(db, 2, state="completed")
    _add_jobs(db, 1, state="failed")
    dispatcher = _Dispatcher(db)

    result = asyncio.run(_runner(db, dispatcher)._drive_async("e", "p", None, "me"))

    assert result == (3, 2, 1)
    assert dispatcher.calls == 0
    execution = _exec(db)
    assert (execution.jobs_completed, execution.jobs_failed) == (2, 1)
    assert execution.state == "cancelled"


def test_database_errors_back_off_exponentially_and_reset_after_a_good_step(db, monkeypatch):
    _execution(db)
    runner = _runner(db)
    # raise x2, one good pass, raise x5, then finish.
    script: List[Any] = [_db_error(), _db_error(), None] + [_db_error()] * 5 + [(1, 1, 0)]

    async def step(*_args):
        item = script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    sleeps: List[float] = []

    async def record_sleep(seconds):
        sleeps.append(seconds)
        return False  # the manager is not stopping

    def broken_rollback():
        raise RuntimeError("connection gone too")

    monkeypatch.setattr(runner, "_drive_step", step)
    monkeypatch.setattr(loop_mod, "_wait_unless_stopping", record_sleep)
    monkeypatch.setattr(runner.job_manager.db, "rollback", broken_rollback)

    result = asyncio.run(runner._drive_async("e", "p", None, "me"))

    assert result == (1, 1, 0)
    # 5 s doubling to a 60 s cap, back to 5 s after a step that got through
    assert sleeps == [5.0, 10.0, 5.0, 10.0, 20.0, 40.0, 60.0]


def test_kafka_down_backs_off_within_half_the_lease_and_keeps_the_run(db, monkeypatch, caplog):
    # It used to end the loop and fail the run with every job pending, for good:
    # /retry-failed requeues failed jobs only.
    from reflowfy.reflow_manager.dispatcher import DispatchUnavailable

    _execution(db)
    runner = _runner(db)
    down = DispatchUnavailable("Kafka is unreachable: KafkaConnectionError: down")
    script: List[Any] = [down] * 4 + [(1, 1, 0)]
    # The database is gone too while Kafka is: the commit before the back-off fails,
    # and the loop sleeps anyway.
    database_down = False
    real_commit = runner.job_manager.db.commit

    async def step(*_args):
        nonlocal database_down
        item = script.pop(0)
        if isinstance(item, Exception):
            database_down = True
            raise item
        return item

    sleeps: List[float] = []

    async def record_sleep(seconds):
        nonlocal database_down
        database_down = False
        sleeps.append(seconds)
        return False  # the manager is not stopping

    def commit():
        if database_down:
            raise RuntimeError("connection gone too")
        real_commit()

    monkeypatch.setattr(runner, "_drive_step", step)
    monkeypatch.setattr(loop_mod, "_wait_unless_stopping", record_sleep)
    monkeypatch.setattr(loop_mod, "DRIVER_LEASE_SECONDS", 30.0)
    monkeypatch.setattr(runner.job_manager.db, "commit", commit)

    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        result = asyncio.run(runner._drive_async("e", "p", None, "me"))

    assert result == (1, 1, 0)
    assert sleeps == [5.0, 10.0, 15.0, 15.0]  # capped at half the lease
    events = [r for r in caplog.records if getattr(r, "event", "") == "dispatch_queue_unavailable"]
    assert len(events) == 4 and events[0].__dict__["retry_in_s"] == 5.0
    assert "Kafka is unreachable" in events[0].getMessage()


def test_a_dispatcher_that_fails_to_close_does_not_lose_the_result(db, monkeypatch, caplog):
    _execution(db)
    _add_jobs(db, 2)
    dispatcher = _Dispatcher(db)

    async def broken_close():
        raise RuntimeError("producer already gone")

    dispatcher.close = broken_close  # type: ignore[method-assign]

    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        result = _runner(db, dispatcher)._drive_execution("e", "p", None)

    assert result == (2, 2, 0)
    assert _exec(db).state == "completed"
    assert any("Could not close dispatcher" in r.getMessage() for r in caplog.records)


def test_a_lease_that_cannot_be_released_does_not_fail_the_run(db, monkeypatch, caplog):
    _execution(db)
    _add_jobs(db, 1)
    runner = _runner(db)

    def broken_release(*_args):
        raise _db_error()

    monkeypatch.setattr(runner.execution_manager, "release_driver", broken_release)
    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        assert runner._drive_execution("e", "p", None) == (1, 1, 0)

    assert _exec(db).state == "completed"
    assert any("Could not release dispatch lease" in r.getMessage() for r in caplog.records)


def test_a_run_taken_over_by_the_supervisor_logs_its_end_too(db, caplog):
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    _add_jobs(db, 2, state="completed")
    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        _runner(db).drive_claimed("e", "p", None, "me")
    [ended] = [r for r in caplog.records if getattr(r, "event", "") == "execution_drive_end"]
    assert ended.__dict__["jobs_completed"] == 2


# ----- _drive_step ----------------------------------------------------------------


def test_drive_step_tops_the_in_flight_window_up_as_jobs_finish(db, monkeypatch):
    monkeypatch.setattr(loop_mod, "MAX_IN_FLIGHT_JOBS", 4)
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    running = _add_jobs(db, 3, state="running", updated_at=_now())
    pending = _add_jobs(db, 5)
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    track = _track(time.time())

    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:1]  # 3 in flight + 1 = the window of 4

    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:1]  # window full: nothing more

    db.query(Job).filter(Job.job_id.in_(running)).update(
        {"state": "completed"}, synchronize_session=False
    )
    db.commit()
    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:4]  # 1 in flight: three free slots
    states = _states(db)
    assert [states[i] for i in pending] == ["dispatched"] * 4 + ["pending"]
    assert _exec(db).jobs_dispatched == 7  # 3 completed + 4 dispatched


def test_drive_step_fetches_at_most_one_page_of_payloads(db, monkeypatch):
    monkeypatch.setattr(loop_mod, "DISPATCH_FETCH_LIMIT", 2)
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    pending = _add_jobs(db, 5)
    dispatcher = _Dispatcher(db, complete=False)

    _step(_runner(db, dispatcher), _track(time.time()))

    assert dispatcher.sent == pending[:2]


def test_drive_step_finalizes_once_nothing_is_left(db):
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    _add_jobs(db, 2, state="completed")
    _add_jobs(db, 1, state="deduplicated")

    assert _step(_runner(db), _track(time.time())) == (3, 3, 0)
    assert _exec(db).state == "completed"


def test_drive_step_stops_when_it_lost_the_lease(db):
    _execution(db, driver_id="other", driver_heartbeat_at=_now())
    _add_jobs(db, 2)
    dispatcher = _Dispatcher(db)

    assert _step(_runner(db, dispatcher), _track(time.time())) == (0, 0, 0)
    assert dispatcher.calls == 0
    assert _exec(db).state == "running"


def test_drive_step_sweeps_expired_leases_once_per_interval(db, monkeypatch, caplog):
    clock = _Clock()
    monkeypatch.setattr(loop_mod, "time", clock)
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    old = _now() - timedelta(hours=2)
    lost_worker = _add_jobs(db, 1, state="running", updated_at=old, attempts=1)
    out_of_attempts = _add_jobs(db, 1, state="running", updated_at=old, attempts=3)
    alive = _add_jobs(db, 1, state="running", updated_at=_now(), attempts=1)
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    counter = metrics.jobs_processed_total.labels(pipeline="p", status="lease_expired")
    before = counter._value.get()
    track = _track(clock.now)
    track.lease_checked_at = clock.now - loop_mod.LEASE_CHECK_INTERVAL

    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        _step(runner, track)

    states = _states(db)
    assert states[out_of_attempts[0]] == "failed"
    assert states[alive[0]] == "running"
    # the requeued job went back to pending and was sent again in the same pass
    assert states[lost_worker[0]] == "dispatched"
    assert dispatcher.sent == lost_worker
    assert counter._value.get() == before + 1
    assert track.lease_checked_at == clock.now
    assert any("ease expired" in r.getMessage() for r in caplog.records)

    # Within the interval no second sweep runs, even with another stale job.
    db.query(Job).filter(Job.job_id == alive[0]).update({"updated_at": old, "attempts": 3})
    db.commit()
    clock.now += loop_mod.LEASE_CHECK_INTERVAL - 1
    _step(runner, track)
    assert _states(db)[alive[0]] == "running"
    clock.now += 1
    _step(runner, track)
    assert _states(db)[alive[0]] == "failed"
    assert counter._value.get() == before + 2


def test_drive_step_warns_after_ten_minutes_without_progress(db, monkeypatch, caplog):
    clock = _Clock()
    monkeypatch.setattr(loop_mod, "time", clock)
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    running = _add_jobs(db, 2, state="running", updated_at=_now())
    _add_jobs(db, 1, state="completed")
    runner = _runner(db, _Dispatcher(db, complete=False))
    start = clock.now
    track = _track(start)
    track.lease_checked_at = 1e18  # keep the lease sweep out of this test

    def warnings() -> List[str]:
        return [r.getMessage() for r in caplog.records if "o job finished" in r.getMessage()]

    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        _step(runner, track)  # first pass records the finished count as progress
        assert track.finished == 1 and track.progress_at == start

        clock.now = start + loop_mod.STALL_WARN_SECONDS - 1
        _step(runner, track)
        assert warnings() == []

        clock.now = start + loop_mod.STALL_WARN_SECONDS
        _step(runner, track)
        assert len(warnings()) == 1
        assert "No job finished for 10 min with 2 in flight and 0 pending" in warnings()[0]
        assert track.warned_at == clock.now

        clock.now += loop_mod.STALL_WARN_SECONDS / 2
        _step(runner, track)
        assert len(warnings()) == 1  # not again until another full interval

        clock.now = start + 2 * loop_mod.STALL_WARN_SECONDS
        _step(runner, track)
        assert len(warnings()) == 2
        assert "for 20 min" in warnings()[1]

        # A job finishing is progress: the clock restarts and nothing is warned.
        db.query(Job).filter(Job.job_id == running[0]).update({"state": "completed"})
        db.commit()
        clock.now += loop_mod.STALL_WARN_SECONDS
        _step(runner, track)
        assert track.finished == 2 and track.progress_at == clock.now
        assert len(warnings()) == 2


def test_send_jobs_hands_control_back_when_the_chunk_runs_out(db, monkeypatch):
    """A spent token (chunk=False) is still sent; the chunk running out stops the rest."""
    monkeypatch.setattr(loop_mod, "DISPATCH_CHUNK_SECONDS", 0)
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    _add_jobs(db, 2)
    answers: List[bool] = []

    class _Probe(_Dispatcher):
        async def dispatch_jobs_batch(
            self,
            jobs,
            pipeline_name,
            rate_limit=None,
            on_sent=None,
            should_stop=None,
            on_unsendable=None,
        ):
            answers.append(should_stop())
            answers.append(should_stop(chunk=False))
            return 0

    runner = _runner(db, _Probe(db))
    jobs = runner.job_manager.get_pending_jobs("e", limit=2)
    assert asyncio.run(runner._send_jobs("e", "p:e", None, "me", jobs)) == 0
    assert answers == [True, False]


# ----- _finalize_execution_state --------------------------------------------------


def _finalize(runner: PipelineRunner, planned: int) -> Any:
    counts = runner.job_manager.get_job_counts("e")
    return runner._finalize_execution_state("e", {**counts, "total": planned})


@pytest.mark.parametrize(
    "jobs, expected_state, expected_counts",
    [
        ({"completed": 3}, "completed", (3, 3, 0)),
        ({"completed": 2, "deduplicated": 1}, "completed", (3, 3, 0)),
        ({"completed": 2, "failed": 1}, "failed", (3, 2, 1)),
        ({"failed": 3}, "failed", (3, 0, 3)),
        # Cancelled jobs never finished: the run did not do its work.
        ({"cancelled": 3}, "failed", (0, 0, 0)),
    ],
)
def test_finalize_sets_the_terminal_state_from_the_jobs(db, jobs, expected_state, expected_counts):
    _execution(db)
    for state, n in jobs.items():
        _add_jobs(db, n, state=state)

    result = _finalize(_runner(db), 3)

    assert result == expected_counts
    execution = _exec(db)
    assert execution.state == expected_state
    assert execution.completed_at is not None
    assert (execution.jobs_completed, execution.jobs_failed) == expected_counts[1:]


def test_finalize_fails_an_execution_with_jobs_missing(db, caplog):
    _execution(db)
    _add_jobs(db, 2, state="completed")  # the third planned job has no row

    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        assert _finalize(_runner(db), 3) == (2, 2, 0)

    assert _exec(db).state == "failed"
    assert any("Only 2 of 3 jobs finished" in r.getMessage() for r in caplog.records)


@pytest.mark.parametrize(
    "jobs, expected_message",
    [
        ({"completed": 3}, None),
        ({"completed": 2, "deduplicated": 1}, None),
        ({"completed": 2, "failed": 1}, "1 of 3 jobs failed; see /executions/e/errors"),
        ({"failed": 3}, "3 of 3 jobs failed; see /executions/e/errors"),
        ({"completed": 2}, "Only 2 of 3 jobs finished; see /executions/e/stats"),
        ({"cancelled": 3}, "Only 0 of 3 jobs finished; see /executions/e/stats"),
    ],
)
def test_a_failed_run_says_why_on_the_execution(db, jobs, expected_message):
    """It used to end `failed` with no message: the cause was only in /errors."""
    _execution(db)
    for state, n in jobs.items():
        _add_jobs(db, n, state=state)

    _finalize(_runner(db), 3)

    execution = _exec(db)
    assert execution.state == ("completed" if expected_message is None else "failed")
    assert execution.error_message == expected_message


@pytest.mark.parametrize(
    "jobs, expected_message",
    [
        ({"completed": 5}, None),
        ({"completed": 4, "failed": 1}, "1 of 5 jobs failed; see /executions/e/errors"),
        ({"completed": 3, "cancelled": 2}, "Only 3 of 5 jobs finished; see /executions/e/stats"),
    ],
)
def test_a_database_error_while_settling_is_retried_by_the_loop(
    db, monkeypatch, caplog, jobs, expected_message
):
    """It settled the run from the counts it had in memory; the loop waits the outage out
    and settles it from the database's."""
    _execution(db)
    for state, n in jobs.items():
        _add_jobs(db, n, state=state)
    runner = _runner(db)
    real = runner.execution_manager.store_job_counts
    calls: List[str] = []

    def failing_once(execution_id: str, counts: Any) -> Any:
        calls.append(execution_id)
        if len(calls) == 1:
            raise _db_error()
        return real(execution_id, counts)

    monkeypatch.setattr(runner.execution_manager, "store_job_counts", failing_once)
    monkeypatch.setattr(loop_mod, "next_backoff", lambda *_: 0)
    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        runner._drive_execution("e", "p", None)

    execution = _exec(db)
    assert len(calls) == 2
    assert execution.state == ("completed" if expected_message is None else "failed")
    assert execution.error_message == expected_message
    [ended] = [r for r in caplog.records if getattr(r, "event", "") == "execution_drive_end"]
    assert ended.__dict__["jobs_completed"] == jobs["completed"]


# ----- run_pipeline_jobs ------------------------------------------


def test_a_database_error_reading_the_depth_ends_the_plan(db, engine, monkeypatch):
    """The run was planned as depth 0, so its chain of runs passed the depth limit."""
    pipeline_registry.register(_CountedPlan())
    _execution(db, state="pending", plan_complete=False, depth=3)
    runner = _runner(db)
    saved_rate = runner.execution_manager.set_record_rate_limit

    def fail_once(_conn, _cursor, statement, *_):
        if "executions.depth" in statement:
            event.remove(engine, "before_cursor_execute", fail_once)
            raise _db_error()

    def then_fail(execution_id, rate):  # the depth is the next thing the planner reads
        saved_rate(execution_id, rate)
        event.listen(engine, "before_cursor_execute", fail_once)

    monkeypatch.setattr(runner.execution_manager, "set_record_rate_limit", then_fail)

    with pytest.raises(OperationalError):
        runner.run_pipeline_jobs("e", _CountedPlan.name, {"n": 1})

    db.rollback()
    assert db.query(Job).count() == 0


def test_run_pipeline_jobs_for_an_unregistered_pipeline_raises_and_releases_the_lease(
    db, monkeypatch
):
    monkeypatch.setattr(pipeline_registry, "get", lambda name: None)
    db.add(Execution(execution_id="e", pipeline_name="gone", state="pending", plan_complete=False))
    db.commit()

    with pytest.raises(ValueError, match="'gone' not found"):
        _runner(db).run_pipeline_jobs("e", "gone", {})

    execution = _exec(db)
    assert execution.driver_id is None
    assert execution.plan_complete is False


class _BatchedPlan(AbstractPipeline[RuntimeParams]):
    name = "phase3_runner_batched_plan"
    rate_limit = 30.0

    def define_jobs(self, runtime_params: Any):
        for i in range(5):
            yield job([{"i": i}], slice_id=i)

    def define_transformations(self, records: Any, runtime_params: Any):
        return []

    def define_destination(self, records: Any, runtime_params: Any):
        raise AssertionError("not reached")


def test_planning_flushes_one_checkpoint_batch_at_a_time(db, monkeypatch):
    monkeypatch.setattr(runner_mod, "CHECKPOINT_BATCH_SIZE", 2)
    assert pipeline_registry.get(_BatchedPlan.name) is not None
    db.add(
        Execution(
            execution_id="e", pipeline_name=_BatchedPlan.name, state="pending", plan_complete=False
        )
    )
    db.commit()
    runner = _runner(db)
    inserts: List[int] = []
    real_create = runner.job_manager.create_jobs

    def spy_create(rows):
        inserts.append(len(rows))
        real_create(rows)

    seen: Dict[str, Any] = {}
    monkeypatch.setattr(runner.job_manager, "create_jobs", spy_create)
    monkeypatch.setattr(
        runner, "_drive_execution", lambda eid, name, rate: seen.update(rate=rate) or (0, 0, 0)
    )

    runner.run_pipeline_jobs("e", _BatchedPlan.name, {})

    assert inserts == [2, 2, 1]  # streamed, never more than one batch buffered
    db.expire_all()
    jobs = db.query(Job).all()
    by_id = sorted((j.job_payload["job_params"]["slice_id"], j.batch_number) for j in jobs)
    assert by_id == [(0, 1), (1, 1), (2, 2), (3, 2), (4, 3)]
    execution = _exec(db)
    assert execution.total_jobs == 5
    assert execution.plan_complete is True
    assert execution.state == "running"
    assert seen == {"rate": 30.0}  # the class rate_limit, no /run override


def test_planning_splits_a_batch_of_large_jobs_into_bounded_inserts(db, monkeypatch, caplog):
    """One INSERT of 1000 jobs that carry their records took PostgreSQL three times its size
    in memory (1.2 GB for 200k records of 2 KB). The bytes bound it now, and the batches
    ("checkpoints") a run reports stay counted in jobs."""

    class _LargeJobs(_BatchedPlan):
        name = "runner_large_jobs_plan"

        def define_jobs(self, runtime_params: Any):
            for i, size in enumerate([10, 4000, 4000, 9000, 10, 10, 4000]):
                yield job([{"pad": "x" * size}], slice_id=i)

    monkeypatch.setattr(runner_mod, "CHECKPOINT_BATCH_SIZE", 6)
    monkeypatch.setattr(runner_mod, "PLAN_FLUSH_BYTES", 8000)
    db.add(Execution(execution_id="e", pipeline_name=_LargeJobs.name, state="pending"))
    db.commit()
    runner = _runner(db)
    inserts: List[List[int]] = []
    real_create = runner.job_manager.create_jobs

    def spy_create(rows):
        inserts.append([row["job_payload"]["job_params"]["slice_id"] for row in rows])
        real_create(rows)

    monkeypatch.setattr(runner.job_manager, "create_jobs", spy_create)
    monkeypatch.setattr(runner, "_drive_execution", lambda eid, name, rate: (0, 0, 0))

    with caplog.at_level("INFO"):
        runner.run_pipeline_jobs("e", _LargeJobs.name, {})

    # Under 8000 bytes each; the 9000-byte job is written alone. The sixth job ends batch 1.
    assert inserts == [[0, 1], [2], [3], [4, 5], [6]]
    db.expire_all()
    jobs = db.query(Job).all()
    assert sorted((j.job_payload["job_params"]["slice_id"], j.batch_number) for j in jobs) == [
        *((i, 1) for i in range(6)),
        (6, 2),
    ]
    assert runner._total_batches == {"e": 2}
    assert _exec(db).total_jobs == 7
    (planned,) = [r for r in caplog.records if getattr(r, "event", "") == "plan_complete"]
    assert planned.plan_bytes == sum(len(json.dumps(j.job_payload)) for j in jobs)


def test_a_payload_is_serialized_once_for_its_size_and_its_row(db, monkeypatch):
    """A pushed job's payload holds its records: the database driver made its JSON again."""

    class _OddText(_BatchedPlan):
        name = "runner_odd_text_plan"

        def define_jobs(self, runtime_params: Any):
            yield job(
                [{"text": "\u05d0 ' \" \\ %s :x {{ y }}", "n": [1.5, None, True]}], slice_id=0
            )

    db.add(Execution(execution_id="e", pipeline_name=_OddText.name, state="pending"))
    db.commit()
    runner = _runner(db)
    monkeypatch.setattr(runner, "_drive_execution", lambda eid, name, rate: (0, 0, 0))
    made: List[str] = []
    real_dumps = json.dumps

    def counted(value: Any, *args: Any, **kwargs: Any) -> str:
        text = real_dumps(value, *args, **kwargs)
        if isinstance(value, dict) and "schema_version" in value:
            made.append(text)
        return text

    monkeypatch.setattr(json, "dumps", counted)
    runner.run_pipeline_jobs("e", _OddText.name, {})

    assert len(made) == 1
    db.expire_all()
    (saved,) = db.query(Job).all()
    assert saved.job_payload == json.loads(made[0])
    assert saved.job_payload["source"]["config"]["records"][0]["n"] == [1.5, None, True]
    assert db.execute(text("SELECT job_payload FROM jobs")).scalar() == made[0]


class _CountedPlan(AbstractPipeline[RuntimeParams]):
    name = "phase3_runner_counted_plan"

    def define_jobs(self, runtime_params: Any):
        for i in range(int(runtime_params["n"])):
            yield job([{"i": i}], slice_id=i)

    def define_transformations(self, records: Any, runtime_params: Any):
        return []

    def define_destination(self, records: Any, runtime_params: Any):
        raise AssertionError("not reached")


@pytest.mark.parametrize("jobs, batches", [(4, 2), (5, 3), (1, 1)])
def test_total_batches_counts_only_batches_that_hold_jobs(db, monkeypatch, jobs, batches):
    # 4 jobs in batches of 2 are 2 batches: the flush at exactly 2 must not count a
    # third, empty one (it did, so every job of such a run saw total_batches one high).
    monkeypatch.setattr(runner_mod, "CHECKPOINT_BATCH_SIZE", 2)
    db.add(
        Execution(
            execution_id="e", pipeline_name=_CountedPlan.name, state="pending", plan_complete=False
        )
    )
    db.commit()
    runner = _runner(db)
    monkeypatch.setattr(runner, "_drive_execution", lambda eid, name, rate: (0, 0, 0))

    runner.run_pipeline_jobs("e", _CountedPlan.name, {"n": jobs})

    # Handed to the drive loop, which puts it in each job's message when it is sent.
    assert runner._total_batches == {"e": batches}
    assert JobManager(db).count_batches("e") == batches  # what a resumed loop reads
    db.expire_all()
    assert {j.batch_number for j in db.query(Job).all()} == set(range(1, batches + 1))


# ----- a source with no data -------------------------------------------------------


def _no_data_count(reason: str) -> float:
    return metrics.executions_no_data_total.labels(
        pipeline=_CountedPlan.name, reason=reason
    )._value.get()


def _pending_counted_plan(db: Session, state: str = "pending") -> None:
    db.add(
        Execution(
            execution_id="e", pipeline_name=_CountedPlan.name, state=state, plan_complete=False
        )
    )
    db.commit()


def _no_loop(*_args: Any) -> Any:
    raise AssertionError("an empty plan must not start a dispatch loop")


def test_an_empty_plan_completes_with_no_data_without_a_dispatch_loop(db, monkeypatch, caplog):
    _pending_counted_plan(db)
    runner = _runner(db)
    monkeypatch.setattr(runner, "_drive_execution", _no_loop)
    before = _no_data_count("no_jobs")

    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        runner.run_pipeline_jobs("e", _CountedPlan.name, {"n": 0})

    execution = _exec(db)
    assert (execution.state, execution.no_data) == ("completed", True)
    assert execution.plan_complete is True and execution.total_jobs == 0
    assert execution.completed_at is not None
    assert execution.driver_id is None  # the planning lease was released
    assert runner._total_batches == {}
    assert execution.to_dict()["no_data"] is True
    [rec] = [r for r in caplog.records if getattr(r, "event", None) == "execution_no_data"]
    assert "Source returned no data: 0 jobs planned, nothing dispatched" in rec.getMessage()
    assert rec.__dict__["reason"] == "no_jobs"
    [planned] = [r for r in caplog.records if getattr(r, "event", None) == "plan_complete"]
    assert (planned.__dict__["jobs_total"], planned.__dict__["batches"]) == (0, 0)
    [finished] = [r for r in caplog.records if getattr(r, "event", None) == "execution_finished"]
    assert (finished.__dict__["state"], finished.__dict__["no_data"]) == ("completed", True)
    assert not [r for r in caplog.records if getattr(r, "event", None) == "execution_drive_end"]
    assert _no_data_count("no_jobs") == before + 1


def test_an_empty_plan_cancelled_before_it_ends_stays_cancelled(db, monkeypatch):
    _pending_counted_plan(db)
    runner = _runner(db)
    monkeypatch.setattr(runner, "_drive_execution", _no_loop)
    real_mark = runner.execution_manager.mark_plan_complete

    def cancel_meanwhile(execution_id: str, *, distributed: bool) -> None:
        real_mark(execution_id, distributed=distributed)
        runner.execution_manager.end_execution(execution_id, "cancelled")

    monkeypatch.setattr(runner.execution_manager, "mark_plan_complete", cancel_meanwhile)
    before = _no_data_count("no_jobs")

    runner.run_pipeline_jobs("e", _CountedPlan.name, {"n": 0})

    execution = _exec(db)
    assert (execution.state, execution.no_data) == ("cancelled", False)
    assert _no_data_count("no_jobs") == before


def test_an_empty_plan_of_a_paused_execution_ends_on_resume(db, monkeypatch, caplog):
    _pending_counted_plan(db, state="paused")
    runner = _runner(db)
    monkeypatch.setattr(runner, "_drive_execution", _no_loop)

    runner.run_pipeline_jobs("e", _CountedPlan.name, {"n": 0})
    assert (_exec(db).state, _exec(db).no_data) == ("paused", False)

    # POST /resume: running again, and its loop finds nothing to send.
    runner.execution_manager.update_execution_state("e", "running")
    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        assert _runner(db)._drive_execution("e", _CountedPlan.name, None) == (0, 0, 0)

    execution = _exec(db)
    assert (execution.state, execution.no_data) == ("completed", True)
    assert [
        r.__dict__["reason"]
        for r in caplog.records
        if getattr(r, "event", None) == "execution_no_data"
    ] == ["no_jobs"]


def test_an_empty_plan_whose_end_hits_a_database_error_is_settled_by_the_loop(
    db, monkeypatch, caplog
):
    # A Postgres blip on the one write must not fail an empty run: the dispatch loop,
    # which retries database errors, finds no jobs and completes it as no_data.
    _pending_counted_plan(db)
    runner = _runner(db)
    real_end = runner.execution_manager.end_execution
    calls = {"n": 0}

    def blip_on_the_empty_end(execution_id: str, state: str, **kwargs: Any) -> Any:
        if state == "completed" and kwargs.get("no_data") and calls["n"] == 0:
            calls["n"] += 1
            raise _db_error()
        return real_end(execution_id, state, **kwargs)

    monkeypatch.setattr(runner.execution_manager, "end_execution", blip_on_the_empty_end)
    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        runner.run_pipeline_jobs("e", _CountedPlan.name, {"n": 0})

    execution = _exec(db)
    assert (execution.state, execution.no_data) == ("completed", True)
    events = [getattr(r, "event", None) for r in caplog.records]
    assert "empty_plan_settle_deferred" in events
    assert "execution_drive_end" in events  # the loop ran and settled it
    assert [
        r.__dict__["reason"]
        for r in caplog.records
        if getattr(r, "event", None) == "execution_no_data"
    ] == ["no_jobs"]


def test_no_data_describes_the_latest_end_of_a_reopened_run(db):
    db.add(
        Execution(
            execution_id="e", pipeline_name=_CountedPlan.name, state="running", plan_complete=True
        )
    )
    db.commit()
    manager = ExecutionManager(db)
    manager.end_execution("e", "completed", no_data=True)
    assert _exec(db).no_data is True

    # /retry-failed reopens it: the flag is cleared until its next end decides again.
    assert manager.reopen_execution("e", Retry(1)) is not None
    assert (_exec(db).state, _exec(db).no_data) == ("running", False)

    # Every end writes the flag, so a stale True cannot outlive an end with data.
    db.query(Execution).filter_by(execution_id="e").update({"no_data": True})
    db.commit()
    manager.end_execution("e", "completed")
    assert (_exec(db).state, _exec(db).no_data) == ("completed", False)


@pytest.mark.parametrize(
    "jobs, expected_state, no_data",
    [
        # Every job ran and fetched nothing: completed, but with no data.
        (
            [("completed", {"records_input": 0}), ("completed", {"records_input": 0})],
            "completed",
            True,
        ),
        # One job fetched records: an ordinary success.
        (
            [("completed", {"records_input": 0}), ("completed", {"records_input": 4})],
            "completed",
            False,
        ),
        # A job without stats (or without the count) is not taken for an empty one.
        ([("completed", {"records_input": 0}), ("completed", None)], "completed", False),
        ([("completed", {"records_input": 0}), ("completed", {"other": 1})], "completed", False),
        # A job the pipeline dropped (SkipJob) is its decision, not an empty source.
        (
            [
                ("completed", {"records_input": 0}),
                ("completed", {"records_input": 0, "skip_reason": "x"}),
            ],
            "completed",
            False,
        ),
        # SkipJob() with no reason stores "" (str of the exception): still a drop.
        ([("completed", {"records_input": 0, "skip_reason": ""})], "completed", False),
        ([("completed", {"records_input": 0, "skip_reason": None})], "completed", True),
        # A failed run is failed, whatever it fetched.
        ([("completed", {"records_input": 0}), ("failed", {"records_input": 0})], "failed", False),
    ],
)
def test_finalize_marks_a_run_that_fetched_no_record(db, caplog, jobs, expected_state, no_data):
    db.add(
        Execution(
            execution_id="e", pipeline_name=_CountedPlan.name, state="running", plan_complete=True
        )
    )
    db.commit()
    for state, stats in jobs:
        _add_jobs(db, 1, state=state, stats=stats)
    before = _no_data_count("no_records")

    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        _finalize(_runner(db), len(jobs))

    execution = _exec(db)
    assert (execution.state, execution.no_data) == (expected_state, no_data)
    events = [r for r in caplog.records if getattr(r, "event", None) == "execution_no_records"]
    [finished] = [r for r in caplog.records if getattr(r, "event", None) == "execution_finished"]
    assert finished.__dict__["no_data"] is no_data
    if no_data:
        [rec] = events
        assert rec.__dict__["pipeline_name"] == _CountedPlan.name
        assert rec.getMessage().startswith(
            f"Source returned no data: {len(jobs)} job(s) ran and fetched 0 records"
        )
        assert _no_data_count("no_records") == before + 1
    else:
        assert events == []
        assert _no_data_count("no_records") == before


def test_a_failed_no_data_check_still_settles_the_run_as_an_ordinary_success(
    db, monkeypatch, caplog
):
    db.add(
        Execution(
            execution_id="e", pipeline_name=_CountedPlan.name, state="running", plan_complete=True
        )
    )
    db.commit()
    _add_jobs(db, 1, state="completed", stats={"records_input": 0})
    runner = _runner(db)

    def broken(_execution_id: str) -> bool:
        raise RuntimeError("no JSON path here")

    monkeypatch.setattr(runner.job_manager, "any_records_fetched", broken)
    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        assert _finalize(runner, 1) == (1, 1, 0)

    execution = _exec(db)
    assert (execution.state, execution.no_data) == ("completed", False)
    assert [r for r in caplog.records if getattr(r, "event", None) == "no_data_check_error"]


def test_recovery_of_a_complete_empty_plan_completes_it_with_no_data(db, caplog):
    # A manager that died between saving an empty plan and settling it.
    db.add(
        Execution(
            execution_id="e", pipeline_name=_CountedPlan.name, state="running", plan_complete=True
        )
    )
    db.commit()
    before = _no_data_count("no_jobs")

    with caplog.at_level(logging.INFO, logger="reflowfy.reflow_manager"):
        _runner(db).resume_execution("e")

    execution = _exec(db)
    assert (execution.state, execution.no_data) == ("completed", True)
    reasons = [
        r.__dict__["reason"]
        for r in caplog.records
        if getattr(r, "event", None) == "execution_no_data"
    ]
    assert reasons == ["no_jobs"]
    assert _no_data_count("no_jobs") == before + 1


# ----- _PlanLease -----------------------------------------------------------------


def test_plan_lease_keeps_beating_through_errors_and_survives_a_failed_release(
    engine, db, monkeypatch, caplog
):
    monkeypatch.setattr(runner_mod, "PLAN_HEARTBEAT_SECONDS", 0.005)
    _execution(db, state="pending", plan_complete=False)
    beats = {"n": 0}

    def broken_beat(self, execution_id, owner):
        beats["n"] += 1
        raise _db_error()

    def broken_release(self, execution_id, owner):
        raise _db_error()

    monkeypatch.setattr(ExecutionManager, "heartbeat_driver", broken_beat)
    monkeypatch.setattr(ExecutionManager, "release_driver", broken_release)

    with caplog.at_level(logging.WARNING, logger="reflowfy.reflow_manager"):
        lease = _PlanLease(engine, "e")
        lease.start()
        deadline = time.monotonic() + 2
        while beats["n"] < 2 and time.monotonic() < deadline:
            time.sleep(0.005)
        lease.stop()

    assert beats["n"] >= 2  # a failed beat does not stop the thread
    messages = [r.getMessage() for r in caplog.records]
    assert any("Planning heartbeat failed" in m for m in messages)
    assert any("Could not release the planning lease" in m for m in messages)
    assert _exec(db).driver_id.startswith("plan:")  # left to expire


@pytest.mark.parametrize("env, expected", [({}, 60.0), ({"JOB_LEASE_SWEEP_SECONDS": "5"}, 5.0)])
def test_the_lease_sweep_interval_comes_from_the_environment(
    env: Dict[str, str], expected: float
) -> None:
    """Read at import, like the other drive-loop tunables: a fresh interpreter sees it."""
    import os
    import subprocess

    probe = "import reflowfy.reflow_manager.drive_loop as d; print(d.LEASE_CHECK_INTERVAL)"
    clean = {k: v for k, v in os.environ.items() if k != "JOB_LEASE_SWEEP_SECONDS"}
    out = subprocess.run(
        [sys.executable, "-c", probe],
        env={**clean, **env},
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert float(out.strip().splitlines()[-1]) == expected


# ----- the in-flight cap of a record-limited execution -------------------------------


@pytest.mark.parametrize(
    "rate, per_job, expected",
    [
        (None, None, 1000),
        (0.0, 20.0, 1000),  # lifted mid-run
        (60.0, None, 2),  # size not known yet: one sending, one queued
        (6000.0, None, 2),  # one job's lease a second
        (6001.0, None, 4),
        (60000.0, None, 20),
        (600.0, 10.0, 5),  # 5 s of 10/s in jobs of 10
        (6000.0, 20.0, 25),  # 5 s of 100/s in jobs of 20: the rate, not 2 jobs per poll
        (600.0, 1000.0, 2),  # big jobs: the floor
        (10**9, 1.0, 1000),  # never above MAX_IN_FLIGHT_JOBS
    ],
)
def test_a_record_limit_keeps_a_few_seconds_of_its_rate_in_flight(
    monkeypatch, rate, per_job, expected
):
    monkeypatch.setattr(loop_mod, "MAX_IN_FLIGHT_JOBS", 1000)
    monkeypatch.setattr(loop_mod, "RECORD_RATE_JOBS_IN_FLIGHT", 2)
    monkeypatch.setattr(loop_mod, "RECORD_RATE_BACKLOG_SECONDS", 5.0)
    assert loop_mod.in_flight_cap(rate, per_job) == expected


def test_the_cap_is_at_least_one_job(monkeypatch):
    monkeypatch.setattr(loop_mod, "RECORD_RATE_JOBS_IN_FLIGHT", 0)
    assert loop_mod.in_flight_cap(60.0) == 1


def _events(caplog: Any, event: str) -> List[Any]:
    return [r for r in caplog.records if getattr(r, "event", None) == event]


def _limited_stats(tokens: int, wait: float, **extra: Any) -> Dict[str, Any]:
    return {
        "records_input": tokens,
        "record_rate_limit": 600.0,
        "record_rate_tokens": tokens,
        "record_rate_wait_seconds": wait,
        **extra,
    }


def test_a_record_limited_execution_sends_only_its_cap_and_follows_a_change(
    db, monkeypatch, caplog
):
    """Its jobs sleep in the workers, so a full window of them held every worker."""
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(loop_mod, "MAX_IN_FLIGHT_JOBS", 50)
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=600.0)
    pending = _add_jobs(db, 20)
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    track = _track(time.time())

    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:2]  # no job finished: its size is not known yet
    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:2]  # both still in flight: nothing more
    (capped,) = _events(caplog, "record_rate_in_flight_capped")  # once, not every pass
    assert getattr(capped, "in_flight_cap") == 2
    assert getattr(capped, "record_rate_limit") == 600.0
    assert getattr(capped, "records_per_job") is None

    # Both finished with 10 records each: the next pass reads their size (read on every
    # pass until one is known). 5 s of 10 records a second is 5 jobs of 10.
    db.query(Job).filter(Job.job_id.in_(pending[:2])).update(
        {"state": "completed", "stats": _limited_stats(10, 0.5)}, synchronize_session=False
    )
    db.commit()
    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:7]
    capped = _events(caplog, "record_rate_in_flight_capped")[-1]
    assert getattr(capped, "in_flight_cap") == 5
    assert getattr(capped, "records_per_job") == 10.0

    # Once known, the size is read again only every 30 s: bigger jobs (100 records) bring
    # the cap back to the floor then, not before.
    db.query(Job).filter(Job.job_id.in_(pending[2:7])).update(
        {"state": "completed", "stats": _limited_stats(100, 0.5)}, synchronize_session=False
    )
    db.commit()
    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:12]  # still 5
    track.sized_at -= loop_mod.RECORD_RATE_SIZE_SECONDS
    db.query(Job).filter(Job.job_id.in_(pending[7:12])).update(
        {"state": "completed", "stats": _limited_stats(100, 0.5)}, synchronize_session=False
    )
    db.commit()
    assert _step(runner, track) is None
    assert dispatcher.sent == pending[:14]  # 2: (2·10 + 10·100) / 12 records per job
    assert getattr(_events(caplog, "record_rate_in_flight_capped")[-1], "in_flight_cap") == 2

    # PATCH …/rate-limit lifted it (0): the whole window again, and said so.
    db.query(Execution).update({"record_rate_limit": 0.0})
    db.commit()
    assert _step(runner, track) is None
    assert dispatcher.sent == pending
    (lifted,) = _events(caplog, "record_rate_in_flight_uncapped")
    assert getattr(lifted, "in_flight_cap") == 50
    assert _step(runner, track) is None
    assert len(_events(caplog, "record_rate_in_flight_uncapped")) == 1


def test_an_execution_with_no_record_limit_logs_no_cap(db, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    _execution(db, driver_id="me", driver_heartbeat_at=_now())
    _add_jobs(db, 3)
    _step(_runner(db, _Dispatcher(db, complete=False)), _track(time.time()))
    assert not _events(caplog, "record_rate_in_flight_capped")
    assert not _events(caplog, "record_rate_in_flight_uncapped")


def test_the_totals_count_stopped_jobs_and_are_none_without_a_limit(db):
    _execution(db)
    ids = _add_jobs(db, 2, state="completed")
    jobs = JobManager(db)
    assert jobs.record_rate_totals("e") is None
    db.query(Job).filter(Job.job_id == ids[0]).update(
        {"stats": _limited_stats(3, 2.0, record_rate_stopped=True)}
    )
    db.commit()
    assert jobs.record_rate_totals("e") == {
        "jobs_limited": 1,
        "jobs_waited": 1,
        "jobs_stopped": 1,
        "records": 3,
        "wait_seconds": 2.0,
        "jobs_parked": 0,
        "parks": 0,
    }


def test_idle_parked_run_does_not_rescan_stats_or_rewrite_counts(db, monkeypatch):
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=5.0)
    _add_jobs(db, 1, parked_sent=2, next_attempt_at=_now() + timedelta(minutes=1))
    runner = _runner(db)
    track = _track(time.time())
    reads = []
    monkeypatch.setattr(runner.job_manager, "record_rate_totals", lambda key: reads.append(key))
    monkeypatch.setattr(runner, "_sync_counts_from_db", lambda key: pytest.fail("idle write"))
    for _ in range(10):
        assert _step(runner, track) is None
    assert reads == []  # its single dispatch slot is independent of job size
    assert track.sized_at is None


def test_manager_defers_low_rate_work_until_near_the_token(db, monkeypatch):
    from reflowfy.store.models import RateLimitState

    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=5.0)
    _add_jobs(db, 3)
    db.add(
        RateLimitState(
            pipeline_name="p:e:records",
            tokens=0,
            max_tokens=1,
            refill_rate=5 / 60,
            last_update=_now(),
        )
    )
    db.commit()
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    track = _track(time.time())
    assert _step(runner, track) is None and not dispatcher.sent
    assert _step(runner, track) is None and not dispatcher.sent
    db.query(RateLimitState).update({"tokens": 1.0})
    db.commit()
    track.slot_due = 0
    assert _step(runner, track) is None and len(dispatcher.sent) == 1
    db.query(Execution).update({"record_rate_limit": 0})
    db.commit()
    assert _step(runner, track) is None and len(dispatcher.sent) == 3


def test_scheduled_dispatch_wakes_at_refill_without_polling_extra_columns(db, monkeypatch):
    from sqlalchemy import event
    from reflowfy.store.models import RateLimitState

    monkeypatch.setenv("REFLOWFY_RATE_SCHEDULER", "1")
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 2)
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=5.0)
    _add_jobs(db, 1)
    clock = _now()
    monkeypatch.setattr(token_bucket, "host_now", lambda: clock)
    db.add(
        RateLimitState(
            pipeline_name="p:e:records",
            tokens=0,
            max_tokens=1,
            refill_rate=5 / 60,
            last_update=clock - timedelta(seconds=11),
        )
    )
    db.commit()
    delays = []

    async def record_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(loop_mod.asyncio, "sleep", record_sleep)
    reads = []

    def count(conn, cursor, sql, params, context, many):
        if sql.startswith("SELECT executions."):
            reads.append(sql)

    event.listen(db.get_bind(), "before_cursor_execute", count)
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    track = _track(time.time())
    try:
        assert _step(runner, track) is None
        assert not dispatcher.sent and not reads
        assert len(delays) == 1 and 0 < delays[0] <= 1.01
    finally:
        event.remove(db.get_bind(), "before_cursor_execute", count)
    db.query(Execution).update({"record_rate_limit": 0.0})
    db.commit()
    assert _step(runner, track) is None and len(dispatcher.sent) == 1


def test_scheduler_bounds_initial_size_probes(db, monkeypatch):
    monkeypatch.setenv("REFLOWFY_RATE_SCHEDULER", "1")
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 2)
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=600)
    _add_jobs(db, 2, state="running")
    _add_jobs(db, 3)
    waits = []

    async def remember(seconds):
        waits.append(seconds)

    monkeypatch.setattr(loop_mod.asyncio, "sleep", remember)
    runner = _runner(db)
    track = _track(time.time())
    for _ in range(3):
        assert _step(runner, track) is None
    assert waits == [0.5, 0.75, 2]


def test_one_rpm_checks_controls_without_scanning_jobs_between_tokens(db, monkeypatch):
    from reflowfy.store.models import RateLimitState

    clock = _Clock()
    monkeypatch.setattr(clock, "monotonic", clock.time, raising=False)
    monkeypatch.setattr(loop_mod, "time", clock)
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 2)
    monkeypatch.setenv("REFLOWFY_RATE_SCHEDULER", "1")
    utc_start = _now()
    start = clock.now
    monkeypatch.setattr(
        token_bucket, "host_now", lambda: utc_start + timedelta(seconds=clock.now - start)
    )
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=1)
    _add_jobs(db, 1)
    db.add(
        RateLimitState(
            pipeline_name="p:e:records",
            tokens=0,
            max_tokens=1,
            refill_rate=1 / 60,
            last_update=utc_start,
        )
    )
    db.commit()
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    track = _track(clock.now)
    counts, renewals = [], []
    original_count = runner.job_manager.get_job_counts
    original_snapshot = runner.execution_manager.heartbeat_snapshot

    def count(key):
        counts.append(clock.now - start)
        return original_count(key)

    def snapshot(key, driver, *, renew=True):
        renewals.append(renew)
        return original_snapshot(key, driver, renew=renew)

    async def advance(delay):
        assert not db.in_transaction()
        assert 0 < delay <= 2
        clock.now += delay

    monkeypatch.setattr(runner.job_manager, "get_job_counts", count)
    monkeypatch.setattr(runner.execution_manager, "heartbeat_snapshot", snapshot)
    monkeypatch.setattr(loop_mod.asyncio, "sleep", advance)
    while clock.now < start + 60:
        assert _step(runner, track) is None
    assert counts == [0]
    assert sum(renewals) <= 4
    assert len(renewals) == 30
    assert not dispatcher.sent
    assert _step(runner, track) is None
    assert len(dispatcher.sent) == 1


def test_a_lease_sweep_while_the_token_accrues_sends_nothing_early(db):
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=1)
    _add_jobs(db, 2)
    track = _track(0)  # the sweep is due
    due = track.slot_due = time.monotonic() + 60
    track.slot_rate = 1
    dispatcher = _Dispatcher(db, complete=False)
    assert _step(_runner(db, dispatcher), track) is None
    assert track.lease_checked_at > 0  # it swept
    assert track.slot_due == due and not dispatcher.sent


@pytest.mark.parametrize("change", ["rate", "pause", "takeover"])
def test_idle_dispatch_observes_live_changes_before_token_is_due(db, monkeypatch, change):
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=1)
    _add_jobs(db, 2)
    track = _track(time.time())
    track.slot_rate, track.slot_due = 1, time.monotonic() + 60
    track.renew_at = time.monotonic() + 20
    dispatcher = _Dispatcher(db, complete=False)
    runner = _runner(db, dispatcher)
    assert _step(runner, track) is None
    fields = {
        "rate": {"record_rate_limit": 0},
        "pause": {"state": "paused"},
        "takeover": {"driver_id": "new"},
    }[change]
    db.query(Execution).update(fields)
    db.commit()
    if change == "rate":
        assert _step(runner, track) is None
        assert len(dispatcher.sent) == 2
    else:
        assert _step(runner, track) is not None
        assert not dispatcher.sent


def test_a_pass_that_waits_for_a_token_sleeps_until_it_is_due(db, monkeypatch):
    _execution(db, driver_id="me", driver_heartbeat_at=_now(), record_rate_limit=1)
    _add_jobs(db, 1)
    track = _track(time.time())
    track.slot_rate, track.slot_due = 1, time.monotonic() + 0.2
    track.renew_at = time.monotonic() + 20
    slept: List[float] = []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(loop_mod.asyncio, "sleep", sleep)
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 2.0)
    assert _step(_runner(db, _Dispatcher(db, complete=False)), track) is None
    assert len(slept) == 1 and 0 < slept[0] <= 0.2
