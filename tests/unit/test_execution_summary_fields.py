"""What an execution row says about itself for the UI: the mode the planner dispatched it in,
and its records, rolled up as each job finishes. A real (SQLite) database on both sides."""

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Optional

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy import AbstractPipeline, RuntimeParams, console_destination
from reflowfy.core.registry import pipeline_registry
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.dispatcher import KafkaDispatcher
from reflowfy.reflow_manager.local_dispatcher import LocalDispatcher
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.sources.static import StaticSource
from reflowfy.store.idle import Retry
from reflowfy.store.models import Base, Execution, Job
from reflowfy.store.states import ExecutionState
from reflowfy.transformations.base import BaseTransformation
from reflowfy.observability.metrics import JobOutcome
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.execution.transformation_runner import AppliedStep
from reflowfy.worker.job_stats import JobStats, step_entry
from reflowfy.worker.job_store import JobStore, JobWrite

pytestmark = pytest.mark.real_claim

PIPE = "summary_fields_pipeline"


@pytest.fixture
def db_file(tmp_path: Any) -> str:
    return f"{tmp_path}/summary.db"


@pytest.fixture
def db(db_file: str) -> Iterator[Session]:
    engine = create_engine(f"sqlite:///{db_file}", connect_args={"timeout": 30})
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    session.add(Execution(execution_id="e", pipeline_name=PIPE, state="running", total_jobs=2))
    for job_id in ("j1", "j2"):
        session.add(
            Job(job_id=job_id, execution_id="e", job_payload={}, batch_number=1, state="dispatched")
        )
    session.commit()
    yield session
    session.close()
    engine.dispose()


# ----- the records rollup ------------------------------------------------------------------


class _DropOdd(BaseTransformation):
    name = "drop_odd_ids"

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        return [r for r in records if r["id"] % 2 == 0]


class _Destination:
    def __init__(self, error: Optional[BaseException] = None) -> None:
        self.error = error

    async def health_check(self) -> bool:
        return True

    async def send_with_retry(self, records: List[Any], params: Any) -> None:
        if self.error is not None:
            raise self.error

    async def close(self) -> None:
        pass


def _register(monkeypatch: pytest.MonkeyPatch, destination: _Destination) -> None:
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [_DropOdd()],
        define_destination=lambda records, params: destination,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )


def _payload(job_id: str, ids: List[int]) -> Dict[str, Any]:
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": job_id,
        "pipeline_name": PIPE,
        "source": {"type": "StaticSource", "config": {"records": [{"id": i} for i in ids]}},
        "metadata": {"runtime_params": {}},
    }


async def _run(db_file: str, payload: Dict[str, Any]) -> bool:
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        return await executor.execute_job(payload)
    finally:
        await executor.close()


def _execution(db: Session) -> Execution:
    db.expire_all()
    return db.query(Execution).filter(Execution.execution_id == "e").one()


def _counts(db: Session) -> Dict[str, Optional[int]]:
    return _execution(db).record_counts()


async def test_each_finished_job_adds_its_records_to_the_execution(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _register(monkeypatch, _Destination())

    assert await _run(db_file, _payload("j1", [1, 2, 3])) is True
    assert _counts(db) == {
        "records_in": 3,
        "records_out": 1,
        "records_skipped": 0,
        "records_deduplicated": 0,
        "records_failed": 0,
    }

    assert await _run(db_file, _payload("j2", [4, 6])) is True
    assert _counts(db)["records_in"] == 5
    assert _counts(db)["records_out"] == 3


async def test_a_failed_job_adds_nothing(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _register(monkeypatch, _Destination(error=KeyError("boom")))

    assert await _run(db_file, _payload("j1", [1, 2])) is False

    assert _counts(db) == {
        "records_in": 0,
        "records_out": 0,
        "records_skipped": 0,
        "records_deduplicated": 0,
        "records_failed": 0,
    }


async def test_totals_not_kept_for_an_older_execution_stay_unknown(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # NULL totals, as on a row from before the columns.
    db.query(Execution).update(
        {
            "records_in": None,
            "records_out": None,
            "records_skipped": None,
            "records_deduplicated": None,
            "records_failed": None,
        }
    )
    db.commit()
    _register(monkeypatch, _Destination())

    assert await _run(db_file, _payload("j1", [1, 2])) is True

    assert _counts(db) == {
        "records_in": None,
        "records_out": None,
        "records_skipped": None,
        "records_deduplicated": None,
        "records_failed": None,
    }


def _claimed(db: Session, job_id: str, token: str) -> None:
    db.query(Job).filter(Job.job_id == job_id).update({"state": "running", "claimed_by": token})
    db.commit()


def _finished(token: str, *, deduplicated: bool = False) -> JobStats:
    """A job's stats with a different number in each total, so a swap shows."""
    stats = JobStats()
    stats.claim_token = token
    stats.success = True
    stats.ending = JobOutcome.DEDUPLICATED if deduplicated else None
    stats.records_input = 10
    stats.records_output = 0 if deduplicated else 6
    stats.records_skipped = 1
    stats.records_deduplicated = 9 if deduplicated else 3
    return stats


async def _write(db_file: str, job_id: str, stats: JobStats) -> JobWrite:
    store = JobStore(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        return await store._write_job_row("e", job_id, stats, None)
    finally:
        await store.close()


async def test_each_total_lands_in_its_own_column_and_a_deduplicated_job_counts(
    db: Session, db_file: str
) -> None:
    _claimed(db, "j1", "t1")
    _claimed(db, "j2", "t2")

    assert await _write(db_file, "j1", _finished("t1")) is JobWrite.SAVED
    assert await _write(db_file, "j2", _finished("t2", deduplicated=True)) is JobWrite.SAVED

    assert db.query(Job).filter(Job.job_id == "j2").one().state == "deduplicated"
    assert _counts(db) == {
        "records_in": 20,
        "records_out": 6,
        "records_skipped": 2,
        "records_deduplicated": 12,
        "records_failed": 0,
    }


async def test_a_delivery_that_lost_its_job_adds_nothing(db: Session, db_file: str) -> None:
    # Another delivery holds the claim now (the lease expired and the job was taken).
    _claimed(db, "j1", "someone-else")
    assert await _write(db_file, "j1", _finished("t1")) is JobWrite.SUPERSEDED

    # And a job already finished is not counted again when its write is repeated (the
    # answer to the first was lost).
    _claimed(db, "j2", "t2")
    assert await _write(db_file, "j2", _finished("t2")) is JobWrite.SAVED
    assert await _write(db_file, "j2", _finished("t2")) is JobWrite.SAVED

    assert _counts(db) == {
        "records_in": 10,
        "records_out": 6,
        "records_skipped": 1,
        "records_deduplicated": 3,
        "records_failed": 0,
    }


async def test_each_job_keeps_what_every_step_did(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The console's step table: records in and out, mode and time per step, from the row."""
    _register(monkeypatch, _Destination())

    assert await _run(db_file, _payload("j1", [1, 2, 3])) is True

    db.expire_all()
    stats = db.query(Job).filter(Job.job_id == "j1").one().stats
    assert [(s["name"], s["mode"], s["records_in"], s["records_out"]) for s in stats["steps"]] == [
        ("drop_odd_ids", "sync", 3, 1)
    ]
    assert stats["steps"][0]["duration_ms"] >= 0
    assert "concurrency" not in stats["steps"][0]  # a batch step has none
    assert "skip_reasons" not in stats["steps"][0]
    assert stats["destination_type"] == "_Destination"  # the job view's destination


def test_a_step_entry_carries_its_concurrency_and_skips_only_when_it_has_them() -> None:
    step = AppliedStep(
        name="lookup",
        duration=0.01234,
        records_in=4,
        records_out=3,
        mode="per_record",
        concurrency=8,
        skip_reasons={"no match": 1},
    )

    assert step_entry(step) == {
        "name": "lookup",
        "mode": "per_record",
        "records_in": 4,
        "records_out": 3,
        "duration_ms": 12.3,
        "concurrency": 8,
        "skip_reasons": {"no match": 1},
    }
    assert "steps" not in JobStats().to_dict()  # a job with no step says nothing


def test_a_new_execution_starts_its_totals_at_zero(db: Session) -> None:
    ExecutionManager(db).create_execution(
        execution_id="fresh", pipeline_name=PIPE, runtime_params={}
    )
    db.expire_all()
    fresh = db.query(Execution).filter(Execution.execution_id == "fresh").one()

    assert fresh.record_counts() == {
        "records_in": 0,
        "records_out": 0,
        "records_skipped": 0,
        "records_deduplicated": 0,
        "records_failed": 0,
    }
    assert fresh.mode is None
    assert fresh.triggered_by is None  # not said: direct creates


def test_creating_an_execution_says_what_started_it(
    db: Session, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    caplog.set_level("INFO", logger="reflowfy")

    ExecutionManager(db).create_execution(
        execution_id="sched", pipeline_name=PIPE, runtime_params={}, triggered_by="schedule"
    )

    db.expire_all()
    row = db.query(Execution).filter(Execution.execution_id == "sched").one()
    assert row.triggered_by == "schedule"
    assert public_row(row)["triggered_by"] == "schedule"
    created = [r for r in caplog.records if getattr(r, "event", None) == "execution_created"]
    assert [(r.execution_id, r.triggered_by) for r in created] == [("sched", "schedule")]
    assert "created (triggered by schedule)" in created[0].getMessage()
    assert created[0].committed is True

    # A scheduler stages it in its own transaction: logged as staged, not yet committed.
    ExecutionManager(db).create_execution(
        execution_id="dlq-1",
        pipeline_name=PIPE,
        runtime_params={},
        triggered_by="dlq",
        commit=False,
    )
    staged = [r for r in caplog.records if getattr(r, "event", None) == "execution_created"][-1]
    assert (staged.execution_id, staged.triggered_by, staged.committed) == ("dlq-1", "dlq", False)
    assert "staged (triggered by dlq)" in staged.getMessage()
    db.rollback()


# ----- when it started ------------------------------------------------------------------------


def test_started_at_is_the_first_move_to_running_and_survives_resume_and_reopen(
    db: Session,
) -> None:
    executions = ExecutionManager(db)
    executions.create_execution(execution_id="s", pipeline_name=PIPE, runtime_params={})

    def started() -> Any:
        db.expire_all()
        return db.query(Execution).filter(Execution.execution_id == "s").one().started_at

    assert started() is None  # pending: not started yet
    assert public_row(executions.get_execution("s"))["started_at"] is None

    executions.update_execution_state(
        "s", ExecutionState.RUNNING, from_states=(ExecutionState.PENDING,)
    )
    first = started()
    assert first is not None

    executions.update_execution_state("s", ExecutionState.PAUSED)
    executions.update_execution_state("s", ExecutionState.RUNNING)  # /resume
    assert started() == first
    executions.end_execution("s", ExecutionState.FAILED)
    executions.reopen_execution("s", Retry(1))  # /retry-failed
    assert started() == first

    row = db.query(Execution).filter(Execution.execution_id == "s").one()
    assert row.created_at <= first <= row.updated_at
    assert public_row(row)["started_at"] == first.isoformat()


def test_a_retry_keeps_when_the_run_lay_ended(db: Session) -> None:
    """completed_at is the last end only: a run of ten minutes, retried a day later, read as
    a day long."""
    executions = ExecutionManager(db)
    executions.create_execution(execution_id="s", pipeline_name=PIPE, runtime_params={})
    executions.update_execution_state("s", ExecutionState.RUNNING)
    assert public_row(executions.get_execution("s"))["idle_periods"] == []

    for retries in (1, 2):
        executions.end_execution("s", ExecutionState.FAILED)
        ended = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=1)
        db.query(Execution).filter_by(execution_id="s").update({"completed_at": ended})
        db.commit()
        row = executions.reopen_execution("s", Retry(1))
        assert row is not None
        db.refresh(row)
        periods = public_row(row)["idle_periods"]
        assert len(periods) == retries
        assert periods[-1]["ended_at"] == ended.isoformat(timespec="milliseconds")
        assert row.idle_ms == pytest.approx(retries * 86_400_000, abs=30_000)

    # An open run is not opened again, and nothing is added.
    assert executions.reopen_execution("s", Retry(1)) is None
    assert executions.reopen_execution("nobody", Retry(1)) is None
    db.expire_all()
    kept = db.query(Execution).filter_by(execution_id="s").one()
    assert len(kept.idle_periods or []) == 2


def test_a_retry_keeps_what_it_ran_and_how_the_jobs_had_ended(db: Session) -> None:
    """Afterwards nothing said how many jobs a retry had run: it clears their failures."""
    states = ["completed", "deduplicated", "cancelled", "failed", "failed", "failed"]
    types = [None, None, None, "KeyError", "KeyError", "ValueError"]
    db.add(Execution(execution_id="r", pipeline_name=PIPE, state=ExecutionState.FAILED))
    for n, (state, error_type) in enumerate(zip(states, types)):
        stats = {"error_type": error_type} if error_type else None
        job = {"job_id": f"r{n}", "execution_id": "r", "job_payload": {}, "batch_number": 1}
        db.add(Job(**job, state=state, stats=stats))
    ended = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=1)
    db.query(Execution).update({"completed_at": ended})
    db.query(Job).update({"completed_at": ended})
    db.commit()
    manager = ReflowManager(db, execution_mode="local")

    names = ("state", "total_jobs", "jobs_completed", "jobs_failed", "jobs_requeued", "error_type")

    def kept() -> List[Any]:
        db.expire_all()
        row = public_row(db.query(Execution).filter_by(execution_id="r").one())
        return [tuple(period[name] for name in names) for period in row["idle_periods"]]

    def failed_now(*jobs: str) -> None:
        ended = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(seconds=5)
        failed = {"state": "failed", "completed_at": ended}
        db.query(Job).filter(Job.job_id.in_(jobs)).update(failed)
        db.commit()

    assert manager.retry_failed("r", None, "KeyError") == (2, True)
    assert kept() == [("failed", 6, 2, 3, 2, "KeyError")]
    # Retried while that retry runs: part of it. One of the two had failed again, and is not a
    # third job.
    failed_now("r3")
    assert manager.retry_failed("r", None, None) == (2, False)
    assert kept() == [("failed", 6, 2, 3, 3, None)]
    assert manager.retry_failed("r", None, None) == (0, False)

    failed_now("r5")
    db.query(Job).filter(Job.job_id.in_(["r3", "r4"])).update({"state": "completed"})
    manager.execution_manager.end_execution("r", ExecutionState.CANCELLED)
    assert manager.retry_failed("r", None, None) == (1, True)
    assert kept()[1:] == [("cancelled", 6, 4, 1, 1, None)]

    # Opened again by a version that kept only the times: no counts are made up for it.
    times = {"ended_at": "2026-12-01T10:00:00.000", "reopened_at": "2026-12-01T11:00:00.000"}
    db.query(Execution).filter_by(execution_id="r").update({"idle_periods": [times]})
    failed_now("r5")
    assert manager.retry_failed("r", None, None) == (1, False)
    db.expire_all()
    assert db.query(Execution).filter_by(execution_id="r").one().idle_periods == [times]


def test_a_retry_keeps_how_many_jobs_a_cancel_left_running(db: Session) -> None:
    ended = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=1)
    run = {"execution_id": "r", "pipeline_name": PIPE, "completed_at": ended}
    db.add(Execution(**run, state=ExecutionState.CANCELLED))
    for n, state in enumerate(["failed", "running", "running", "cancelled"]):
        db.add(Job(job_id=f"r{n}", execution_id="r", job_payload={}, batch_number=1, state=state))
    db.commit()
    assert ReflowManager(db, execution_mode="local").retry_failed("r", None, None) == (1, True)
    db.expire_all()
    (kept,) = db.query(Execution).filter_by(execution_id="r").one().idle_periods or []
    assert (kept["jobs_running"], kept["jobs_requeued"], kept["total_jobs"]) == (2, 1, 4)


@pytest.mark.parametrize("how", ["resume", "retry_failed"])
def test_a_row_from_before_the_column_gets_its_next_move_to_running(db: Session, how: str) -> None:
    executions = ExecutionManager(db)
    old = ExecutionState.PAUSED if how == "resume" else ExecutionState.FAILED
    db.add(Execution(execution_id="old", pipeline_name=PIPE, state=old))
    db.commit()

    if how == "resume":
        executions.update_execution_state("old", ExecutionState.RUNNING)
    else:
        executions.reopen_execution("old", Retry(1))

    db.expire_all()
    assert db.query(Execution).filter(Execution.execution_id == "old").one().started_at


# ----- the mode -------------------------------------------------------------------------------


class _Planned(AbstractPipeline[RuntimeParams]):
    name = "summary_fields_planned"

    def define_source(self, runtime_params: RuntimeParams) -> StaticSource:
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: RuntimeParams) -> Any:
        return console_destination()


@pytest.mark.parametrize(
    "dispatcher, mode",
    [
        (KafkaDispatcher.__new__(KafkaDispatcher), "distributed"),
        (LocalDispatcher.__new__(LocalDispatcher), "local"),
    ],
)
def test_the_planner_records_the_mode_it_dispatches_in(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    dispatcher: Any,
    mode: str,
) -> None:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    caplog.set_level("INFO", logger="reflowfy")
    monkeypatch.setattr(PipelineRunner, "_drive_execution", lambda *a, **k: (0, 0, 0))
    db.add(Execution(execution_id="p", pipeline_name=_Planned.name, state="pending"))
    db.commit()

    PipelineRunner(ExecutionManager(db), JobManager(db), dispatcher).run_pipeline_jobs(
        "p", _Planned.name, {}
    )

    db.expire_all()
    assert db.query(Execution).filter(Execution.execution_id == "p").one().mode == mode
    assert any(getattr(r, "event", None) == "execution_mode" for r in caplog.records)


# ----- what the routes show ----------------------------------------------------------------


def test_the_row_and_the_stats_carry_the_mode_and_the_records(db: Session) -> None:
    db.query(Execution).update(
        {
            "mode": "local",
            "plan_complete": True,
            "records_in": 10,
            "records_out": 8,
            "records_skipped": 1,
            "records_deduplicated": 1,
            "records_failed": 1,
        }
    )
    db.commit()
    expected = {
        "mode": "local",
        "plan_complete": True,
        "records_in": 10,
        "records_out": 8,
        "records_skipped": 1,
        "records_deduplicated": 1,
        "records_failed": 1,
    }

    row = public_row(_execution(db))
    stats = ReflowManager(db_session=db, execution_mode="local").get_execution_stats("e")

    assert stats is not None
    for key, value in expected.items():
        assert row[key] == value
        assert stats[key] == value
