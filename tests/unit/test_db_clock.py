"""One clock for ``completed_at``: the database's, never the writer's.

Every writer of ``jobs.completed_at`` (the worker's outcome, the manager's cancel, its
lease sweep, ``update_job_state``) and of ``executions.completed_at`` (any transition
to a terminal state) used its own ``datetime.now()``. Each test here runs the writer
with its process clock set to 1999, as a worker whose clock runs behind would be, and
the row must still carry the database's time.
"""

import asyncio
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.reflow_manager import execution as execution_mod
from reflowfy.reflow_manager import job_history as job_history_mod
from reflowfy.reflow_manager import job_manager as job_manager_mod
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.store import db_clock as db_clock_mod
from reflowfy.store.db_clock import utc_now
from reflowfy.store.models import Base, Execution, Job, PipelineStart
from reflowfy.worker import job_stats as job_stats_mod
from reflowfy.worker import job_store as job_store_mod
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_store import JobWrite
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.parking import ParkPlan

pytestmark = pytest.mark.real_claim

SKEWED = datetime(1999, 1, 1, 12, 0, 0)


class _BehindClock(datetime):
    """``datetime`` whose ``now`` is 1999: a process whose clock runs far behind."""

    @classmethod
    def now(cls, tz: Any = None) -> "_BehindClock":
        moment = cls(1999, 1, 1, 12, 0, 0)
        return moment.replace(tzinfo=tz) if tz is not None else moment


def _utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _on_the_database_clock(stamp: Any, before: datetime) -> None:
    """Written at the database's time (SQLite here: the machine's UTC), not 1999."""
    assert stamp is not None
    assert before - timedelta(seconds=1) <= stamp <= _utc() + timedelta(seconds=1), stamp


@pytest.fixture
def db_path(tmp_path):
    return f"{tmp_path}/clock.db"


@pytest.fixture
def db(db_path) -> Any:
    engine = create_engine(f"sqlite:///{db_path}")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    yield session
    session.close()
    engine.dispose()


def _execution(db: Session, state: str = "running") -> None:
    db.add(Execution(execution_id="e", pipeline_name="p", state=state))
    db.commit()


def _job(db: Session, state: str, **kw: Any) -> None:
    db.add(Job(job_id="j", execution_id="e", job_payload={}, state=state, **kw))
    db.commit()


def _job_row(db: Session) -> Job:
    db.expire_all()
    return db.query(Job).one()


class TestTheConstruct:
    def test_postgres_reads_the_utc_wall_time_of_the_statement(self):
        compiled = select(utc_now()).compile(dialect=postgresql.dialect())
        assert "timezone('UTC', statement_timestamp())" in str(compiled)

    def test_sqlite_reads_its_utc_now_with_milliseconds(self, db):
        assert "strftime('%Y-%m-%d %H:%M:%f', 'now')" in str(
            select(utc_now()).compile(dialect=sqlite.dialect())
        )
        before = _utc()
        _on_the_database_clock(db.execute(select(utc_now())).scalar(), before)


class TestTheManagersWrites:
    def test_an_execution_ends_on_the_database_clock(self, db, monkeypatch):
        _execution(db)
        monkeypatch.setattr(execution_mod, "datetime", _BehindClock)
        before = _utc()

        ended = ExecutionManager(db).end_execution("e", "completed")

        assert ended is not None
        _on_the_database_clock(ended.execution.completed_at, before)
        _on_the_database_clock(ended.execution.updated_at, before)  # the supervisor compares it

    def test_an_execution_starts_on_the_database_clock(self, db, monkeypatch):
        """started_at and completed_at time the run: they must come from one clock."""
        _execution(db, state="pending")
        monkeypatch.setattr(execution_mod, "datetime", _BehindClock)
        before = _utc()

        started = ExecutionManager(db).update_execution_state("e", "running")

        assert started is not None
        _on_the_database_clock(started.started_at, before)

    def test_a_reopened_row_from_before_the_column_starts_on_the_database_clock(
        self, db, monkeypatch
    ):
        """/retry-failed on a row with no started_at fills it, from the same clock."""
        _execution(db, state="failed")
        monkeypatch.setattr(execution_mod, "datetime", _BehindClock)
        before = _utc()

        reopened = ExecutionManager(db).reopen_execution("e")

        assert reopened is not None
        db.expire_all()
        _on_the_database_clock(db.query(Execution).one().started_at, before)

    def test_a_cancelled_job_ends_on_the_database_clock(self, db, monkeypatch):
        _execution(db)
        _job(db, "pending")
        monkeypatch.setattr(job_manager_mod, "datetime", _BehindClock)
        before = _utc()

        assert JobManager(db).cancel_unstarted_jobs("e") == 1

        _on_the_database_clock(_job_row(db).completed_at, before)

    def test_a_job_failed_by_the_lease_sweep_ends_on_the_database_clock(self, db, monkeypatch):
        _execution(db)
        _job(db, "running", attempts=3, updated_at=datetime(1990, 1, 1))
        monkeypatch.setattr(job_manager_mod, "datetime", _BehindClock)
        before = _utc()

        swept = JobManager(db).reclaim_expired_leases(
            "e", running_lease_seconds=60, dispatch_lease_seconds=60, max_attempts=3
        )

        assert swept["failed"] == 1
        row = _job_row(db)
        assert row.state == "failed"
        _on_the_database_clock(row.completed_at, before)

    def test_update_job_state_ends_a_job_on_the_database_clock(self, db, monkeypatch):
        _execution(db)
        _job(db, "running")
        monkeypatch.setattr(job_manager_mod, "datetime", _BehindClock)
        before = _utc()

        assert JobManager(db).update_job_state("j", "completed") is not None

        _on_the_database_clock(_job_row(db).completed_at, before)


def test_a_worker_whose_clock_runs_behind_stamps_the_database_time(db, db_path, monkeypatch):
    """The worker's outcome write: the case the history sync's watermark depends on."""
    _execution(db)
    _job(db, "pending")
    worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_path}")
    try:
        stats = JobStats()
        monkeypatch.setattr(db_clock_mod, "datetime", _BehindClock)
        assert asyncio.run(worker._claim_job("j", stats)) is None
        before = _utc()
        stats.success = True

        assert asyncio.run(worker._save_outcome("e", "j", stats)) is JobWrite.SAVED
    finally:
        asyncio.run(worker.close())

    row = _job_row(db)
    assert row.state == "completed"
    _on_the_database_clock(row.completed_at, before)
    _on_the_database_clock(row.updated_at, before)


def test_saving_a_parked_jobs_plan_does_not_age_its_lease(db, db_path, monkeypatch):
    """updated_at is what the lease sweep reads, by the database's clock. A write that does
    not name it stamped the worker's own: one that ran behind made its live job look dead,
    and the sweep handed it to another worker, which sent its records again."""
    _execution(db)
    _job(db, "running")
    worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_path}")
    monkeypatch.setattr(db_clock_mod, "datetime", _BehindClock)
    before = _utc()
    try:
        plan = ParkPlan(records=[{"id": 1}], runtime_params={}, starts=[])
        assert asyncio.run(worker._save_park_plan("j", None, plan)) is True
    finally:
        asyncio.run(worker.close())

    row = _job_row(db)
    _on_the_database_clock(row.updated_at, before)
    swept = JobManager(db).reclaim_expired_leases(
        "e", running_lease_seconds=300, dispatch_lease_seconds=3600, max_attempts=3
    )
    assert swept["requeued_running"] == 0


def test_a_new_jobs_updated_at_is_the_databases(db, monkeypatch):
    monkeypatch.setattr(db_clock_mod, "datetime", _BehindClock)
    before = _utc()
    _execution(db)
    _job(db, "pending")
    _on_the_database_clock(_job_row(db).updated_at, before)


def test_a_new_runs_age_is_by_the_databases_clock(db, monkeypatch):
    """Recovery and the supervisor compare a run's times with the database's clock: a manager
    a minute behind it had a run it just started ended as abandoned."""
    monkeypatch.setattr(db_clock_mod, "datetime", _BehindClock)
    before = _utc()
    db.add(Execution(execution_id="new", pipeline_name="p", state="pending"))
    db.commit()
    run = db.query(Execution).filter_by(execution_id="new").one()
    _on_the_database_clock(run.created_at, before)
    _on_the_database_clock(run.updated_at, before)


def test_a_retried_errors_time_is_the_databases_too(db, db_path, monkeypatch):
    """error_history[].at sits on the console's timeline beside completed_at."""
    _execution(db)
    _job(db, "dispatched", stats={"retry_count": 1, "error_history": []})
    worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_path}")
    monkeypatch.setattr(job_stats_mod, "datetime", _BehindClock)
    before = _utc()
    stats = JobStats()
    try:
        assert asyncio.run(worker._claim_job("j", stats)) is None
    finally:
        asyncio.run(worker.close())

    assert stats.earlier is not None and stats.earlier.retries == 1
    entry = job_store_mod._history_entry(KeyError("k"), stats.earlier.time_now(), stats)
    _on_the_database_clock(datetime.fromisoformat(entry["at"]), before)


def test_the_jobs_per_minute_read_back_on_the_database_clock(db, monkeypatch):
    """A manager behind the database must still count the job that just finished."""
    _execution(db)
    _job(db, "completed", completed_at=db.execute(select(utc_now())).scalar())

    class _Behind(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> "_Behind":  # this process's clock, an hour behind
            return cls.fromtimestamp(SKEWED.replace(tzinfo=timezone.utc).timestamp(), tz)

    monkeypatch.setattr(job_history_mod, "datetime", _Behind)

    assert job_history_mod.finished_per_minute(db, "e", minutes=3)[-1] == 1
    assert job_history_mod.hourly(db, _utc() - timedelta(hours=1))[-1]["completed"] == 1


class TestPipelineStartsUpdatedAt:
    """``pipeline_starts.updated_at``: set when the row is written and whenever its
    status changes, on the database's clock."""

    def _start(self, db: Session) -> PipelineStart:
        row = PipelineStart(
            execution_id="child",
            parent_execution_id="e",
            parent_job_id="j",
            pipeline_name="c",
            params={},
            status="pending",
            created_at=datetime(1999, 1, 1),
        )
        db.add(row)
        db.commit()
        return row

    def test_an_insert_stamps_it(self, db):
        before = _utc()
        row = self._start(db)
        db.expire_all()
        _on_the_database_clock(row.updated_at, before)

    def test_every_status_change_moves_it(self, db):
        row = self._start(db)
        db.query(PipelineStart).update({"updated_at": datetime(2000, 1, 1)})
        db.commit()
        db.expire_all()
        before = _utc()

        row.status = "started"
        db.commit()
        db.expire_all()

        _on_the_database_clock(row.updated_at, before)
        assert row.to_dict()["updated_at"] == row.updated_at.isoformat()


def test_only_the_clock_module_reads_this_hosts_time():
    """A deliberate host time says so (``host_now``), so a forgotten one can be seen."""
    package = Path(db_clock_mod.__file__).parent.parent
    reads = [
        path.name
        for part in ("store", "worker", "execution")
        for path in (package / part).rglob("*.py")
        if "datetime.now(" in path.read_text()
    ]
    assert reads == ["db_clock.py"]


def test_the_manager_takes_the_time_from_the_database():
    """A time it writes is compared by another process, and one it compares was written by
    another: ``utc_now()`` / ``utc_in()`` in SQL, ``database_now(db)`` where Python needs it."""
    import reflowfy.reflow_manager as package

    own_clock = {
        path.name
        for path in Path(package.__file__).parent.glob("*.py")
        if re.search(r"\bdatetime\.(utc)?now\(|\bdate\.today\(", path.read_text())
    }
    # system_health: when the report was made (`checked_at`), shown and compared with nothing.
    assert own_clock == {"system_health.py"}


def test_a_scheduler_whose_host_is_behind_still_sees_what_is_due(tmp_path, monkeypatch):
    """The due time is written by one manager and read by another."""
    from reflowfy.reflow_manager import dlq_scheduler as dlq
    from reflowfy.store.models import DLQJob

    engine = create_engine(f"sqlite:///{tmp_path}/due.db")
    Base.metadata.create_all(engine)
    sessions = sessionmaker(engine)
    with sessions.begin() as db:
        for name, minutes in (("due", -1), ("later", 5)):
            db.add(
                DLQJob(
                    job_payload={},
                    pipeline_name=name,
                    delay_minutes=1,
                    scheduled_at=_utc() + timedelta(minutes=minutes),
                    status="pending",
                )
            )
    monkeypatch.setattr(dlq, "SessionLocal", sessions)
    monkeypatch.setattr(dlq, "datetime", _BehindClock, raising=False)
    taken = []
    scheduler = dlq.DLQScheduler(pipeline_runner_factory=object)
    monkeypatch.setattr(
        scheduler, "_stage_groups", lambda db, name, *_: (taken.append(name) or [], None)
    )
    scheduler.tick()
    assert taken == ["due"]
    engine.dispose()
