"""job_retry on the worker and in the drive loop, against a real (SQLite) database.

The worker decides: a failed job whose error matches the payload's job_retry config, with
retries left, goes back to ``pending`` with ``next_attempt_at`` set; the drive loop sends
it once that time has passed, and the execution cannot end before.
"""

import logging
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.drive_loop as loop_mod
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.exceptions import DestinationError
from reflowfy.observability import metrics
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.local_dispatcher import LocalDispatcher
from reflowfy.store.models import Base, Execution, Job
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.reflow_manager.rate_limiter import RateLimiter
import reflowfy.worker.job_stats as job_stats_mod
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


pytestmark = pytest.mark.real_claim

PIPE = "job_retry_worker_pipeline"


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture
def db_file(tmp_path) -> str:
    return f"{tmp_path}/retry.db"


@pytest.fixture
def db(db_file) -> Session:
    engine = create_engine(f"sqlite:///{db_file}", connect_args={"timeout": 30})
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    session.add(
        Execution(
            execution_id="e", pipeline_name=PIPE, state="running", total_jobs=1, plan_complete=True
        )
    )
    session.add(
        Job(job_id="j", execution_id="e", job_payload={}, batch_number=1, state="dispatched")
    )
    session.commit()
    yield session
    session.close()
    engine.dispose()


class _Destination:
    """Fails with the queued errors, then succeeds."""

    def __init__(self, errors: List[BaseException], healthy: bool = True) -> None:
        self.errors = errors
        self.healthy = healthy
        self.sent: List[Any] = []

    async def health_check(self) -> bool:
        return self.healthy

    async def send_with_retry(self, records: List[Any], params: Any) -> None:
        if self.errors:
            raise self.errors.pop(0)
        self.sent.extend(records)

    async def close(self) -> None:
        pass


def _register(monkeypatch, destination: _Destination) -> None:
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [],
        define_destination=lambda records, params: destination,
    )
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipe)


def _payload(retry: Optional[JobRetryConfig]) -> Dict[str, Any]:
    metadata: Dict[str, Any] = {"runtime_params": {}}
    if retry is not None:
        metadata["job_retry"] = retry.to_dict()
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": "j",
        "pipeline_name": PIPE,
        "source": {"type": "StaticSource", "config": {"records": [{"id": 1}]}},
        "metadata": metadata,
    }


def _job(db: Session) -> Job:
    db.expire_all()
    return db.query(Job).filter(Job.job_id == "j").one()


def _metric(status: str) -> float:
    return metrics.jobs_processed_total.labels(pipeline=PIPE, status=status)._value.get()


def _failed_metric(error_type: str) -> float:
    return metrics.jobs_failed_total.labels(pipeline=PIPE, error_type=error_type)._value.get()


async def _run(db_file: str, payload: Dict[str, Any]) -> bool:
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        return await executor.execute_job(payload)
    finally:
        await executor.close()


def _make_due(db: Session) -> None:
    db.query(Job).update({"next_attempt_at": _now() - timedelta(seconds=1), "state": "dispatched"})
    db.commit()


async def test_a_transient_failure_is_retried_with_backoff_until_retries_run_out(
    db, db_file, monkeypatch, caplog
):
    caplog.set_level("INFO", logger="reflowfy")
    errors: List[BaseException] = [DestinationError("kafka", "down %d" % i) for i in range(3)]
    _register(monkeypatch, _Destination(errors))
    retry = JobRetryConfig(max_retries=2, backoff_seconds=30, multiplier=2)
    scheduled_before = _metric("retry_scheduled")
    failed_before = _failed_metric("DestinationError")

    assert await _run(db_file, _payload(retry)) is False

    job = _job(db)
    assert job.state == "pending"
    assert job.attempts == 0  # each retry gets the full lease budget again
    assert job.completed_at is None
    assert job.next_attempt_at is not None
    assert 25 <= (job.next_attempt_at - _now()).total_seconds() <= 31
    assert "down 0" in (job.error_message or "")
    assert job.stats is not None
    assert job.stats["retry_count"] == 1
    assert job.stats["retry_scheduled"] is True and job.stats["retry_in_seconds"] == 30.0
    (entry,) = job.stats["error_history"]
    assert {k: entry[k] for k in ("type", "message")} == {
        "type": "DestinationError",
        "message": "Destination 'kafka' error: down 0",
    }
    # When it failed, so the job view can show the retries in time.
    assert abs((datetime.fromisoformat(entry["at"]) - _now()).total_seconds()) < 60
    assert _metric("retry_scheduled") == scheduled_before + 1
    assert _failed_metric("DestinationError") == failed_before  # not a final failure
    assert "Job failed (DestinationError), retry 1/2 in 30s" in caplog.text

    # An old message delivered again before the backoff passed is not run.
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        assert await executor._claim_job("j") == "pending"
    finally:
        await executor.close()

    _make_due(db)
    assert await _run(db_file, _payload(retry)) is False
    job = _job(db)
    assert job.state == "pending" and job.stats["retry_count"] == 2
    assert 55 <= (job.next_attempt_at - _now()).total_seconds() <= 61  # 30 * 2
    assert len(job.stats["error_history"]) == 2

    _make_due(db)
    assert await _run(db_file, _payload(retry)) is False
    job = _job(db)
    assert job.state == "failed"
    assert job.next_attempt_at is None  # cleared by the claim
    assert job.completed_at is not None
    assert job.stats["retry_count"] == 2
    assert "retry_scheduled" not in job.stats
    assert [h["message"][-6:] for h in job.stats["error_history"]] == [
        "down 0",
        "down 1",
        "down 2",
    ]
    assert _failed_metric("DestinationError") == failed_before + 1
    assert "not retried: 2 retries used" in caplog.text


async def test_a_retried_job_that_succeeds_completes(db, db_file, monkeypatch):
    destination = _Destination([TimeoutError("slow")])
    _register(monkeypatch, destination)
    retry = JobRetryConfig(max_retries=1, backoff_seconds=0)

    assert await _run(db_file, _payload(retry)) is False
    assert _job(db).state == "pending"
    _make_due(db)
    assert await _run(db_file, _payload(retry)) is True

    job = _job(db)
    assert job.state == "completed"
    assert destination.sent == [{"id": 1}]
    # The run that succeeded keeps the retry history of the runs before it, so a job
    # that needed a retry does not look like one that worked first time.
    assert job.stats["retry_count"] == 1
    assert [h["type"] for h in job.stats["error_history"]] == ["TimeoutError"]
    assert "retry_scheduled" not in job.stats
    assert "error_type" not in job.stats  # the final run did not fail


async def test_a_failed_run_keeps_its_trace_id_after_a_retry_that_was_not_kept(
    db, db_file, monkeypatch
):
    decided = iter([("a" * 32, True), ("a" * 32, True), ("b" * 32, False)])
    monkeypatch.setattr(job_stats_mod, "decide_job_trace", lambda **_: next(decided))
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))
    retry = JobRetryConfig(max_retries=2, backoff_seconds=30)
    assert await _run(db_file, _payload(retry)) is False
    _make_due(db)
    assert await _run(db_file, _payload(retry)) is True
    stats = _job(db).stats
    assert (stats["trace_id"], stats["trace_kept"]) == ("b" * 32, False)
    assert [h["trace_id"] for h in stats["error_history"]] == ["a" * 32]


async def test_a_failed_runs_dropped_trace_is_not_named(db, db_file, monkeypatch):
    """With REFLOWFY_TRACE_KEEP_ERRORS=false there may be nothing to open."""
    monkeypatch.setattr(job_stats_mod, "decide_job_trace", lambda **_: ("a" * 32, False))
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))
    await _run(db_file, _payload(JobRetryConfig(max_retries=2, backoff_seconds=30)))
    [entry] = _job(db).stats["error_history"]
    assert "trace_id" not in entry


async def test_a_retried_job_sees_its_retry_count(db, db_file, monkeypatch):
    # The manager plans every job as a first attempt; a job job_retry sent again must
    # still tell its hooks so (retry_count/is_retry used to stay 0/False).
    seen: List[Dict[str, Any]] = []
    destination = _Destination([TimeoutError("slow"), TimeoutError("slow")])
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [],
        define_destination=lambda records, params: (
            seen.append({k: params[k] for k in ("retry_count", "is_retry")}) or destination
        ),
    )
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipe)
    retry = JobRetryConfig(max_retries=2, backoff_seconds=0)

    assert await _run(db_file, _payload(retry)) is False
    _make_due(db)
    assert await _run(db_file, _payload(retry)) is False
    _make_due(db)
    assert await _run(db_file, _payload(retry)) is True

    assert seen == [
        {"retry_count": 0, "is_retry": False},
        {"retry_count": 1, "is_retry": True},
        {"retry_count": 2, "is_retry": True},
    ]


async def test_without_job_retry_the_retry_count_is_not_passed_on(db, db_file, monkeypatch):
    seen: List[Dict[str, Any]] = []
    destination = _Destination([])
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [],
        define_destination=lambda records, params: seen.append(dict(params)) or destination,
    )
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipe)

    db.query(Job).update({"stats": {"retry_count": 2}})
    db.commit()

    assert await _run(db_file, _payload(None)) is True
    assert seen[0]["retry_count"] == 0 and seen[0]["is_retry"] is False


async def test_an_error_that_is_not_retried_fails_at_once(db, db_file, monkeypatch, caplog):
    caplog.set_level("INFO", logger="reflowfy")
    _register(monkeypatch, _Destination([KeyError("missing")]))

    assert await _run(db_file, _payload(JobRetryConfig())) is False

    job = _job(db)
    assert job.state == "failed"
    assert job.stats["retry_count"] == 0
    assert job.stats["error_history"][0]["type"] == "KeyError"
    assert "not retried: KeyError is in never_retry" in caplog.text


async def test_without_job_retry_a_failure_is_final_as_before(db, db_file, monkeypatch):
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))

    assert await _run(db_file, _payload(None)) is False

    job = _job(db)
    assert job.state == "failed"
    assert "retry_count" not in job.stats and "error_history" not in job.stats


async def test_a_failed_health_check_is_retried_as_a_destination_error(db, db_file, monkeypatch):
    _register(monkeypatch, _Destination([], healthy=False))

    assert await _run(db_file, _payload(JobRetryConfig(backoff_seconds=5))) is False

    job = _job(db)
    assert job.state == "pending"
    assert job.stats["error_history"][0]["type"] == "DestinationUnhealthy"


async def test_no_retry_once_the_execution_has_ended(db, db_file, monkeypatch, caplog):
    """A job of a cancelled (or force-failed) execution is not put back in the queue:
    nothing would ever send it again."""
    db.query(Execution).update({"state": "cancelled"})
    db.commit()
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))
    scheduled_before = _metric("retry_scheduled")

    assert await _run(db_file, _payload(JobRetryConfig())) is False

    job = _job(db)
    assert job.state == "failed"
    assert job.next_attempt_at is None
    assert job.stats["retry_count"] == 0
    assert _metric("retry_scheduled") == scheduled_before


async def test_an_unreadable_config_is_ignored(db, db_file, monkeypatch, caplog):
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))
    payload = _payload(None)
    payload["metadata"]["job_retry"] = {"max_retries": "many"}

    assert await _run(db_file, payload) is False

    assert _job(db).state == "failed"
    assert "unreadable job_retry" in caplog.text


async def test_earlier_retries_are_unknown_when_the_claim_failed(monkeypatch, caplog):
    executor = WorkerExecutor(database_url="postgresql://x/y")

    def broken() -> Any:
        raise RuntimeError("database down")

    monkeypatch.setattr(executor, "_async_session", broken)
    stats = JobStats()
    assert await executor._claim_job("j", stats) is None  # runs it unclaimed
    assert stats.earlier is None
    assert "Could not claim job" in caplog.text


async def test_no_retry_is_scheduled_when_earlier_retries_cannot_be_read(
    db, db_file, monkeypatch, caplog
):
    """Counting from zero here made every failure retry 1: max_retries was never hit."""
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")

    claim = executor._claim_job

    async def unreadable(job_id: str, stats: JobStats) -> Any:
        blocked = await claim(job_id, stats)
        stats.earlier = None
        return blocked

    monkeypatch.setattr(executor, "_claim_job", unreadable)
    try:
        assert await executor.execute_job(_payload(JobRetryConfig(max_retries=5))) is False
    finally:
        await executor.close()

    job = _job(db)
    assert job.state == "failed"
    assert not job.stats.get("retry_scheduled")
    assert "earlier retries could not be read" in caplog.text
    # The history it could not read is lost; this failure is kept, without a time
    # (the database's could not be read, and this process's clock is not stamped).
    (entry,) = job.stats["error_history"]
    assert entry["type"] == "DestinationError"
    assert "at" not in entry


async def test_previous_retries_ignore_malformed_stats(db, db_file):
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:

        async def read() -> Any:
            db.query(Job).update({"state": "dispatched"})
            db.commit()
            stats = JobStats()
            assert await executor._claim_job("j", stats) is None
            assert (earlier := stats.earlier) is not None
            assert abs((datetime.fromisoformat(earlier.time_now()) - _now()).total_seconds()) < 60
            return earlier.retries, earlier.error_history

        assert await read() == (0, [])  # no stats yet
        db.query(Job).update(
            {"stats": {"retry_count": True, "error_history": ["x", {"type": "A", "message": ""}]}}
        )
        db.commit()
        assert await read() == (0, [{"type": "A", "message": ""}])
        db.query(Job).update({"stats": {"retry_count": 3, "error_history": "x"}})
        db.commit()
        assert await read() == (3, [])
    finally:
        await executor.close()


def test_retry_fields_stay_out_of_stats_without_job_retry() -> None:
    stats = JobStats().to_dict()
    assert not {"retry_count", "error_history", "retry_scheduled"} & set(stats)


async def test_a_first_time_success_with_job_retry_has_no_retry_fields(db, db_file, monkeypatch):
    _register(monkeypatch, _Destination([]))
    assert await _run(db_file, _payload(JobRetryConfig())) is True
    assert "retry_count" not in (_job(db).stats or {})


async def test_a_failed_job_stores_its_error_type(db, db_file, monkeypatch):
    _register(monkeypatch, _Destination([DestinationError("kafka", "down")]))
    assert await _run(db_file, _payload(None)) is False
    assert _job(db).stats["error_type"] == "DestinationError"


async def test_a_hook_error_is_counted_under_its_own_type_not_pipeline_error(
    db, db_file, monkeypatch
):
    # pipeline_step wraps what escapes define_destination in a plain PipelineError; the
    # job used to be counted as PipelineError, whatever had failed.
    def define_destination(records: Any, params: Any) -> Any:
        raise ConnectionError("sink unreachable")

    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [],
        define_destination=define_destination,
    )
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipe)
    before = _failed_metric("ConnectionError")
    retry = JobRetryConfig(max_retries=1, backoff_seconds=1)

    assert await _run(db_file, _payload(retry)) is False

    stats = _job(db).stats
    assert stats["error_type"] == "ConnectionError"
    assert "define_destination" in stats["error"]  # the message still names the step
    assert stats["error_history"][0]["type"] == "ConnectionError"
    assert _job(db).state == "pending"  # retried: ConnectionError is in retry_on
    _make_due(db)
    assert await _run(db_file, _payload(retry)) is False
    assert _failed_metric("ConnectionError") == before + 1


# ----- manager side ---------------------------------------------------------------------


def test_a_scheduled_retry_is_not_dispatched_before_its_time(db):
    manager = JobManager(db)
    db.query(Job).update({"state": "pending", "next_attempt_at": _now() + timedelta(minutes=5)})
    db.commit()
    assert manager.get_pending_jobs("e", limit=10) == []
    assert manager.count_scheduled_retries("e") == 1

    db.query(Job).update({"next_attempt_at": _now() - timedelta(seconds=1)})
    db.commit()
    assert [j.job_id for j in manager.get_pending_jobs("e", limit=10)] == ["j"]
    assert manager.count_scheduled_retries("e") == 0


def test_marking_a_send_dispatched_leaves_a_retry_scheduled_after_it_pending(db):
    """A fast worker ran the message and scheduled a retry before the manager marked
    the send: marked dispatched, the retry would wait out the dispatch lease."""
    manager = JobManager(db)
    sent_after = _now()
    db.query(Job).update({"state": "pending", "next_attempt_at": sent_after + timedelta(seconds=1)})
    db.commit()
    manager.mark_jobs_dispatched(["j"], sent_after=sent_after)
    job = _job(db)
    assert job.state == "pending" and job.next_attempt_at is not None

    # A due retry being sent now is marked, and its next_attempt_at cleared.
    manager.mark_jobs_dispatched(["j"], sent_after=sent_after + timedelta(seconds=2))
    job = _job(db)
    assert job.state == "dispatched" and job.next_attempt_at is None


def test_retry_failed_makes_the_job_due_now(db):
    """Not NULL: the failed attempt's send, not marked yet, would mark the requeued job
    dispatched, which nothing has sent again, and it waited an hour."""
    before = _now()
    db.query(Job).update({"state": "failed", "next_attempt_at": before + timedelta(hours=1)})
    db.commit()
    manager = JobManager(db)
    assert manager.requeue_failed("e") == 1
    assert [job.job_id for job in manager.get_pending_jobs("e", 10)] == [_job(db).job_id]

    manager.mark_jobs_dispatched([_job(db).job_id], sent_after=before - timedelta(seconds=1))
    assert _job(db).state == "pending"
    manager.mark_jobs_dispatched([_job(db).job_id], sent_after=_now() + timedelta(seconds=1))
    assert _job(db).state == "dispatched"


class _FlakyLocalDispatcher(LocalDispatcher):
    def _create_executor(self) -> WorkerExecutor:
        return WorkerExecutor(database_url=self.url)


def test_local_mode_retries_a_job_and_the_execution_waits_for_it(db, db_file, monkeypatch):
    """End to end in local mode: the job fails, is retried by the drive loop once due,
    succeeds, and only then does the execution complete."""
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 0.05)
    destination = _Destination([ConnectionResetError("reset")])
    _register(monkeypatch, destination)
    db.query(Job).update(
        {
            "state": "pending",
            "job_payload": _payload(JobRetryConfig(max_retries=1, backoff_seconds=0.3)),
        }
    )
    db.commit()
    dispatcher = _FlakyLocalDispatcher(RateLimiter(db))
    dispatcher.url = f"sqlite+aiosqlite:///{db_file}"  # type: ignore[attr-defined]
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), dispatcher)

    dispatched, completed, failed = runner._drive_execution("e", PIPE, None)

    assert (completed, failed) == (1, 0)
    db.expire_all()
    assert db.query(Execution).one().state == "completed"
    job = _job(db)
    assert job.state == "completed"
    assert destination.sent == [{"id": 1}]


def test_local_mode_sends_nothing_while_the_backoff_runs(db, monkeypatch):
    """The drive loop does not complete, and does not send, while a retry waits."""
    db.query(Job).update({"state": "pending", "next_attempt_at": _now() + timedelta(hours=1)})
    db.commit()
    sent: List[Any] = []

    class _Recorder(LocalDispatcher):
        async def dispatch_jobs_batch(self, jobs, *args: Any, **kwargs: Any) -> int:
            sent.extend(jobs)
            return len(jobs)

    runner = PipelineRunner(ExecutionManager(db), JobManager(db), _Recorder(RateLimiter(db)))
    track = {"finished": -1.0, "progress_at": 0.0, "warned_at": 0.0, "lease_checked_at": 0.0}
    monkeypatch.setattr(loop_mod, "CHECKPOINT_POLL_INTERVAL", 0)
    runner.execution_manager.claim_driver("e", "me", 60)
    for _ in range(3):
        assert asyncio.run(runner._drive_step("e", PIPE, None, "k", "me", track)) is None
    assert sent == []
    assert _job(db).state == "pending"
