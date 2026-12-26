"""Dedup against a job that is still running (enable_duplicate_records=False).

A claim is taken before the send, so it proves nothing until its job ends. An overlapping
job used to drop the claimed records and finish; when the first job then failed, no job was
left to send them. Now it waits for that job's outcome. Real worker, real (SQLite) rows.
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, List

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from reflowfy import SkipRecord, transformation
from reflowfy.core.exceptions import PermanentDestinationError
from reflowfy.execution.content_dedup import SENT, RecordsInFlight, claim_record_hashes
from reflowfy.observability import metrics
from reflowfy.store.models import Execution, FailedRecord, Job, JobRecordChunk, ProcessedRecord
from reflowfy.worker import job_store, record_claims
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.record_claims import Claimed

# As pytest names it (no package here): a second name would register its steps twice.
import test_record_rate_parking as parking_tests

pytestmark = pytest.mark.real_claim

PIPE = parking_tests.PIPE
_events = parking_tests._events
_ids = parking_tests._ids
_job = parking_tests._job
_payload = parking_tests._payload
_propagate_logs = parking_tests._propagate_logs
_register = parking_tests._register
_run = parking_tests._run
_Sent = parking_tests._Sent
_short_slices = parking_tests._short_slices
db = parking_tests.db
db_file = parking_tests.db_file


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _add_job(db: Any, job_id: str, state: str = "pending", execution_id: str = "e") -> None:
    if execution_id != "e":
        db.add(Execution(execution_id=execution_id, pipeline_name=PIPE, state="running"))
    db.add(
        Job(
            job_id=job_id,
            execution_id=execution_id,
            job_payload={},
            batch_number=1,
            state=state,
            updated_at=_now(),
        )
    )
    db.commit()


def _set(db: Any, model: Any, **values: Any) -> None:
    db.expire_all()
    db.query(model[0]).filter(model[1]).update(values)
    db.commit()


def _due(db: Any, job_id: str = "j") -> None:
    """The wait has passed: what the drive loop's next send finds."""
    _set(db, (Job, Job.job_id == job_id), next_attempt_at=None)


def _claims(db: Any) -> List[str]:
    db.expire_all()
    return sorted(c.job_id for c in db.query(ProcessedRecord).all())


def _small(records: int) -> Any:
    return _payload(records=records, rate=None, dedup_check=True)


@pytest.fixture
def no_limit(db):
    from reflowfy.store.models import RateLimitState

    db.query(RateLimitState).delete()
    db.commit()


class _RunsAnotherFirst(_Sent):
    """While it sends, an overlapping job runs; then this send fails, or not."""

    def __init__(self, other: Any, error: Any = None) -> None:
        super().__init__()
        self.other, self.boom = other, error

    async def send(self, records: List[Any], metadata: Any = None) -> None:
        other, self.other = self.other, None
        if other is None:
            return await super().send(records, metadata)
        await other()
        if self.boom is not None:
            raise self.boom
        await super().send(records, metadata)


async def test_records_of_a_run_that_then_fails_are_sent_by_the_overlapping_one(
    db, db_file, no_limit, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    waiting = metrics.jobs_processed_total.labels(pipeline=PIPE, status="dedup_waiting")._value
    before = waiting.get()
    _add_job(db, "first", execution_id="e1")
    destination = _RunsAnotherFirst(
        lambda: _run(db_file, _small(4)), PermanentDestinationError("api", "HTTP 400")
    )
    _register(monkeypatch, destination)

    assert await _run(db_file, {**_small(3), "execution_id": "e1"}, job_id="first") is False
    assert _job(db, "first").state == "failed"

    # The overlapping job neither dropped 0..2 nor sent 3 on its own: it went back to wait.
    job = _job(db)
    assert (job.state, job.attempts, destination.sent) == ("pending", 0, [])
    assert job.next_attempt_at > _now() - timedelta(seconds=5)
    assert job.stats == {"dedup_waits": 1}
    assert waiting.get() == before + 1
    (log,) = _events(caplog, "dedup_waiting")
    assert getattr(log, "records_in_flight") == 3 and getattr(log, "held_by") == ["first"]

    _due(db)
    assert await _run(db_file, _small(4)) is True
    assert _ids(destination.sent) == [0, 1, 2, 3]
    job = _job(db)
    assert job.state == "completed"
    assert (job.stats["dedup_waits"], job.stats["records_deduplicated"]) == (1, 0)


async def test_records_of_a_run_that_then_completes_are_dropped(
    db, db_file, no_limit, monkeypatch
) -> None:
    _add_job(db, "first")
    destination = _RunsAnotherFirst(lambda: _run(db_file, _small(4)))
    _register(monkeypatch, destination)
    assert await _run(db_file, _small(3), job_id="first") is True

    _due(db)
    assert await _run(db_file, _small(4)) is True
    assert _ids(destination.sent) == [0, 1, 2, 3]  # each once
    assert _job(db).stats["records_deduplicated"] == 3


async def test_each_wait_is_longer_up_to_the_cap(db, db_file, no_limit, monkeypatch) -> None:
    monkeypatch.setattr(job_store.random, "uniform", lambda low, high: high)
    _add_job(db, "first", state="running")
    _register(monkeypatch, _Sent())
    await _hold(db_file, "first", 2)
    # The delay as written, not measured: how long the run itself takes is no part of it.
    delays: list[float] = []
    queued = job_store.queued
    monkeypatch.setattr(job_store, "queued", lambda delay: delays.append(delay) or queued(delay))
    for _ in range(7):
        _due(db)
        await _run(db_file, _small(2))
    assert delays == [1, 2, 4, 8, 16, 30, 30]
    assert _job(db).stats["dedup_waits"] == 7


async def _hold(db_file: str, job_id: str, records: int, first: int = 0) -> None:
    """``job_id`` claims those records as a worker does, and gets no further."""
    from reflowfy.execution.content_dedup import compute_record_hash, destination_identity

    where = destination_identity(_Sent())
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    try:
        await claim_record_hashes(
            async_sessionmaker(engine, expire_on_commit=False),
            [compute_record_hash(PIPE, {"id": i}, where) for i in range(first, records)],
            job_id,
        )
    finally:
        await engine.dispose()


@pytest.mark.parametrize("state", ["failed", "cancelled", "pending", "dispatched"])
async def test_claims_left_by_a_worker_that_died_are_taken_over(
    db, db_file, no_limit, monkeypatch, state
) -> None:
    """Held until the retention sweep, they blocked those records for 24 hours."""
    _add_job(db, "dead", state="running")
    await _hold(db_file, "dead", 2)
    _set(db, (Job, Job.job_id == "dead"), state=state)
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _small(3)) is True
    assert _ids(destination.sent) == [0, 1, 2]
    assert _claims(db) == ["j"] * 3


@pytest.mark.parametrize("state", ["failed", "paused"])
@pytest.mark.parametrize("silent_for, sent", [(0, []), (3600, [0, 1])])
async def test_a_running_job_nothing_sweeps_counts_while_it_has_a_heartbeat(
    db, db_file, no_limit, monkeypatch, silent_for, sent, state
) -> None:
    """Only a running execution's loop sweeps leases: elsewhere a dead job stays running."""
    _add_job(db, "first", state="running", execution_id="e1")
    await _hold(db_file, "first", 2)
    _set(db, (Execution, Execution.execution_id == "e1"), state=state)
    _set(db, (Job, Job.job_id == "first"), updated_at=_now() - timedelta(seconds=silent_for))
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _small(2)) is True
    assert _ids(destination.sent) == sent


async def test_a_job_that_waits_claims_nothing(db, db_file) -> None:
    _add_job(db, "first", state="running")
    await _hold(db_file, "first", 2)
    with pytest.raises(RecordsInFlight) as busy:
        await _hold(db_file, "j", 5)
    assert (busy.value.records, busy.value.job_ids) == (2, ["first"])
    assert _claims(db) == ["first"] * 2  # 2..4 were free, and still are


async def test_the_slices_a_parked_job_sent_stay_sent_when_it_fails(
    db, db_file, monkeypatch
) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload(dedup_check=True)) is True  # 0..4, parked
    assert _claims(db) == [SENT] * 5
    _set(db, (Job, Job.job_id == "j"), state="failed")

    from reflowfy.store.models import RateLimitState

    db.query(RateLimitState).delete()
    _add_job(db, "next")
    assert await _run(db_file, _small(12), job_id="next") is True
    assert _ids(destination.sent) == list(range(12))
    assert _job(db, "next").stats["records_deduplicated"] == 5


async def test_a_parked_job_waits_with_its_plan_and_figures(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    _add_job(db, "first", state="running")
    await _hold(db_file, "first", 2)
    payload = _payload(dedup_check=True)
    assert await _run(db_file, payload) is True
    job = _job(db)
    assert (job.state, job.parked_sent, destination.sent) == ("pending", 0, [])
    assert job.parked_records is not None
    assert (job.stats["records_input"], job.stats["records_output"]) == (12, 0)

    # A later slice failed and was scheduled again: waiting must not refill its retries.
    retried = {"retry_count": 1, "error_history": [{"type": "X", "message": "y"}]}
    _set(db, (Job, Job.job_id == "j"), stats={**job.stats, **retried}, next_attempt_at=None)
    assert await _run(db_file, payload) is True
    job = _job(db)
    assert {key: job.stats[key] for key in retried} == retried

    _set(db, (Job, Job.job_id == "first"), state="completed")
    for _ in range(3):
        _due(db)
        assert await _run(db_file, payload) is True
    job = _job(db)
    assert job.state == "completed"
    assert _ids(destination.sent) == list(range(2, 12))
    assert (job.stats["records_input"], job.stats["records_output"]) == (12, 10)
    assert (job.stats["records_deduplicated"], job.stats["dedup_waits"]) == (2, 2)


async def test_a_job_whose_execution_ended_does_not_wait(db, db_file, monkeypatch, caplog) -> None:
    caplog.set_level(logging.INFO)
    _register(monkeypatch, _Sent())
    _add_job(db, "first", state="running", execution_id="e1")
    await _hold(db_file, "first", 2)
    _set(db, (Execution, Execution.execution_id == "e"), state="failed")
    failed = {"transformation": "t", "error_type": "E", "error_message": "m", "size_bytes": 9}
    db.add(FailedRecord(job_id="o", position=4, execution_id="e", retry_job_id="j", **failed))
    db.commit()
    assert await _run(db_file, _payload(dedup_check=True)) is True
    job = _job(db)
    assert (job.state, job.parked_sent, job.parked_records) == ("cancelled", None, None)
    assert job.next_attempt_at is None
    assert db.query(JobRecordChunk).count() == 0
    assert _events(caplog, "job_cancelled") and not _events(caplog, "dedup_waiting")
    # The failed records it was to run again wait again: it sent none.
    assert db.query(FailedRecord).one().retry_job_id is None
    assert db.query(Execution).filter_by(execution_id="e").one().records_failed == 1


async def test_nor_are_records_given_back_that_it_may_have_sent(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    _add_job(db, "first", state="running", execution_id="e1")
    await _hold(db_file, "first", 7, first=5)  # in the second slice
    failed = {"transformation": "t", "error_type": "E", "error_message": "m", "size_bytes": 9}
    db.add(FailedRecord(job_id="o", position=4, execution_id="e", retry_job_id="j", **failed))
    db.commit()
    assert await _run(db_file, _payload(dedup_check=True)) is True
    assert (_job(db).state, _ids(destination.sent)) == ("pending", list(range(5)))
    _set(db, (Execution, Execution.execution_id == "e"), state="failed")
    _due(db)
    assert await _run(db_file, _payload(dedup_check=True)) is True
    assert (_job(db).state, _ids(destination.sent)) == ("cancelled", list(range(5)))
    assert db.query(FailedRecord).one().retry_job_id == "j"


async def test_a_slice_sent_as_its_run_was_cancelled_stays_sent(db, db_file, monkeypatch) -> None:
    destination = _RunsAnotherFirst(None)

    async def cancel() -> None:
        _set(db, (Execution, Execution.execution_id == "e"), state="cancelled")

    destination.other = cancel
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload(dedup_check=True)) is True
    assert _job(db).state == "cancelled" and _ids(destination.sent) == list(range(5))

    from reflowfy.store.models import RateLimitState

    db.query(RateLimitState).delete()
    _add_job(db, "next", execution_id="e1")
    payload = {**_small(12), "execution_id": "e1"}
    assert await _run(db_file, payload, job_id="next") is True
    assert _ids(destination.sent) == list(range(12))


@pytest.mark.parametrize("code, state", [("40P01", "pending"), ("42P01", "failed")])
async def test_a_deadlock_over_claims_waits_and_other_errors_fail(
    db, db_file, no_limit, monkeypatch, code, state
) -> None:
    class _Refused(Exception):
        sqlstate = code

    async def refuse(*_: Any) -> None:
        raise DBAPIError("INSERT", {}, _Refused())

    monkeypatch.setattr(record_claims, "claim_record_hashes", refuse)
    destination = _Sent()
    _register(monkeypatch, destination)
    await _run(db_file, _small(2))
    assert (_job(db).state, destination.sent) == (state, [])


async def test_a_job_taken_over_meanwhile_is_left_alone(
    db, db_file, no_limit, monkeypatch, caplog
) -> None:
    _register(monkeypatch, _Sent())
    _add_job(db, "first", state="running")
    await _hold(db_file, "first", 2)
    real = WorkerExecutor._claim_or_wait

    async def lose_the_job(self: Any, job_id: str, *args: Any) -> Any:
        _set(db, (Job, Job.job_id == job_id), claimed_by="another delivery")
        return await real(self, job_id, *args)

    monkeypatch.setattr(WorkerExecutor, "_claim_or_wait", lose_the_job)
    assert await _run(db_file, _small(2)) is True
    assert (_job(db).state, _job(db).claimed_by) == ("running", "another delivery")
    assert _events(caplog, "job_claim_lost") and not _events(caplog, "dedup_waiting")


async def test_a_job_that_was_not_claimed_counts_its_waits_from_none() -> None:
    worker = WorkerExecutor(database_url="sqlite+aiosqlite:////no/such/folder/x.db")
    stats = JobStats()
    stats.dedup_waits = 9

    async def claim() -> Claimed:
        return Claimed([], False)

    try:
        assert await worker._claim_or_wait("j", stats, claim) == ([], False)
    finally:
        await worker.close()
    assert stats.dedup_waits == 0


async def test_a_wait_stands_when_the_cleanup_after_it_times_out(
    db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "1")
    destination = _Sent()
    monkeypatch.setattr(destination, "close", lambda: asyncio.sleep(60))
    _register(monkeypatch, destination)
    _add_job(db, "first", state="running")
    await _hold(db_file, "first", 2)
    assert await _run(db_file, _small(2)) is True
    assert _events(caplog, "job_timed_out") and not _events(caplog, "job_failed")
    assert (_job(db).state, _job(db).stats["dedup_waits"]) == ("pending", 1)


async def test_a_waiting_job_stores_no_character_postgresql_refuses(
    db, db_file, monkeypatch
) -> None:
    @transformation("dedup_wait_skips_one", per_record=True)
    def skip_second(record: Any, params: Any) -> Any:
        if record["id"] == 1:
            raise SkipRecord("bad\x00value")
        return record

    @transformation("dedup_wait_whole_batch")  # so the job is transformed whole, not per slice
    def whole(records: Any, params: Any) -> Any:
        return records

    _register(monkeypatch, _Sent(), [skip_second(), whole()])
    _add_job(db, "first", state="running")
    await _hold(db_file, "first", 1)
    assert await _run(db_file, _payload(dedup_check=True)) is True
    assert _job(db).stats["dedup_waits"] == 1
    assert "badvalue" in str(_job(db).stats["record_skip_reasons"])
