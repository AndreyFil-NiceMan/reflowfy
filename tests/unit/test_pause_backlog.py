"""Pausing an execution pauses its backlog on the workers too.

In distributed mode the manager may have sent the whole backlog to Kafka (up to
MAX_IN_FLIGHT_JOBS) within seconds, so a pause that only stopped its sends let the
workers carry on. The claim now hands a job of a paused execution back to ``pending``,
unstarted, and ``/resume``'s loop sends it again.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine

from reflowfy.observability import metrics
from reflowfy.store.models import Base, Execution, Job
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_store import PAUSED_EXECUTION


async def _db(tmp_path: Any, execution_state: str, job_state: str) -> str:
    url = f"sqlite+aiosqlite:///{tmp_path}/w.db"
    engine = create_async_engine(url)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(
            Execution.__table__.insert().values(
                execution_id="e",
                pipeline_name="p",
                state=execution_state,
                created_at=now,
                updated_at=now,
            )
        )
        await conn.execute(
            Job.__table__.insert().values(
                job_id="j",
                execution_id="e",
                job_payload={},
                state=job_state,
                attempts=0,
                created_at=now,
                updated_at=now,
            )
        )
    await engine.dispose()
    return url


async def _job(url: str) -> Dict[str, Any]:
    engine = create_async_engine(url)
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                select(Job.state, Job.attempts, Job.claimed_by).where(Job.job_id == "j")
            )
        ).one()
    await engine.dispose()
    return {"state": row[0], "attempts": row[1], "claimed_by": row[2]}


@pytest.mark.real_claim
@pytest.mark.parametrize("job_state", ["dispatched", "pending"])
async def test_a_job_of_a_paused_execution_is_handed_back_unstarted(tmp_path, job_state):
    url = await _db(tmp_path, "paused", job_state)
    worker = WorkerExecutor(database_url=url)
    try:
        assert await worker._claim_job("j") == PAUSED_EXECUTION
    finally:
        await worker.close()
    assert await _job(url) == {"state": "pending", "attempts": 0, "claimed_by": None}


@pytest.mark.real_claim
async def test_a_handed_back_job_is_not_marked_dispatched_by_the_sends_that_preceded_it(
    tmp_path,
):
    # The loop sends a chunk, /pause lands, a worker takes one of those messages and hands
    # the job back before the loop's grouped mark: marked dispatched, it waited out the
    # hour-long dispatch lease after /resume, and the run could not end before.
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from reflowfy.reflow_manager.job_manager import JobManager

    url = await _db(tmp_path, "paused", "pending")
    sent_after = datetime.now(timezone.utc).replace(tzinfo=None)
    worker = WorkerExecutor(database_url=url)
    try:
        assert await worker._claim_job("j") == PAUSED_EXECUTION
    finally:
        await worker.close()

    engine = create_engine(url.replace("+aiosqlite", ""))
    with sessionmaker(bind=engine)() as db:
        JobManager(db).mark_jobs_dispatched(["j"], sent_after=sent_after)
        assert (await _job(url))["state"] == "pending"
        db.query(Execution).update({"state": "running"})  # /resume
        db.commit()
        assert [job.job_id for job in JobManager(db).get_pending_jobs("e", 10)] == ["j"]
    engine.dispose()

    # The same race with the message still in Kafka (no worker took it, no
    # next_attempt_at): only the paused check keeps the job pending.
    still_in_kafka = tmp_path / "still_in_kafka"
    still_in_kafka.mkdir()
    assert await _mark_paused_job(still_in_kafka, sent_after) == "pending"


@pytest.mark.real_claim
@pytest.mark.parametrize("job_state", ["dispatched", "pending"])
async def test_a_resume_landing_during_the_claim_never_strands_the_job(tmp_path, job_state):
    # The claim was refused (paused) and /resume committed before the hand-back looked at
    # the state again: neither matched, the job was skipped as a redelivery, and the loop's
    # mark left it dispatched for the hour-long dispatch lease; the run hung one job short.
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker

    from reflowfy.reflow_manager.job_manager import JobManager

    url = await _db(tmp_path, "paused", job_state)
    sent_after = datetime.now(timezone.utc).replace(tzinfo=None)
    worker = WorkerExecutor(database_url=url)
    resumed: List[str] = []
    async with worker._async_session() as db:
        engine = db.get_bind()

    @event.listens_for(engine, "after_cursor_execute")
    def resume_after_the_first_write(conn: Any, _cursor: Any, sql: str, *_: Any) -> None:
        if sql.startswith("UPDATE jobs") and not resumed:
            resumed.append(sql)
            conn.exec_driver_sql("UPDATE executions SET state = 'running'")

    try:
        blocked_by = await worker._claim_job("j")
    finally:
        await worker.close()
    assert resumed
    assert blocked_by == PAUSED_EXECUTION  # decided once, by what the claim itself saw

    sync_engine = create_engine(url.replace("+aiosqlite", ""))
    with sessionmaker(bind=sync_engine)() as session:
        jobs = JobManager(session)
        jobs.mark_jobs_dispatched(["j"], sent_after=sent_after)
        assert [job.job_id for job in jobs.get_pending_jobs("e", 10)] == ["j"]  # sent again
    sync_engine.dispose()


@pytest.mark.real_claim
async def test_a_running_execution_still_claims(tmp_path):
    url = await _db(tmp_path, "running", "dispatched")
    worker = WorkerExecutor(database_url=url)
    try:
        assert await worker._claim_job("j") is None
    finally:
        await worker.close()
    assert (await _job(url))["state"] == "running"


@pytest.mark.real_claim
async def test_a_finished_job_of_a_paused_execution_is_a_redelivery(tmp_path):
    url = await _db(tmp_path, "paused", "completed")
    worker = WorkerExecutor(database_url=url)
    try:
        assert await worker._claim_job("j") == "completed"
    finally:
        await worker.close()
    assert (await _job(url))["state"] == "completed"


async def test_the_message_is_skipped_counted_and_commits(monkeypatch):
    from reflowfy.core.registry import pipeline_registry

    pipe = SimpleNamespace(
        name="p",
        define_transformations=lambda r, p: [],
        define_destination=lambda r, p: (_ for _ in ()).throw(AssertionError("ran")),
    )
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipe)
    worker = WorkerExecutor(database_url="postgresql://x/y")
    monkeypatch.setattr(worker, "_claim_job", AsyncMock(return_value=PAUSED_EXECUTION))
    update = AsyncMock()
    monkeypatch.setattr(worker, "_update_job_in_db", update)
    seen: List[Any] = []
    record = WorkerExecutor.record_job_metrics

    def record_and_keep(p: str, s: Any) -> None:
        seen.append(s)
        record(p, s)

    monkeypatch.setattr(WorkerExecutor, "record_job_metrics", staticmethod(record_and_keep))
    before = metrics.jobs_processed_total.labels(pipeline="p", status="paused")._value.get()

    ok = await worker.execute_job(
        {"schema_version": 2, "execution_id": "e", "job_id": "j", "pipeline_name": "p"}
    )

    assert ok is True  # commit the offset: resume sends the job again
    update.assert_not_awaited()  # the row stays pending, as the claim left it
    [stats] = seen
    assert stats.paused and stats.outcome == metrics.JobOutcome.PAUSED
    # Counted by the executor's own recording, not by the test.
    assert (
        metrics.jobs_processed_total.labels(pipeline="p", status="paused")._value.get()
        == before + 1
    )


async def _mark_paused_job(tmp_path: Any, sent_after: Any) -> str:
    # /pause lands between the send and the loop's grouped mark, and no worker has taken
    # the message yet: the job has no next_attempt_at, so only the paused check keeps it
    # pending (marked dispatched it would wait out the dispatch lease after /resume).
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from reflowfy.reflow_manager.job_manager import JobManager

    url = await _db(tmp_path, "paused", "pending")
    engine = create_engine(url.replace("+aiosqlite", ""))
    with sessionmaker(bind=engine)() as db:
        assert db.query(Job.next_attempt_at).filter(Job.job_id == "j").scalar() is None
        JobManager(db).mark_jobs_dispatched(["j"], sent_after=sent_after)
    engine.dispose()
    return str((await _job(url))["state"])


@pytest.mark.real_claim
async def test_a_paused_runs_job_still_in_kafka_is_not_marked_dispatched(tmp_path):
    sent_after = datetime.now(timezone.utc).replace(tzinfo=None)
    assert await _mark_paused_job(tmp_path, sent_after) == "pending"


@pytest.mark.real_claim
async def test_a_paused_runs_job_is_not_marked_dispatched_without_a_send_time(tmp_path):
    assert await _mark_paused_job(tmp_path, None) == "pending"


@pytest.mark.real_claim
async def test_a_running_runs_sent_job_is_marked_dispatched(tmp_path):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from reflowfy.reflow_manager.job_manager import JobManager

    url = await _db(tmp_path, "running", "pending")
    sent_after = datetime.now(timezone.utc).replace(tzinfo=None)
    engine = create_engine(url.replace("+aiosqlite", ""))
    with sessionmaker(bind=engine)() as db:
        JobManager(db).mark_jobs_dispatched(["j"], sent_after=sent_after)
        assert (await _job(url))["state"] == "dispatched"
    engine.dispose()
