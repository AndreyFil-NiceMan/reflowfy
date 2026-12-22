"""Check both storage formats. Set REFLOWFY_TEST_CHUNK_DB to repeat against disposable PostgreSQL."""

import json
import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, event, select
from sqlalchemy.orm import Session

from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.store.models import Base, Execution, Job, JobRecordChunk
from reflowfy.worker import record_chunks
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.parking import JobParking, ParkPlan


@pytest.fixture
async def storage(tmp_path):
    url = os.environ.get("REFLOWFY_TEST_CHUNK_DB", f"sqlite:///{tmp_path / 'chunks.db'}")
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    db = Session(engine)
    job = uuid4().hex
    db.add(Execution(execution_id=job, pipeline_name="chunks", state="running"))
    db.flush()
    db.add(Job(job_id=job, execution_id=job, state="running", job_payload={}, claimed_by="owner"))
    db.commit()
    worker = JobParking(database_url=url.replace("sqlite:", "sqlite+aiosqlite:"))
    try:
        yield worker, db, job
    finally:
        await worker.close()
        db.rollback()
        for model, condition in (
            (JobRecordChunk, JobRecordChunk.job_id == job),
            (Job, Job.job_id == job),
            (Execution, Execution.execution_id == job),
        ):
            db.execute(delete(model).where(condition))
        db.commit()
        db.close()
        engine.dispose()


def test_chunk_sizes(monkeypatch):
    monkeypatch.setattr(record_chunks, "MAX_RECORDS", 2)
    monkeypatch.setattr(record_chunks, "MAX_BYTES", 24)
    parts = list(record_chunks.record_chunks([1, 2, 3, "בבב", 4, 5]))
    assert parts == [(0, [1, 2]), (2, [3]), (3, ["בבב"]), (4, [4, 5])]
    assert all(len(json.dumps(chunk).encode()) <= 24 for _, chunk in parts)


@pytest.mark.parametrize("chunked", [False, True])
async def test_restart_reads_persisted_format_and_requested_window(storage, monkeypatch, chunked):
    worker, db, job = storage
    records = [{"i": i} for i in range(213)]
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "true" if chunked else "false")
    assert await worker._save_park_plan(
        job, "owner", ParkPlan(records, {"p": [9]}, [], records_input=220)
    )
    header = db.get(Job, job).parked_records
    if chunked:
        assert header["records"] == []
        assert [
            v
            for v in db.scalars(
                select(JobRecordChunk.first_record)
                .where(JobRecordChunk.job_id == job)
                .order_by(JobRecordChunk.first_record)
            )
        ] == [0, 100, 200]
    else:
        assert header["records"] == records
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "0" if chunked else "1")
    for start, count in [(0, 1), (99, 4), (203, 80), (12, None)]:
        plan = await worker._load_park_plan(job, start, count)
        assert plan.total == len(records)
        actual = plan.records[start - plan.offset : start - plan.offset + (count or len(records))]
        assert actual == records[start : None if count is None else start + count]
        assert (plan.records_input, plan.runtime_params) == (220, {"p": [9]})
    if chunked:
        assert await worker._load_park_plan(job, 999, 2) is None


@pytest.mark.parametrize("chunked", [False, True])
async def test_resuming_never_unpacks_the_records_in_the_database(storage, monkeypatch, chunked):
    """json_array_elements over the saved plan took PostgreSQL 24 times the plan's size on
    every resume. The column is read as it is, whatever the database."""
    worker, _db, job = storage
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1" if chunked else "0")
    assert await worker._save_park_plan(
        job, "owner", ParkPlan([{"i": i} for i in range(150)], {}, [])
    )
    monkeypatch.setattr(worker._engine.dialect, "name", "postgresql")
    statements = []
    event.listen(
        worker._engine.sync_engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *_: statements.append(statement),
    )

    plan = await worker._load_park_plan(job, 140, 2)

    start = 140 - plan.offset
    assert plan.records[start : start + 2] == [{"i": 140}, {"i": 141}]
    assert plan.total == 150
    assert statements and not any("json_" in s for s in statements), statements
    assert len(statements) == (2 if chunked else 1)
    assert await worker._load_park_plan("no-such-job", 0, 1) is None


async def test_partial_chunk_save_rolls_back_and_fences_replacement(storage, monkeypatch):
    worker, db, job = storage
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")
    assert await worker._save_park_plan(job, "owner", ParkPlan([1, 2, 3], {}, []))
    monkeypatch.setattr(record_chunks, "MAX_RECORDS", 1)
    for plan, error in [
        (ParkPlan([4, 5, "x" * record_chunks.MAX_BYTES], {}, []), record_chunks.ParkChunkTooLarge),
        (
            ParkPlan([6], {"big": "x" * record_chunks.MAX_BYTES}, []),
            record_chunks.ParkChunkTooLarge,
        ),
        (ParkPlan([7, float("nan")], {}, []), ValueError),
    ]:
        with pytest.raises(error):
            await worker._save_park_plan(job, "owner", plan)
        assert (await worker._load_park_plan(job)).records == [1, 2, 3]
    with pytest.raises(RuntimeError, match="ownership"):
        await worker._save_park_plan(job, "revoked", ParkPlan([], {}, []))
    assert (await worker._load_park_plan(job)).records == [1, 2, 3]


@pytest.mark.parametrize("missing", [0, 2, 4])
async def test_missing_chunks_prevent_partial_resume(storage, monkeypatch, missing):
    worker, db, job = storage
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")
    monkeypatch.setattr(record_chunks, "MAX_RECORDS", 2)
    assert await worker._save_park_plan(job, "owner", ParkPlan([1, 2, 3, 4, 5], {}, []))
    db.execute(
        delete(JobRecordChunk).where(
            JobRecordChunk.job_id == job, JobRecordChunk.first_record == missing
        )
    )
    db.commit()
    with pytest.raises(ValueError, match="parked record chunks"):
        await worker._load_park_plan(job)


@pytest.mark.parametrize("outcome", ["failed", "cancelled", "completed"])
async def test_terminal_chunk_lifetime(storage, monkeypatch, outcome):
    worker, db, job = storage
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")
    assert await worker._save_park_plan(job, "owner", ParkPlan(["a", "b"], {}, []))
    if outcome == "cancelled":
        db.get(Job, job).state = "pending"
        db.commit()
        assert JobManager(db).cancel_unstarted_jobs(job) == 1
    else:
        stats = JobStats()
        stats.claim_token = "owner"
        stats.parked_sent = 0
        stats.success = outcome == "completed"
        await worker._update_job_in_db(job, job, stats)
    db.expire_all()
    assert db.get(Job, job).state == outcome
    chunks = list(db.scalars(select(JobRecordChunk).where(JobRecordChunk.job_id == job)))
    assert bool(chunks) == (outcome == "failed")
