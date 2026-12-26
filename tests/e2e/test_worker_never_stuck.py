"""E2E: no pipeline code keeps a worker from its next job, and an outage sends nothing twice.

The first test runs on the services (``e2e_never_stuck``). The others run the worker's own
consumer in this process on the stack's PostgreSQL, with a stand-in for Kafka: they need a
time limit, a database that goes away, and a worker that exits.
"""

import asyncio
import json
import os
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.base import BaseDestination
from reflowfy.reflow_manager.rate_limiter import RateLimiter
from reflowfy.store.models import Execution, Job, ProcessedRecord, RateLimitState
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.worker import job_timeout
from reflowfy.worker.consumer import KafkaJobConsumer
from tests.e2e.conftest import SQL_CONNECTION_URL
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MAX_WAIT = 60


@pytest.fixture
def manager(check_reflow_manager):
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30) as client:
        yield client


@pytest.mark.parametrize(
    "scenario, error_type, text",
    [
        ("stop_iteration", "StopIteration", "a next() that found nothing?"),
        ("exit", "SystemExit", "bad config"),
        ("cancel", "CancelledError", "e2e_ns_async"),
        ("nul", "ValueError", "bad byte  in the value"),
    ],
)
def test_the_job_fails_with_its_own_error_and_the_next_one_runs(
    manager, scenario, error_type, text
):
    resp = manager.post(
        "/run",
        json={"pipeline_name": "e2e_never_stuck", "runtime_params": {"scenario": scenario}},
    )
    assert resp.status_code == 202, resp.text
    execution = resp.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    stats = {}
    while stats.get("state") not in ("completed", "failed"):
        assert time.time() < deadline, stats
        time.sleep(POLL_INTERVAL)
        stats = manager.get(f"/executions/{execution}/stats").json()

    assert (stats["jobs_failed"], stats["jobs_completed"]) == (1, 1), stats
    jobs = manager.get(f"/executions/{execution}/jobs").json()
    jobs = jobs["jobs"] if isinstance(jobs, dict) else jobs
    (failed,) = [j for j in jobs if j["state"] == "failed"]
    assert failed["attempts"] == 1
    assert failed["stats"]["error_type"] == error_type
    assert text in failed["error_message"]


class Fake:
    """A pipeline registered for one test, sending to a list."""

    def __init__(self, name, steps=()):
        self.name, self.steps, self.sent = name, list(steps), []

    def define_transformations(self, records, params):
        return self.steps

    def define_destination(self, records, params):
        sent = self.sent

        class ToList(BaseDestination):
            async def send(self, records, metadata=None):
                sent.extend(r["id"] for r in records)

            async def health_check(self):
                return True

        return ToList({})


class FakeKafka:
    """One partition holding ``messages``; stops the consumer once they are read."""

    def __init__(self, messages):
        self.messages, self.commits, self.stopped = list(messages), 0, False
        self.consumer = None

    async def start(self):
        pass

    async def stop(self):
        self.stopped = True

    async def commit(self):
        self.commits += 1

    async def getmany(self, timeout_ms=0, max_records=1):
        if not self.messages:
            self.consumer.request_stop()
            return {}
        return {"p": [SimpleNamespace(value=json.dumps(self.messages.pop(0)).encode())]}


@pytest.fixture
def db(check_postgres):
    """``add_job(name, records, **payload)`` and ``read(job)`` on the stack's PostgreSQL."""
    engine = create_engine(SQL_CONNECTION_URL)
    ids = []

    def add_job(name, records, metadata=None, **extra):
        run = uuid4().hex
        payload = {
            "schema_version": 2,
            "execution_id": run,
            "job_id": run,
            "pipeline_name": name,
            "source": {"type": "StaticSource", "config": {"records": records}},
            "metadata": {"runtime_params": {}, **(metadata or {})},
            **extra,
        }
        with Session(engine) as session:
            session.add(
                Execution(execution_id=run, pipeline_name=name, state="running", plan_complete=True)
            )
            session.flush()
            session.add(Job(job_id=run, execution_id=run, state="dispatched", job_payload=payload))
            session.commit()
        ids.append(run)
        return payload

    def read(payload):
        with Session(engine, expire_on_commit=False) as session:
            job = session.get(Job, payload["job_id"])
            assert job is not None
            _ = job.parked_records  # deferred
            return job

    yield SimpleNamespace(add_job=add_job, read=read, engine=engine)
    with Session(engine) as session:
        session.query(ProcessedRecord).filter(ProcessedRecord.job_id.in_(ids)).delete()
        session.query(RateLimitState).filter(RateLimitState.pipeline_name.like("e2e_ns_%")).delete()
        session.query(Job).filter(Job.job_id.in_(ids)).delete()
        session.query(Execution).filter(Execution.execution_id.in_(ids)).delete()
        session.commit()
    engine.dispose()


@pytest.fixture
def pipeline(monkeypatch):
    def register(steps=()):
        fake = Fake(f"e2e_ns_{uuid4().hex}", steps)
        monkeypatch.setitem(pipeline_registry._pipelines, fake.name, fake)
        return fake

    return register


async def consume(monkeypatch, messages, prepare=lambda executor: None):
    """Run a worker's consumer over ``messages``; its stand-in for Kafka."""
    kafka = FakeKafka(messages)
    monkeypatch.setattr("reflowfy.worker.consumer.AIOKafkaConsumer", lambda *a, **k: kafka)
    consumer = KafkaJobConsumer(
        KafkaSettings("unused:9092", "jobs"), database_url=SQL_CONNECTION_URL
    )
    kafka.consumer = consumer
    prepare(consumer.executor)
    await asyncio.wait_for(consumer.start(), 60)
    assert kafka.stopped
    return kafka


async def test_a_job_that_never_returns_fails_and_its_worker_exits(db, pipeline, monkeypatch):
    from reflowfy import transformation

    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "1")
    monkeypatch.setattr(job_timeout, "THREAD_GRACE_SECONDS", 0.5)
    exits = []
    monkeypatch.setattr(job_timeout, "exit_process", lambda: exits.append(1))
    release = threading.Event()

    def hang(records, params):
        release.wait()

    async def hang_async(records, params):
        await asyncio.Event().wait()

    try:
        async_hung = pipeline([transformation("e2e_ns_hang_async")(hang_async)])
        hung = pipeline([transformation("e2e_ns_hang")(hang)])
        good = pipeline()
        jobs = [db.add_job(p.name, [{"id": 1}]) for p in (async_hung, hung, good)]

        first = await consume(monkeypatch, jobs)

        # The awaited one is cancelled and the worker goes on; the thread needs a new worker.
        assert (first.commits, len(first.messages), exits) == (2, 1, [1])
        for failed in jobs[:2]:
            row = db.read(failed)
            assert (row.state, row.stats["error_type"]) == ("failed", "JobTimeoutError")
            assert "JOB_TIMEOUT_SECONDS" in row.error_message

        await consume(monkeypatch, first.messages)
        assert db.read(jobs[2]).state == "completed" and good.sent == [1]
    finally:
        release.set()


async def test_the_row_times_a_step_that_ignores_the_time_limit(db, pipeline, monkeypatch):
    from reflowfy import transformation

    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "1")
    monkeypatch.setattr(job_timeout, "CANCEL_GRACE_SECONDS", 0.5)
    monkeypatch.setattr(job_timeout, "THREAD_GRACE_SECONDS", 0.5)
    exits = []
    monkeypatch.setattr(job_timeout, "exit_process", lambda: exits.append(1))
    release = asyncio.Event()

    async def stubborn(records, params):
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                pass
        return records

    try:
        stuck = pipeline([transformation("e2e_ns_stubborn")(stubborn)])
        job = db.add_job(stuck.name, [{"id": 1}])
        await consume(monkeypatch, [job])

        stats = db.read(job).stats
        assert (stats["error_type"], exits) == ("JobTimeoutError", [1])
        # Its step never returned: it lasts until the job was given up.
        fetch, step = stats["timeline"]
        assert (fetch["step"], fetch.get("failed")) == ("source.fetch", None)
        assert (step["step"], step["failed"]) == ("transform e2e_ns_stubborn", True)
        assert 900 <= step["duration_ms"] <= stats["duration_seconds"] * 1000 + 1
    finally:
        release.set()


async def test_a_database_away_at_the_claim_and_the_outcome_sends_once(db, pipeline, monkeypatch):
    fake = pipeline()
    job = db.add_job(fake.name, [{"id": 1}])

    def prepare(executor):
        real, opened = executor._async_session, []

        def session():
            opened.append(1)
            # Away at the claim, and again when the sent job's outcome is written.
            if len(opened) == 1 or (fake.sent and not fake.__dict__.setdefault("back", False)):
                fake.back = bool(fake.sent)
                raise ConnectionRefusedError("postgres is restarting")
            return real()

        monkeypatch.setattr(executor, "_async_session", session)

    kafka = await consume(monkeypatch, [job, job], prepare)  # delivered twice

    row = db.read(job)
    assert (row.state, row.attempts, fake.sent, kafka.commits) == ("completed", 1, [1], 2)


async def test_a_stopping_worker_leaves_a_job_it_cannot_claim(db, pipeline, monkeypatch):
    fake = pipeline()
    job = db.add_job(fake.name, [{"id": 1}])

    def prepare(executor):
        monkeypatch.setattr(executor, "_stop_db_wait_seconds", 0.0)

        def session():
            executor.stopping = True  # SIGTERM meanwhile
            raise ConnectionRefusedError("postgres is restarting")

        monkeypatch.setattr(executor, "_async_session", session)

    kafka = await consume(monkeypatch, [job], prepare)
    assert (kafka.commits, fake.sent, db.read(job).state) == (0, [], "dispatched")


async def test_large_records_are_hashed_and_parked_as_before(db, pipeline, monkeypatch):
    """Dedup and the parked plan (written and read as text) on a real PostgreSQL."""
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.5")
    fake = pipeline()
    records = [{"id": i, "body": f"é{i}" * 400_000, "none": None} for i in range(3)]
    job = db.add_job(fake.name, records, {"record_rate_limit": 240}, dedup_check=True)
    key = record_bucket_key(fake.name, job["execution_id"])
    with Session(db.engine) as session:
        RateLimiter(session).set_bucket_rate(key, 240)
        session.commit()

    await consume(monkeypatch, [job])
    row = db.read(job)
    assert (row.state, row.parked_sent, fake.sent) == ("pending", 2, [0, 1])
    plan = row.parked_records
    assert plan.get("records", plan.get("source_records")) == records

    await asyncio.sleep(0.5)  # its next token
    await consume(monkeypatch, [job])
    row = db.read(job)
    assert (row.state, row.parked_records, fake.sent) == ("completed", None, [0, 1, 2])

    again = db.add_job(fake.name, records, dedup_check=True)
    await consume(monkeypatch, [again])
    assert db.read(again).state == "deduplicated" and fake.sent == [0, 1, 2]
