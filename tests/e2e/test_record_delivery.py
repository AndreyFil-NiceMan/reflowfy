"""Live PostgreSQL, worker claims, HTTP delivery and callbacks without a Kafka dependency."""

import asyncio
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from reflowfy.core.registry import pipeline_registry
from reflowfy.core.retry import RetryConfig
from reflowfy.destinations.api import ApiDestination
from reflowfy.reflow_manager.rate_limiter import RateLimiter, change_rate_limits
from reflowfy.store.models import Execution, Job, RateLimitState
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.worker.executor import WorkerExecutor
from tests.e2e.conftest import SQL_CONNECTION_URL
from tests.e2e.test_pipelines.each_record import each_record

pytestmark = [pytest.mark.postgres, pytest.mark.asyncio]


@pytest.fixture
def sink():
    attempts = []
    receipts = []

    class Handler(BaseHTTPRequestHandler):
        def do_OPTIONS(self):
            self.send_response(204)
            self.end_headers()

        def do_POST(self):
            value = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["id"]
            attempts.append(value)
            if len(attempts) == 1:
                self.send_response(503)
            else:
                receipts.append((value, time.monotonic()))
                self.send_response(204)
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/sink", attempts, receipts
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize("lift", [False, True])
async def test_worker_resumes_an_http_delivery_after_a_retry(
    check_postgres, monkeypatch, sink, lift
):
    url, attempts, receipts = sink
    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.5")
    run = uuid4().hex
    name = "delivery_" + run
    key = record_bucket_key(name, run)
    rate = 5 if lift else 240
    windows, observed = [], []

    class Pipeline:
        record_rate_windowed_routing = True

        def define_transformations(self, records, params):
            return []

        def define_destination(self, records, params):
            windows.append([r["id"] for r in records])
            return each_record(
                ApiDestination(
                    url=url,
                    method="POST",
                    retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0, multiplier=0),
                )
            )

        async def on_record_sent(self, record, destination, params):
            observed.append((record["id"], time.monotonic(), destination))

    pipeline = Pipeline()
    pipeline.name = name
    monkeypatch.setitem(pipeline_registry._pipelines, name, pipeline)
    payload = {
        "schema_version": 2,
        "execution_id": run,
        "job_id": run,
        "pipeline_name": name,
        "source": {"type": "StaticSource", "config": {"records": [{"id": i} for i in range(5)]}},
        "metadata": {"runtime_params": {}, "record_rate_limit": rate},
    }
    engine = create_engine(SQL_CONNECTION_URL)
    try:
        with Session(engine) as db:
            db.add(
                Execution(
                    execution_id=run,
                    pipeline_name=name,
                    state="running",
                    plan_complete=True,
                    record_rate_limit=rate,
                )
            )
            db.flush()
            db.add(
                Job(
                    job_id=run,
                    execution_id=run,
                    state="dispatched",
                    job_payload=payload,
                    batch_number=1,
                )
            )
            bucket_started = time.monotonic()
            RateLimiter(db).set_bucket_rate(key, rate)
            for iteration in range(3):
                # A fresh worker must resume only its window, even after a rate change.
                worker = WorkerExecutor(database_url=SQL_CONNECTION_URL)
                try:
                    assert await asyncio.wait_for(worker.execute_job(payload), 8)
                finally:
                    await worker.close()
                db.expire_all()
                job = db.get(Job, run)
                assert job is not None
                if job.state == "completed":
                    assert job.parked_records is None and job.parked_sent is None
                    assert job.processed_records == 5
                    break
                assert job.state == "pending"
                if lift and iteration == 0:
                    assert job.parked_sent == 1
                    change_rate_limits(db, run, {"record_rate_limit": 0})
                else:
                    db.commit()
            else:
                pytest.fail("job did not complete")
            assert windows == ([[0], [1, 2, 3, 4]] if lift else [[0, 1], [2, 3], [4]])
            assert len(attempts) == 6
            assert sorted(i for i, _ in receipts) == list(range(5))
            assert sorted(i for i, _, _ in observed) == list(range(5))
            assert all(
                t >= dict(receipts)[i] and dest == "ApiDestination" for i, t, dest in observed
            )
            if not lift:
                # One initial token, four refills. Worker setup and the HTTP retry
                # can accrue tokens before the first successful response.
                assert job.stats["record_rate_tokens"] == 5
                assert receipts[-1][1] - bucket_started >= 4 * 60 / rate - 0.01
    finally:
        with Session(engine) as cleanup:
            cleanup.query(RateLimitState).filter_by(pipeline_name=key).delete()
            cleanup.query(Job).filter_by(job_id=run).delete()
            cleanup.query(Execution).filter_by(execution_id=run).delete()
            cleanup.commit()
        engine.dispose()


async def test_managers_share_one_budget_across_restarts_and_reject_an_old_claim(check_postgres):
    """Two independent scheduler queues must never spend the same PostgreSQL balance."""
    from fastapi import HTTPException
    from sqlalchemy.orm import sessionmaker

    from reflowfy.reflow_manager.rate_scheduler import RateScheduler, RequestBudget
    from reflowfy.store.rate_budget import redeem

    run = uuid4().hex
    key = record_bucket_key("budget", run)
    ids = [f"{run}-{i}" for i in range(4)]
    engine = create_engine(SQL_CONNECTION_URL)
    sessions = sessionmaker(bind=engine)
    try:
        with sessions() as db:
            db.add(
                Execution(
                    execution_id=run,
                    pipeline_name="budget",
                    state="running",
                    record_rate_limit=12,
                    plan_complete=True,
                )
            )
            db.flush()
            db.add_all(
                Job(job_id=j, execution_id=run, state="pending", job_payload={}) for j in ids
            )
            RateLimiter(db).set_bucket_rate(key, 12)
            first = RateScheduler.allocate(db, run, ids, 1)
            assert list(first) == ids[:1]
            assert redeem(first[ids[0]], db.get(Job, ids[0]).claimed_by, 0) == 1
        # A new manager sees the committed debit. Refill a single token for
        # concurrent requests with five seconds until the next token is due.
        with sessions() as db:
            assert RateScheduler.allocate(db, run, ids[1:], 1) == {}
            db.query(Job).filter(Job.execution_id == run).update(
                {"state": "running", "claimed_by": "original"}
            )
            db.query(RateLimitState).filter_by(pipeline_name=key).update({"tokens": 1})
            db.commit()
        owners = [RateScheduler(sessions), RateScheduler(sessions)]
        requests = [
            RequestBudget(execution_id=run, job_id=j, claim="original", want=1) for j in ids
        ]
        grants = await asyncio.gather(
            *(owners[i % 2].refill(req) for i, req in enumerate(requests))
        )
        assert sum(g.count for g in grants) == 1
        with sessions() as db:
            db.get(Job, ids[0]).claimed_by = "replacement"
            db.commit()
            change_rate_limits(db, run, {"record_rate_limit": 0})
        with pytest.raises(HTTPException) as stopped:
            await owners[0].refill(requests[0])
        assert stopped.value.status_code == 409
        lifted = await owners[1].refill(requests[1])
        assert lifted.rate == 0 and lifted.count == 1 and lifted.revision > 0
    finally:
        with sessions() as db:
            db.query(Job).filter_by(execution_id=run).delete()
            db.query(RateLimitState).filter_by(pipeline_name=key).delete()
            db.query(Execution).filter_by(execution_id=run).delete()
            db.commit()
        engine.dispose()


@pytest.mark.parametrize("chunked", [False, True])
async def test_a_large_parked_job_resumes_without_unpacking_it_in_postgres(
    check_postgres, monkeypatch, chunked
):
    """200 records of 5 KB. Each resume used to run json_array_elements over all of them in
    PostgreSQL, about 24 times the job's size in memory, to return one record."""
    from sqlalchemy import event

    from reflowfy.worker.parking import ParkPlan

    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1" if chunked else "0")
    run = uuid4().hex
    records = [{"id": i, "pad": "x" * 5000} for i in range(200)]
    engine = create_engine(SQL_CONNECTION_URL)
    worker = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    try:
        with Session(engine) as db:
            db.add(Execution(execution_id=run, pipeline_name=run, state="running"))
            db.flush()
            db.add(
                Job(job_id=run, execution_id=run, state="running", claimed_by=run, job_payload={})
            )
            db.commit()
        assert await worker._save_park_plan(run, run, ParkPlan(records, {"p": 1}, []))
        statements = []
        event.listen(
            worker._engine.sync_engine,
            "before_cursor_execute",
            lambda conn, cursor, statement, *_: statements.append(statement),
        )
        for sent in (0, 99, 199):
            plan = await worker._load_park_plan(run, sent, 1)
            assert plan is not None and plan.total == 200
            assert plan.records[sent - plan.offset] == records[sent]
            assert plan.runtime_params == {"p": 1}
        reads = [s for s in statements if "parked_records" in s]
        assert len(reads) == 3
        assert not any("json_" in s for s in statements), statements
        assert await worker._load_park_plan(uuid4().hex, 0, 1) is None  # the job is gone
    finally:
        await worker.close()
        with Session(engine) as db:
            db.query(Job).filter_by(job_id=run).delete()
            db.query(Execution).filter_by(execution_id=run).delete()
            db.commit()
        engine.dispose()


async def test_checkpoint_reconnects_after_postgres_terminates_worker_backend(check_postgres):
    from sqlalchemy import event, text
    from reflowfy.worker.executor import _Park
    from reflowfy.worker.job_stats import JobStats

    run = uuid4().hex
    engine = create_engine(SQL_CONNECTION_URL)
    worker = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    try:
        with Session(engine) as db:
            db.add(Execution(execution_id=run, pipeline_name=run, state="running"))
            db.flush()
            db.add(
                Job(
                    job_id=run,
                    execution_id=run,
                    state="running",
                    claimed_by=run,
                    job_payload={},
                    parked_records={"records": [1, 2]},
                    parked_sent=0,
                )
            )
            db.commit()
        terminated = []

        @event.listens_for(worker._engine.sync_engine, "before_cursor_execute")
        def kill_own_checkpoint_backend(conn, cursor, statement, params, context, many):
            if terminated or not statement.startswith("UPDATE jobs SET"):
                return
            pid = conn.exec_driver_sql("select pg_backend_pid()").scalar_one()
            with engine.connect() as control:
                assert control.execute(
                    text("select pg_terminate_backend(:pid)"), {"pid": pid}
                ).scalar_one()
            terminated.append(pid)

        stats = JobStats()
        stats.claim_token = run
        stats.records_output = 1
        assert await asyncio.wait_for(worker._park(run, run, stats, _Park(1, 2, 0), run), 15)
        with Session(engine) as db:
            job = db.get(Job, run)
            assert len(terminated) == 1
            assert (job.state, job.parked_sent, job.processed_records) == ("pending", 1, 1)
            assert job.parked_records["records"] == [1, 2]
    finally:
        await worker.close()
        with Session(engine) as db:
            db.query(Job).filter_by(job_id=run).delete()
            db.query(Execution).filter_by(execution_id=run).delete()
            db.commit()
        engine.dispose()
