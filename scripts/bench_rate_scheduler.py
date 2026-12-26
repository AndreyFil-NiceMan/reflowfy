"""Benchmark record acquisition with real PostgreSQL sessions and a loopback manager.

Run against a disposable database with an initialized Reflowfy schema, for example
DATABASE_URL=postgresql://... PYTHONPATH=. python scripts/bench_rate_scheduler.py
Each trial owns a unique execution. Runs bypass Kafka and destinations to isolate
pacing. Use bench_record_rate.py for sink measurements on a distributed stack.
"""

import argparse
import asyncio
import json
import os
import socket
import statistics
import time
from contextlib import asynccontextmanager
from uuid import uuid4

import httpx
import uvicorn
from fastapi import FastAPI
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from reflowfy.execution.record_rate import JobPacer, database_take
from reflowfy.reflow_manager import rate_scheduler
from reflowfy.store.models import Execution, Job, RateLimitState
from reflowfy.store.db_clock import host_now
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.rate_budget import BudgetClient


@asynccontextmanager
async def manager(sessions):
    app = FastAPI()
    app.include_router(rate_scheduler.router)
    original = rate_scheduler.scheduler
    rate_scheduler.scheduler = rate_scheduler.RateScheduler(sessions)
    server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="off"))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("Manager failed to start")
                await asyncio.sleep(0.01)
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{sock.getsockname()[1]}", trust_env=False
            ) as client:
                yield client
        finally:
            server.should_exit = True
            await task
            rate_scheduler.scheduler = original


async def trial(mode, workers, batch, rpm, total, sessions, direct, client, counts):
    run = uuid4().hex
    key = record_bucket_key("bench", run)
    n = total // workers
    if total % workers or n % batch:
        raise ValueError("total must divide evenly across workers and batches")
    actors = []
    with sessions() as db:
        db.add(
            Execution(
                execution_id=run, pipeline_name="bench", state="running", record_rate_limit=rpm
            )
        )
        db.flush()
        for i in range(workers):
            stats = JobStats()
            stats.run_id, stats.budget_job_id, stats.claim_token = run, f"{run}-{i}", uuid4().hex
            db.add(
                Job(
                    job_id=stats.budget_job_id,
                    execution_id=run,
                    job_payload={},
                    state="running",
                    claimed_by=stats.claim_token,
                )
            )
            actors.append(stats)
        db.flush()
        db.add(
            RateLimitState(
                pipeline_name=key,
                tokens=0,
                last_update=host_now(),
                max_tokens=max(1, rpm / 60),
                refill_rate=rpm / 60,
            )
        )
        db.commit()
    counts.clear()
    start = time.perf_counter()

    async def send(stats):
        take = direct if mode == "direct" else BudgetClient(client, stats)
        pacer = JobPacer(key, rpm, take, n)
        stamps = []
        for _ in range(n // batch):
            await pacer.acquire(batch)
            stamps.append(time.perf_counter() - start)
        assert pacer.tokens == n
        return stamps

    try:
        tasks = [asyncio.create_task(send(stats)) for stats in actors]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        stamps = [t.result() for t in tasks]
        elapsed = max(s[-1] for s in stamps)
        return dict(
            mode=mode,
            workers=workers,
            batch=batch,
            total=total,
            rpm=rpm,
            seconds=round(elapsed, 3),
            achieved_rpm=round(total * 60 / elapsed, 1),
            last_worker_first_s=round(max(s[0] for s in stamps), 3),
            reads=counts.get("SELECT", 0),
            writes=counts.get("UPDATE", 0),
            refills=sum(s.refills for s in actors),
        )
    finally:
        with sessions() as db:
            db.query(Job).filter_by(execution_id=run).delete()
            db.query(Execution).filter_by(execution_id=run).delete()
            db.query(RateLimitState).filter_by(pipeline_name=key).delete()
            db.commit()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--mode", choices=("direct", "scheduler", "both"), default="both")
    options = parser.parse_args()
    if options.repeat < 1:
        parser.error("--repeat must be positive")
    url = make_url(os.environ["DATABASE_URL"])
    if url.get_backend_name() != "postgresql":
        parser.error("Use a PostgreSQL database")
    engine = create_engine(url.set(drivername="postgresql+psycopg2"))
    async_engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    counts = {}

    def count(conn, cursor, statement, parameters, context, executemany):
        if "rate_limit_state" in statement:
            verb = statement.split()[0].upper()
            counts[verb] = counts.get(verb, 0) + 1

    for e in (engine, async_engine.sync_engine):
        event.listen(e, "before_cursor_execute", count)
    sessions = sessionmaker(engine)
    direct = database_take(async_sessionmaker(async_engine))
    try:
        async with manager(sessions) as client:
            for workers, batch, rpm, total in [
                (1, 100, 6000, 300),
                (1, 1, 6000, 300),
                (6, 1, 6000, 300),
                (6, 1, 600, 60),
            ]:
                for mode in (["direct", "scheduler"] if options.mode == "both" else [options.mode]):
                    samples = []
                    for _ in range(options.repeat):
                        result = await trial(
                            mode, workers, batch, rpm, total, sessions, direct, client, counts
                        )
                        samples.append(result)
                        print(json.dumps(result), flush=True)
                    print(
                        json.dumps(
                            dict(
                                median={
                                    k: statistics.median(r[k] for r in samples)
                                    for k in (
                                        "seconds",
                                        "achieved_rpm",
                                        "last_worker_first_s",
                                        "reads",
                                        "writes",
                                        "refills",
                                    )
                                },
                                mode=mode,
                                workers=workers,
                                batch=batch,
                                rpm=rpm,
                            )
                        ),
                        flush=True,
                    )
    finally:
        await async_engine.dispose()
        engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
