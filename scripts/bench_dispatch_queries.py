"""Measure 30 control polls on a disposable PostgreSQL database with a fixed clock.

Run with DATABASE_URL=postgresql://... PYTHONPATH=. python scripts/bench_dispatch_queries.py.
The dispatcher is stubbed. This measures manager SQL, excluding Kafka and delivery.
"""

import asyncio
import os
from collections import Counter
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session

from reflowfy.reflow_manager import drive_loop
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.store.models import Base, Execution, Job, RateLimitState


async def benchmark(engine, rate):
    key = str(uuid4())
    bucket = f"p:{key}:records"
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    clock = [0.0]
    calls = Counter()

    def observe(conn, cursor, statement, params, context, many):
        calls["statements"] += 1
        if "GROUP BY jobs.state" in statement:
            calls["state_counts"] += 1
        if "record_rate_wait_seconds" in str(params):
            calls["json_aggregates"] += 1
        if statement.startswith("UPDATE executions"):
            calls["lease_updates"] += 1

    async def sleep(seconds):
        clock[0] += seconds

    with Session(engine) as db:
        db.add(
            Execution(
                execution_id=key,
                pipeline_name="p",
                state="running",
                driver_id="me",
                record_rate_limit=rate,
                plan_complete=True,
            )
        )
        db.add(
            RateLimitState(
                pipeline_name=bucket, tokens=0, max_tokens=1, refill_rate=rate / 60, last_update=now
            )
        )
        db.flush()
        db.execute(
            text("""INSERT INTO jobs (job_id,execution_id,processed_records,state,
        batch_number,created_at,updated_at,job_payload) SELECT :key || i::text,:key,0,
        CASE WHEN :rate > 12 AND i <= 100 THEN 'running' ELSE 'pending' END,
        i/100,now(),now(),'{}' FROM generate_series(1,30000)i"""),
            dict(key=key, rate=rate),
        )
        db.commit()
        loop = drive_loop.DriveLoop(ExecutionManager(db), JobManager(db), None)
        event.listen(engine, "before_cursor_execute", observe)
        try:
            with (
                patch.object(
                    drive_loop,
                    "time",
                    SimpleNamespace(time=lambda: clock[0], monotonic=lambda: clock[0]),
                ),
                patch.object(drive_loop.asyncio, "sleep", sleep),
                patch.object(drive_loop, "bucket_now", lambda db: now),
                patch.object(drive_loop, "database_now", lambda db: now),
                patch.dict(os.environ, REFLOWFY_RATE_SCHEDULER="1"),
            ):
                state = drive_loop.LoopState(progress_at=0, warned_at=0)
                for _ in range(30):
                    await loop._drive_step(key, "p", None, "unused", "me", state)
        finally:
            event.remove(engine, "before_cursor_execute", observe)
            db.query(Job).filter_by(execution_id=key).delete()
            db.query(RateLimitState).filter_by(pipeline_name=bucket).delete()
            db.query(Execution).filter_by(execution_id=key).delete()
            db.commit()
    print(rate, dict(calls), flush=True)


if __name__ == "__main__":
    engine = create_engine(os.environ["DATABASE_URL"])
    Base.metadata.create_all(engine)
    for rate in (1, 5, 60, 6000):
        asyncio.run(benchmark(engine, rate))
