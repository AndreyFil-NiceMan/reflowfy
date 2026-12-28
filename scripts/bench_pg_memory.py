"""Benchmark: the memory one PostgreSQL connection needs to plan a large push run and to
resume a job parked by its record rate limit.

Runs the real planner (``PipelineRunner``, dispatch stubbed) and the worker's real parking
read against PostgreSQL, sampling the private memory (``RssAnon``) of the server process
behind the connection. So PostgreSQL must run on this Linux machine, not in a container:

    BENCH_DATABASE_URL=postgresql://postgres@localhost:5432/bench \\
        PYTHONPATH=. uv run python scripts/bench_pg_memory.py --records 200000 --record-bytes 2000

Drops and re-creates the tables in that database. Results: docs/perf/postgres-memory.md.
"""

import argparse
import asyncio
import json
import os
import random
import threading
import time
import uuid
from types import SimpleNamespace
from typing import Any, Dict, List, cast

from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session

from reflowfy import PushPipeline, RuntimeParams
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.store.models import Base, Execution, Job
from reflowfy.worker.parking import JobParking, ParkPlan


class BenchPgMemory(PushPipeline[RuntimeParams]):
    name = "bench_pg_memory"
    records_per_job = 200

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise NotImplementedError  # never called: only planning runs


def _private_mb(pid: int) -> float:
    with open(f"/proc/{pid}/status") as status:
        return next(int(line.split()[1]) / 1024 for line in status if line.startswith("RssAnon"))


class Peak:
    """How far the server process's private memory rises above where it started."""

    def __init__(self, pid: int):
        self.pid = pid

    def __enter__(self) -> "Peak":
        self.base = self.top = _private_mb(self.pid)
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._sample)
        self.thread.start()
        self.started = time.perf_counter()
        return self

    def _sample(self) -> None:
        while not self.done.wait(0.0005):
            self.top = max(self.top, _private_mb(self.pid))

    def __exit__(self, *_: Any) -> None:
        self.seconds = time.perf_counter() - self.started
        self.done.set()
        self.thread.join()
        self.mb = self.top - self.base
        self.kept_mb = _private_mb(self.pid) - self.base


async def _resume(url: str, records: List[Any], chunked: bool) -> Peak:
    os.environ["REFLOWFY_PARK_CHUNKS"] = "1" if chunked else "0"
    parking = JobParking(database_url=url)
    job = uuid.uuid4().hex
    async with parking._async_session() as db:
        db.add(Execution(execution_id=job, pipeline_name="bench", state="running"))
        await db.flush()
        db.add(Job(job_id=job, execution_id=job, state="running", claimed_by="me", job_payload={}))
        await db.commit()
    await parking._save_park_plan(job, "me", ParkPlan(records, {}, []))
    await parking._engine.dispose()  # a new server process: nothing kept from the save
    async with parking._async_session() as db:
        pid = (await db.execute(text("SELECT pg_backend_pid()"))).scalar_one()
    with Peak(pid) as peak:
        for _ in range(3):
            assert await parking._load_park_plan(job, len(records) // 2, 1) is not None
    await parking.close()
    return peak


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--records", type=int, default=200_000)
    ap.add_argument("--record-bytes", type=int, default=2000)
    args = ap.parse_args()
    url = os.getenv("BENCH_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/bench")

    rnd = random.Random(1)
    fields = max(1, args.record_bytes // 42)
    # Random hex, so TOAST compression does not make the records look smaller than real ones.
    records = [
        {"id": i, "data": {f"k{j}": "%032x" % rnd.getrandbits(128) for j in range(fields)}}
        for i in range(args.records)
    ]
    engine = create_engine(url)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    inserts = [0]

    @event.listens_for(engine, "before_cursor_execute")
    def _count(conn: Any, cursor: Any, statement: str, *_: Any) -> None:
        inserts[0] += statement.startswith("INSERT INTO jobs")

    with engine.connect() as conn, Session(conn) as db:  # one connection: one server process
        execution_id = str(uuid.uuid4())
        params: Dict[str, Any] = {"records": records}
        ExecutionManager(db).create_execution(
            execution_id, BenchPgMemory.name, runtime_params=params
        )
        dispatcher = cast(Any, SimpleNamespace(mode="distributed"))  # planning reads its mode only
        runner = PipelineRunner(ExecutionManager(db), JobManager(db), dispatcher)
        runner._drive_execution = lambda *_a, **_k: (0, 0, 0)
        pid = db.execute(text("SELECT pg_backend_pid()")).scalar_one()
        with Peak(pid) as plan:
            runner.run_pipeline_jobs(execution_id, BenchPgMemory.name, params)

    one_job = records[: BenchPgMemory.records_per_job]
    result: Dict[str, Any] = {
        "records": args.records,
        "record_bytes": args.record_bytes,
        "job_mb": round(len(json.dumps(one_job)) / 1e6, 2),
        "plan_seconds": round(plan.seconds, 1),
        "plan_insert_statements": inserts[0],
        "plan_peak_mb": round(plan.mb, 1),
        "plan_kept_mb": round(plan.kept_mb, 1),
    }
    for chunked in (False, True):
        peak = asyncio.run(_resume(url, one_job, chunked))
        result[f"resume_peak_mb{'_chunks' if chunked else ''}"] = round(peak.mb, 1)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
