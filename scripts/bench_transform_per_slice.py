"""PostgreSQL's memory for a rate-limited job whose records grow in a transformation.

One job of ``--records`` ids, each made ``--record-mb`` MB by a per-record transformation, at
5 records a minute: the first delivery and one resume, on a real worker, with the job
transformed whole (as before 1.1.19) and per slice. Prints JSON, one line each.

    BENCH_DATABASE_URL=postgresql://... PYTHONPATH=. python scripts/bench_transform_per_slice.py

The database is a disposable one: its tables are created, and the bench's rows deleted.
"""

import argparse
import asyncio
import json
import os
import resource
import threading
import time
import uuid
from typing import Any, List, Optional

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from reflowfy import AbstractPipeline, BaseDestination, transformation
from reflowfy.reflow_manager.rate_limiter import RateLimiter
from reflowfy.store.models import Base, Execution, Job, RateLimitState
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.worker.executor import WorkerExecutor

SIZE = [0]
_BLOCK = os.urandom(512 * 1024).hex()  # 1 MB that TOAST cannot compress much


@transformation("bench_grow", per_record=True)
def grow(record: Any, params: Any) -> Any:
    return {**record, "body": _BLOCK * SIZE[0]}


class _Nowhere(BaseDestination):
    async def send(self, records: List[Any], metadata: Any = None) -> None: ...

    async def health_check(self) -> bool:
        return True


class BenchSlices(AbstractPipeline[Any]):
    name = "bench_transform_per_slice"

    def define_source(self, runtime_params: Any) -> Any:
        raise NotImplementedError

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [grow]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return _Nowhere({})


class _Watch(threading.Thread):
    """Peak private memory of any server process of the bench's database."""

    def __init__(self, engine: Any) -> None:
        super().__init__(daemon=True)
        self.engine, self.peak, self.stopped = engine, 0.0, threading.Event()

    def run(self) -> None:
        with self.engine.connect() as db:
            while not self.stopped.wait(0.005):
                pids = db.execute(
                    text(
                        "SELECT pid FROM pg_stat_activity WHERE datname = current_database()"
                        " AND pid <> pg_backend_pid()"
                    )
                ).scalars()
                self.peak = max([self.peak, *map(_private_mb, list(pids))])
                db.rollback()


def _private_mb(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/statm") as f:
            pages = f.read().split()
    except OSError:
        return 0.0
    return (int(pages[1]) - int(pages[2])) * os.sysconf("SC_PAGE_SIZE") / 1e6


async def _run(url: str, records: int, per_slice: Optional[bool]) -> None:
    setattr(BenchSlices, "transform_per_slice", per_slice)
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    run = uuid.uuid4().hex
    with Session(engine) as db:
        db.add(Execution(execution_id=run, pipeline_name=BenchSlices.name, state="running"))
        db.flush()
        db.add(Job(job_id=run, execution_id=run, state="pending", job_payload={}))
        db.commit()
        bucket = record_bucket_key(BenchSlices.name, run)
        RateLimiter(db).set_bucket_rate(bucket, 5)
        watch = _Watch(engine)
        watch.start()
        worker = WorkerExecutor(database_url=url)
        payload = {
            "schema_version": 2,
            "execution_id": run,
            "job_id": run,
            "pipeline_name": BenchSlices.name,
            "source": {
                "type": "StaticSource",
                "config": {"records": [{"id": i} for i in range(records)]},
            },
            "metadata": {"record_rate_limit": 5, "runtime_params": {}},
        }
        peaks = []
        for _ in range(2):
            watch.peak = 0.0
            assert await worker.execute_job(payload)
            peaks.append(round(watch.peak))
            # Due now, its token there: the resume is measured, not the wait for it.
            db.query(Job).filter_by(job_id=run).update({"next_attempt_at": None})
            db.query(RateLimitState).filter_by(pipeline_name=bucket).update({"tokens": 1})
            db.commit()
        sent = db.query(Job.parked_sent).filter_by(job_id=run).scalar()
        assert sent == 2, f"both deliveries send one record, not {sent}"
        watch.stopped.set()
        watch.join()
        await worker.close()
        saved = db.execute(
            text("SELECT octet_length(parked_records::text) FROM jobs WHERE job_id = :id"),
            {"id": run},
        ).scalar()
        db.query(Job).filter_by(job_id=run).delete()
        db.query(RateLimitState).filter_by(pipeline_name=bucket).delete()
        db.query(Execution).filter_by(execution_id=run).delete()
        db.commit()
    engine.dispose()
    print(
        json.dumps(
            {
                "records": records,
                "record_mb": SIZE[0],
                "per_slice": per_slice is not False,
                "saved_bytes": saved,
                "postgres_first_mb": peaks[0],
                "postgres_resume_mb": peaks[1],
                "worker_peak_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e3),
            }
        )
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--records", type=int, default=200)
    ap.add_argument("--record-mb", type=int, default=5)
    ap.add_argument("--whole", action="store_true", help="transform the whole job first")
    args = ap.parse_args()
    SIZE[0] = args.record_mb
    url = os.getenv("BENCH_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/bench")
    started = time.time()
    asyncio.run(_run(url, args.records, False if args.whole else None))
    print(f"{time.time() - started:.0f}s")


if __name__ == "__main__":
    main()
