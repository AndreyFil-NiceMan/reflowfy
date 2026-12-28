"""Benchmark: what the manager costs Postgres to plan and drive one large push run.

Runs the real ``PipelineRunner`` (planning + the dispatch loop) against a real
PostgreSQL, for a ``PushPipeline`` given N pushed records the way ``POST /run`` does
(the execution row is created with the records in ``runtime_params``). Workers are
simulated by a dispatcher that marks each job completed after ``--job-ms``
milliseconds, so what is measured is the manager's own database work.

Reported per phase (start = what ``/run`` writes: the execution row; plan = saving the
jobs; drive = the dispatch loop; stats = one ``GET /executions/{id}/stats`` answer,
built as the route does — ``stats_response_mb`` is its size):
- ``seconds``: wall time;
- ``statements``: SQL statements the manager sent;
- ``runtime_params_loads``: how many of them read the execution's ``runtime_params``
  (all the pushed records) back from Postgres;
- ``mb_read_executions`` / ``mb_read_jobs``: TOAST data Postgres had to read (cache
  or disk) to answer the manager, per table — large JSON values live in TOAST, so
  this is the server-side cost of reading ``runtime_params`` / ``job_payload``;
- ``mb_wal``: WAL Postgres wrote (everything it had to write durably).

    BENCH_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/bench \
        uv run python scripts/bench_large_push.py --records 200000

Every run drops and re-creates the tables in that database, so it has its own variable
(default: the ``bench`` database on localhost), never the services' ``DATABASE_URL``. The role
must be a superuser (for pg_stat_reset), and track_counts on (the default).
"""

import argparse
import asyncio
import json
import os
import time
import uuid
from typing import Any, Dict, List, Optional

from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session

BENCH_DEFAULT_URL = "postgresql://postgres:postgres@localhost:5432/bench"
STATEMENTS = [0]
PARAM_LOADS = [0]  # SELECTs that read executions.runtime_params (the pushed records)


def _server_counters(engine: Any) -> Dict[str, float]:
    """WAL position and TOAST blocks served per table (8 kB each)."""
    time.sleep(11)  # an idle backend flushes its table stats within 10 s
    with engine.connect() as conn:
        conn.execute(text("SELECT pg_stat_clear_snapshot()"))
        wal = conn.execute(text("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn")).scalar()
        rows = conn.execute(
            text(
                "SELECT relname, coalesce(toast_blks_read,0) + coalesce(toast_blks_hit,0) "
                "FROM pg_statio_user_tables WHERE relname IN ('executions','jobs')"
            )
        ).all()
    out = {"wal": float(wal or 0)}
    for name, blocks in rows:
        out[name] = float(blocks) * 8192
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--records", type=int, default=200_000)
    ap.add_argument("--records-per-job", type=int, default=100)
    ap.add_argument("--job-ms", type=float, default=5.0, help="simulated time per job")
    ap.add_argument("--json", action="store_true")
    ap.add_argument(
        "--hook", action="store_true", help="the pipeline defines on_execution_complete"
    )
    args = ap.parse_args()

    from reflowfy import PushPipeline, RuntimeParams
    from reflowfy.reflow_manager import drive_loop
    from reflowfy.reflow_manager.dispatcher import BaseDispatcher
    from reflowfy.reflow_manager.execution import ExecutionManager
    from reflowfy.reflow_manager.job_manager import JobManager
    from reflowfy.reflow_manager.manager import ReflowManager
    from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
    from reflowfy.reflow_manager.redaction import redact_row
    from reflowfy.store.models import Base, Job
    from reflowfy.store.states import JobState

    class BenchPush(PushPipeline[RuntimeParams]):
        name = "bench_large_push"
        records_per_job = args.records_per_job

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            raise NotImplementedError  # never called: the dispatcher fakes the workers

    class BenchPushHooked(BenchPush):
        name = "bench_large_push_hooked"

        def on_execution_complete(self, summary: Any, params: Any) -> None:
            pass  # never fired here (no lifecycle listener): it only has to exist

    pipeline_name = BenchPushHooked.name if args.hook else BenchPush.name
    url = os.getenv("BENCH_DATABASE_URL", BENCH_DEFAULT_URL)
    engine = create_engine(url, pool_size=10, max_overflow=20)
    side = create_engine(url)  # simulated workers + measurements: not counted
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with side.connect() as conn:
        conn.execute(text("SELECT pg_stat_reset()"))
        conn.commit()

    @event.listens_for(engine, "before_cursor_execute")
    def _count(conn: Any, cursor: Any, statement: str, *_: Any) -> None:
        STATEMENTS[0] += 1
        if statement.startswith("SELECT") and "executions.runtime_params" in statement:
            PARAM_LOADS[0] += 1

    class FakeWorkers(BaseDispatcher):
        """Each job 'runs' for job_ms, then is completed on its row, as a worker does."""

        mode = "distributed"

        def __init__(self) -> None:
            super().__init__(rate_limiter=None)

        async def dispatch_jobs_batch(
            self,
            jobs: List[Dict[str, Any]],
            pipeline_name: str,
            rate_limit: Optional[float] = None,
            on_sent: Any = None,
            should_stop: Any = None,
            on_unsendable: Any = None,
        ) -> int:
            sent = 0
            for job in jobs:
                if should_stop and should_stop():
                    break
                await asyncio.sleep(args.job_ms / 1000)
                with Session(side) as s:
                    s.query(Job).filter(Job.job_id == job["job_id"]).update(
                        {"state": JobState.COMPLETED}, synchronize_session=False
                    )
                    s.commit()
                sent += 1
                if on_sent:
                    on_sent(job)
            return sent

        async def close(self) -> None:
            return None

    drive_loop.CHECKPOINT_POLL_INTERVAL = 0.2  # idle sleeps are not the manager's cost

    records = [
        {
            "id": i,
            "customer": f"customer-{i:08d}",
            "email": f"user{i}@example.com",
            "amount": i * 1.5,
            "tags": ["a", "b", "c"],
            "address": {"city": "Tel Aviv", "street": f"Street {i % 500}", "zip": "6100000"},
        }
        for i in range(args.records)
    ]
    runtime_params = {"records": records}
    pushed_mb = len(json.dumps(runtime_params)) / 1e6
    execution_id = str(uuid.uuid4())

    phases: Dict[str, Dict[str, float]] = {}
    start: Dict[str, Any] = {}

    def begin() -> None:
        start["c"] = _server_counters(side)  # (it waits: read before the clock starts)
        start["t"] = time.perf_counter()
        STATEMENTS[0] = PARAM_LOADS[0] = 0

    def end(name: str) -> None:
        seconds = time.perf_counter() - start["t"]
        statements, loads = STATEMENTS[0], PARAM_LOADS[0]
        now, before = _server_counters(side), start["c"]
        phases[name] = {
            "seconds": round(seconds, 2),
            "statements": statements,
            "runtime_params_loads": loads,
            "mb_read_executions": round((now["executions"] - before["executions"]) / 1e6, 1),
            "mb_read_jobs": round((now["jobs"] - before["jobs"]) / 1e6, 1),
            "mb_wal": round((now["wal"] - before["wal"]) / 1e6, 1),
        }

    begin()
    with Session(engine) as api_db:  # /run creates the row on its own session
        ExecutionManager(api_db).create_execution(
            execution_id, pipeline_name, runtime_params=runtime_params
        )
    end("start")

    db = Session(engine)
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), FakeWorkers())
    real_drive = runner._drive_execution  # planning ends where the drive loop begins

    def timed_drive(*a: Any, **kw: Any) -> Any:
        end("plan")
        begin()
        try:
            return real_drive(*a, **kw)
        finally:
            end("drive")

    runner._drive_execution = timed_drive
    begin()
    runner.run_pipeline_jobs(execution_id, pipeline_name, runtime_params)

    begin()
    with Session(engine) as route_db:  # the route's own session, as a request has
        stats = ReflowManager(route_db).get_execution_stats(execution_id)
        response_mb = len(json.dumps(redact_row(stats or {}), default=str)) / 1e6
    end("stats")

    state = db.execute(
        text("SELECT state, total_jobs, jobs_completed FROM executions WHERE execution_id=:e"),
        {"e": execution_id},
    ).one()
    result: Dict[str, Any] = {
        "records": args.records,
        "records_per_job": args.records_per_job,
        "pushed_mb": round(pushed_mb, 1),
        "hook": args.hook,
        "stats_response_mb": round(response_mb, 2),
        "final_state": state[0],
        "jobs": state[1],
        "jobs_completed": state[2],
        **{f"{p}_{k}": v for p, d in phases.items() for k, v in d.items()},
    }
    if args.json:
        print(json.dumps(result))
    else:
        for k, v in result.items():
            print(f"{k:>26}: {v}")


if __name__ == "__main__":
    main()
