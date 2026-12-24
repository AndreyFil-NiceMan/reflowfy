"""Exercise a real PostgreSQL crash during parking using a disposable private cluster.

Run as an unprivileged user on an isolated test host with initdb and pg_ctl
on PATH. Never opens a connection to a configured service database.
"""

import argparse
import asyncio
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time

from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from reflowfy.store.models import Base, Execution, Job
from reflowfy.worker.executor import WorkerExecutor, _Park
from reflowfy.worker.job_stats import JobStats


async def exercise(directory: Path, downtime: float) -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    data = directory / "data"
    password = secrets.token_hex(16)
    pwfile = directory / "pw"
    pwfile.write_text(password)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    await asyncio.to_thread(
        subprocess.run,
        [
            "initdb",
            "-D",
            str(data),
            "-U",
            "bench",
            "--pwfile",
            str(pwfile),
            "-A",
            "scram-sha-256",
            "--no-locale",
            "-E",
            "UTF8",
        ],
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
    )

    def control(*args: str) -> None:
        subprocess.run(
            ["pg_ctl", "-D", str(data), "-w", "-l", str(directory / "postgres.log"), *args],
            env=env,
            check=True,
        )

    def start() -> None:
        control("-o", f"-p {port} -h 127.0.0.1 -c unix_socket_directories=''", "start")

    start()
    url = f"postgresql://bench:{password}@127.0.0.1:{port}/postgres"
    engine = create_engine(url, pool_pre_ping=True)
    worker = WorkerExecutor(database_url=url)
    restart = None
    try:
        Base.metadata.create_all(engine)
        with Session(engine) as db:
            db.add(
                Execution(
                    execution_id="run", pipeline_name="demo", state="running", plan_complete=True
                )
            )
            db.flush()
            db.add(
                Job(
                    job_id="job",
                    execution_id="run",
                    job_payload={},
                    state="running",
                    claimed_by="owner",
                    parked_sent=0,
                    parked_records={"records": list(range(100))},
                )
            )
            db.commit()

        async def recover():
            await asyncio.sleep(downtime)
            await asyncio.to_thread(start)

        @event.listens_for(worker._engine.sync_engine, "before_cursor_execute")
        def interrupt(conn, cursor, statement, params, context, many):
            nonlocal restart
            if restart is None and statement.startswith("UPDATE jobs SET"):
                control("stop", "-m", "immediate")
                restart = asyncio.create_task(recover())

        stats = JobStats()
        stats.claim_token = "owner"
        stats.records_output = 1
        started = time.monotonic()
        ok = await asyncio.wait_for(
            worker._park("run", "job", stats, _Park(1, 100, 60), "demo"), downtime + 65
        )
        assert restart is not None
        await restart
        with Session(engine) as db:
            job = db.get(Job, "job")
            assert (
                ok
                and job
                and job.state == "pending"
                and job.parked_sent == job.processed_records == 1
            )
            assert job.parked_records == {"records": list(range(100))}
            assert db.get(Execution, "run").state == "running"
            print(
                f"PASS outage={downtime}s elapsed={time.monotonic()-started:.2f}s state=pending cursor=1 saved=100"
            )
    finally:
        if restart is not None and not restart.done():
            restart.cancel()
            await asyncio.gather(restart, return_exceptions=True)
        await worker.close()
        engine.dispose()
        if (data / "postmaster.pid").exists():
            control("stop", "-m", "fast")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--downtime", type=float, default=10)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(exercise(Path(directory), args.downtime))
