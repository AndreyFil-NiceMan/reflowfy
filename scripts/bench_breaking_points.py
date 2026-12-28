"""Benchmark: the loads that used to lock up or lose work, against the running dev stack.

    ./scripts/e2e_dev.sh up --distributed
    .venv/bin/python scripts/bench_breaking_points.py

Four checks over the real manager, Kafka and workers (about two minutes):

- ``burst``: N simultaneous ``GET /executions/{id}/stats``; the slowest answer and the
  slowest ``/health`` meanwhile;
- ``open_runs``: 45 runs kept open by a one-job-a-minute rate; how long a list and a
  cancel take beside them;
- ``restart``: the manager killed under those runs; how many get a dispatch loop again;
- ``large_jobs``: pushed jobs above Kafka's 1 MiB message limit; records delivered.

Prints one JSON line per check. Results: docs/perf/breaking-points.md.
"""

import argparse
import asyncio
import json
import subprocess
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List

import httpx

MANAGER = "http://localhost:8002"
SINK = "http://localhost:8090"
CONTAINER = "reflofy-e2e-reflow-manager"
POSTGRES = "reflofy-e2e-postgres"
TERMINAL = ("completed", "failed", "cancelled")


def show(check: str, **numbers: Any) -> None:
    print(json.dumps({"check": check, **numbers}), flush=True)


async def timed(http: httpx.AsyncClient, method: str, path: str) -> Dict[str, Any]:
    start = time.monotonic()
    try:
        status: Any = (await http.request(method, path)).status_code
    except httpx.HTTPError as exc:
        status = type(exc).__name__
    return {"status": status, "seconds": round(time.monotonic() - start, 2)}


async def start(http: httpx.AsyncClient, records: List[Any], **options: Any) -> str:
    execution_id = f"bench-{uuid.uuid4().hex[:12]}"
    body = {
        "pipeline_name": "dist_ids_b100",
        "execution_id": execution_id,
        "runtime_params": {"records": records, "run": execution_id},
        **options,
    }
    try:
        await http.post("/run", json=body)
    except httpx.HTTPError:
        pass  # what a locked-up manager answers; the later checks count it
    return execution_id


@asynccontextmanager
async def slowest_health() -> AsyncIterator[List[float]]:
    """The slowest ``/health`` answer while the block runs (the chart's probe gives up at 5 s)."""
    slowest = [0.0]

    async def watch(http: httpx.AsyncClient) -> None:
        while True:
            start = time.monotonic()
            try:
                await http.get("/health")
            finally:
                slowest[0] = max(slowest[0], round(time.monotonic() - start, 2))
            await asyncio.sleep(0.05)

    async with httpx.AsyncClient(base_url=MANAGER, timeout=120) as http:
        watcher = asyncio.create_task(watch(http))
        try:
            yield slowest
        finally:
            await asyncio.sleep(0.1)
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)


async def burst(http: httpx.AsyncClient, execution_id: str, count: int, rounds: int) -> None:
    """Whether a burst locks the manager up depends on how its requests interleave."""
    path = f"/executions/{execution_id}/stats"
    answers: List[Dict[str, Any]] = []
    async with slowest_health() as health:
        for _ in range(rounds):
            answers += await asyncio.gather(*(timed(http, "GET", path) for _ in range(count)))
    show(
        "burst",
        requests=count,
        rounds=rounds,
        not_answered=sum(a["status"] != 200 for a in answers),
        slowest_seconds=max(a["seconds"] for a in answers),
        slowest_health_seconds=health[0],
    )


def _owned(run_ids: List[str]) -> int:
    ids = ",".join(f"'{r}'" for r in run_ids)
    query = (
        f"SELECT count(*) FROM executions WHERE execution_id IN ({ids}) AND state = 'running' "
        "AND driver_heartbeat_at > (now() at time zone 'utc') - interval '20 seconds'"
    )
    command = ["docker", "exec", POSTGRES, "psql", "-U", "reflowfy", "-d", "reflowfy", "-tAc"]
    answer = subprocess.run([*command, query], capture_output=True, text=True, check=True)
    return int(answer.stdout)


async def open_runs(count: int) -> List[str]:
    records = [{"id": n} for n in range(1000)]
    async with slowest_health() as health:
        async with httpx.AsyncClient(base_url=MANAGER, timeout=5) as quick:
            runs = [await start(quick, records, rate_limit=1) for _ in range(count)]
        await asyncio.sleep(15)  # until every run is planned and being dispatched
        async with httpx.AsyncClient(base_url=MANAGER, timeout=10) as limited:
            listed = await timed(limited, "GET", "/executions?limit=1")
            cancelled = await timed(limited, "POST", f"/executions/{runs[0]}/cancel")
    show(
        "open_runs",
        runs=count,
        list=listed,
        cancel=cancelled,
        slowest_health_seconds=health[0],
        with_a_dispatch_loop=_owned(runs[1:]),
    )
    return runs


async def restart(http: httpx.AsyncClient, runs: List[str]) -> None:
    for command in ("kill", "start"):
        docker = await asyncio.create_subprocess_exec(
            "docker", command, CONTAINER, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        await docker.wait()
    while (await timed(http, "GET", "/health"))["status"] != 200:
        await asyncio.sleep(1)
    await asyncio.sleep(40)
    show("restart", interrupted=len(runs), with_a_dispatch_loop_after_40s=_owned(runs))


async def ended(http: httpx.AsyncClient, execution_id: str, seconds: float) -> str:
    """The run's state once it has ended, or the last one seen after ``seconds``."""
    deadline = time.monotonic() + seconds
    state = ""
    while time.monotonic() < deadline and state not in TERMINAL:
        await asyncio.sleep(1)
        state = (await http.get(f"/executions/{execution_id}/stats")).json().get("state", "")
    return state


async def large_jobs(http: httpx.AsyncClient) -> None:
    records = [{"id": n, "text": "x" * 20_000} for n in range(500)]
    execution_id = await start(http, records)
    state = await ended(http, execution_id, 60)
    async with httpx.AsyncClient(base_url=SINK, timeout=30) as sink:
        delivered = (await sink.get(f"/ids/{execution_id}")).json()["ids"]
    show("large_jobs", records=500, job_mb=2.0, state=state, delivered=len(delivered))


async def main() -> None:
    parser = argparse.ArgumentParser(description="Loads that used to break the manager")
    parser.add_argument("--runs", type=int, default=45)
    parser.add_argument("--only", choices=("large_jobs", "burst", "runs"))
    args = parser.parse_args()
    limits = httpx.Limits(max_connections=None)
    async with httpx.AsyncClient(base_url=MANAGER, timeout=180, limits=limits) as http:
        if args.only in (None, "large_jobs"):
            await large_jobs(http)
        if args.only in (None, "burst"):
            done = await start(http, [{"id": n} for n in range(20_000)])  # 200 jobs
            state = await ended(http, done, 300)
            if state == "completed":
                for count in (10, 15):
                    await burst(http, done, count, rounds=30)
            else:
                show("burst", problem="its run did not complete", state=state)
        if args.only in (None, "runs"):
            runs = await open_runs(args.runs)
            try:
                await restart(http, runs[1:])
            finally:
                for run in runs:
                    await timed(http, "POST", f"/executions/{run}/cancel")


if __name__ == "__main__":
    asyncio.run(main())
