"""Fil's case, measured: long rate-limited jobs on every worker, and other runs beside them.

Starts ``--limited`` runs (default 6, one per worker of the distributed dev stack) of
``dist_record_rate``, each ONE job of ``--records`` (1000) records at ``--rate`` (1) records
a minute: about 17 hours of sending per job. Then, every ``--every`` seconds for
``--minutes``, it starts an unlimited run of 60 records in 6 jobs and times it, and it samples
every limited job: on a worker (``running``) or waiting in the queue (``pending`` /
``dispatched``), and how many records it has sent. At the end it cancels the limited runs.

Before parking, each limited job held its worker for the whole 17 hours: with one per
worker, the pool was full and every unlimited run waited (here: until the 120 s timeout).
With parking, a limited job holds a worker only while it sends its slice, so the unlimited
runs take seconds and each limited run still sends at its rate (one record a minute).

    ./scripts/e2e_dev.sh up --distributed
    uv run python scripts/bench_record_rate_parking.py [--minutes 5] > out.jsonl

Prints one JSON line per free run, then a summary line. Exit 1 when a free run did not
complete, a limited run sent faster than its rate allows, or one sent nothing.
"""

import argparse
import json
import os
import sys
import time
import uuid
from typing import Any, Dict, List

import httpx

MANAGER = os.getenv("E2E_DIST_MANAGER_URL", "http://localhost:8002")
SINK = os.getenv("E2E_DIST_SINK_URL", "http://localhost:8090")
SINK_INTERNAL = os.getenv("E2E_DIST_SINK_INTERNAL_URL", "http://e2e-sink:8080")
PIPELINE = "dist_record_rate"
TERMINAL = ("completed", "failed", "cancelled")


class Stack:
    def __init__(self) -> None:
        self.http = httpx.Client(timeout=60.0)

    def run(self, run: str, total: int, per_job: int, record_rate_limit: float) -> str:
        response = self.http.post(
            f"{MANAGER}/run",
            json={
                "pipeline_name": PIPELINE,
                "runtime_params": {
                    "run": run,
                    "sink_url": SINK_INTERNAL,
                    "total": total,
                    "per_job": per_job,
                },
                "record_rate_limit": record_rate_limit,
            },
        )
        assert response.status_code == 202, response.text
        return str(response.json()["execution_id"])

    def stats(self, execution_id: str) -> Dict[str, Any]:
        return dict(self.http.get(f"{MANAGER}/executions/{execution_id}/stats").json())

    def job(self, execution_id: str) -> Dict[str, Any]:
        jobs = self.http.get(f"{MANAGER}/executions/{execution_id}/jobs").json()
        return dict(jobs[0]) if jobs else {}

    def ids(self, run: str) -> List[Any]:
        return list(self.http.get(f"{SINK}/ids/{run}").json()["ids"])

    def reset(self, run: str) -> None:
        self.http.delete(f"{SINK}/reset/{run}")

    def wait(self, execution_id: str, timeout: float) -> Dict[str, Any]:
        deadline = time.time() + timeout
        stats: Dict[str, Any] = {}
        while time.time() < deadline:
            stats = self.stats(execution_id)
            if stats["state"] in TERMINAL:
                break
            time.sleep(0.25)
        return stats


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--limited", type=int, default=6, help="long limited runs (one job each)")
    parser.add_argument("--records", type=int, default=1000, help="records per limited job")
    parser.add_argument("--rate", type=float, default=1.0, help="records/min per limited run")
    parser.add_argument("--minutes", type=float, default=5.0, help="how long to watch")
    parser.add_argument("--every", type=float, default=30.0, help="seconds between free runs")
    parser.add_argument("--free-timeout", type=float, default=120.0)
    args = parser.parse_args()

    stack = Stack()
    key = uuid.uuid4().hex[:8]
    limited = {f"park-bench-{key}-{i}": "" for i in range(args.limited)}
    started = time.time()
    for run in limited:
        stack.reset(run)
        limited[run] = stack.run(run, args.records, args.records, args.rate)

    samples: Dict[str, Dict[str, int]] = {run: {} for run in limited}
    free_runs: List[Dict[str, Any]] = []
    problems: List[str] = []
    next_free = time.time() + 5  # let every limited job take its first slice
    try:
        while time.time() - started < args.minutes * 60:
            for run, execution in limited.items():
                state = stack.job(execution).get("state", "none")
                samples[run][state] = samples[run].get(state, 0) + 1
            if time.time() >= next_free:
                free = f"park-bench-{key}-free-{len(free_runs)}"
                stack.reset(free)
                t0 = time.time()
                execution = stack.run(free, 60, 10, 0)
                stats = stack.wait(execution, args.free_timeout)
                took = time.time() - t0
                arrived = len(stack.ids(free))
                line = {
                    "free_run": len(free_runs),
                    "at_seconds": round(t0 - started, 1),
                    "state": stats.get("state"),
                    "seconds": round(took, 2),
                    "records": arrived,
                }
                free_runs.append(line)
                print(json.dumps(line), flush=True)
                if stats.get("state") != "completed" or arrived != 60:
                    problems.append(f"free run {len(free_runs) - 1}: {stats.get('state')}")
                    stack.http.post(f"{MANAGER}/executions/{execution}/cancel")
                stack.reset(free)
                next_free = time.time() + args.every
            time.sleep(1.0)
    finally:
        watched = time.time() - started
        sent = {run: len(stack.ids(run)) for run in limited}
        jobs = {run: stack.job(execution) for run, execution in limited.items()}
        for execution in limited.values():
            stack.http.post(f"{MANAGER}/executions/{execution}/cancel")
        for run in limited:
            stack.reset(run)

    # The bucket holds one token at the start; then the rate.
    allowed = 1 + args.rate * watched / 60.0
    for run, n in sent.items():
        if n > allowed + 1:
            problems.append(f"{run} sent {n} records, more than {allowed:.1f} allowed")
        if n == 0:
            problems.append(f"{run} sent nothing")
    on_worker = sum(s.get("running", 0) for s in samples.values())
    total_samples = sum(sum(s.values()) for s in samples.values())
    summary = {
        "summary": True,
        "limited_runs": args.limited,
        "records_per_job": args.records,
        "rate_per_minute": args.rate,
        "watched_seconds": round(watched, 1),
        "records_sent_per_limited_run": sorted(sent.values()),
        "records_allowed_per_run": round(allowed, 1),
        "limited_job_on_a_worker_fraction": round(on_worker / max(total_samples, 1), 3),
        "limited_job_states": samples,
        "parks_per_job": sorted(
            int((j.get("stats") or {}).get("record_rate_parks", 0)) for j in jobs.values()
        ),
        "free_runs": len(free_runs),
        "free_run_seconds_max": max((f["seconds"] for f in free_runs), default=None),
        "free_run_seconds_median": (
            sorted(f["seconds"] for f in free_runs)[len(free_runs) // 2] if free_runs else None
        ),
        "problems": problems,
        "ok": not problems,
    }
    print(json.dumps(summary), flush=True)
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
