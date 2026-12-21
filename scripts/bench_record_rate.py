"""Measure ``record_rate_limit`` from outside, on a distributed stack, in every shape.

Runs ``dist_rr_bench`` / ``dist_rr_bench_push`` (tests/e2e_distributed/pipelines/
dist_rr_bench_pipelines.py) against a manager and the delivery sink, and times when every
record arrived: on the sink (each request is stamped) or, for Kafka, from the broker's
message timestamps. For each scenario it reports

* the rate achieved: records after the first one-second burst, over the time they took;
* the most records in any 1 s and 10 s window, against what the limit allows there:
  ``rate·T + one second's worth (the bucket) + one lease per worker``;
* duplicates and missing records;
* for runs alongside a limited one, how long an unlimited run took.

    ./scripts/e2e_dev.sh up --distributed
    uv run python scripts/bench_record_rate.py [--only name,name] > out.jsonl
    uv run python scripts/bench_record_rate.py --profile scheduler
    uv run python scripts/bench_record_rate.py --profile slow  # 100 records at 5/min

Exit 1 when a scenario breaks its bound, loses or duplicates records, or reaches less than
``--min-fraction`` (0.8) of its rate.
"""

import argparse
import asyncio
import json
import math
import os
import sys
import subprocess
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

import httpx

MANAGER = os.getenv("E2E_DIST_MANAGER_URL", "http://localhost:8002")
SINK = os.getenv("E2E_DIST_SINK_URL", "http://localhost:8090")
SINK_INTERNAL = os.getenv("E2E_DIST_SINK_INTERNAL_URL", "http://e2e-sink:8080")
KAFKA = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
WORKERS = int(os.getenv("BENCH_WORKERS", "6"))
LEASE_MAX = 100
TERMINAL = ("completed", "failed", "cancelled")


@dataclass
class Scenario:
    name: str
    rate: float  # records per minute (tokens: a fan-out record costs two)
    total: int
    per_job: int = 20
    shape: str = "per_record"
    push: bool = False
    extra: Dict[str, Any] = field(default_factory=dict)  # /run body
    params: Dict[str, Any] = field(default_factory=dict)  # runtime params
    channels: Tuple[str, ...] = ("",)  # suffixes of the run key the records land on
    sink_rules: Dict[str, Any] = field(default_factory=dict)
    during: Optional[Callable[["Bench", str, str], Dict[str, Any]]] = None
    expect_rate: Optional[float] = None  # when the rate changes mid-run: the final rate


class Bench:
    def __init__(self) -> None:
        self.http = httpx.Client(timeout=60.0)

    # ----- the stack -------------------------------------------------------------------

    def run(self, pipeline: str, params: Dict[str, Any], **body: Any) -> str:
        response = self.http.post(
            f"{MANAGER}/run",
            json={"pipeline_name": pipeline, "runtime_params": params, **body},
        )
        assert response.status_code == 202, response.text
        return str(response.json()["execution_id"])

    def stats(self, execution_id: str) -> Dict[str, Any]:
        return dict(self.http.get(f"{MANAGER}/executions/{execution_id}/stats").json())

    def wait(self, execution_id: str, timeout: float = 900) -> Dict[str, Any]:
        deadline = time.time() + timeout
        stats: Dict[str, Any] = {}
        while time.time() < deadline:
            stats = self.stats(execution_id)
            if stats["state"] in TERMINAL and not stats.get("jobs_running"):
                return stats
            time.sleep(0.5)
        raise TimeoutError(f"{execution_id} still {stats.get('state')} after {timeout}s")

    def jobs(self, execution_id: str) -> List[Dict[str, Any]]:
        body = self.http.get(
            f"{MANAGER}/executions/{execution_id}/jobs", params={"limit": 100000}
        ).json()
        return list(body["jobs"] if isinstance(body, dict) else body)

    def arrivals(self, channel: str) -> List[Tuple[float, int, Any]]:
        body = self.http.get(f"{SINK}/ids/{channel}").json()
        out: List[Tuple[float, int, Any]] = []
        ids = list(body["ids"])
        position = 0
        for batch in body["batches"]:
            size = int(batch["size"])
            out.append((float(batch["at"]), size, ids[position : position + size]))
            position += size
        return out

    def reset(self, channel: str) -> None:
        self.http.post(f"{SINK}/reset/{channel}")

    def rules(self, channel: str, rules: Dict[str, Any]) -> None:
        self.http.post(f"{SINK}/config/{channel}", json=rules)

    def kafka_arrivals(self, topic: str, expected: int) -> List[Tuple[float, int, Any]]:
        from aiokafka import AIOKafkaConsumer

        async def read() -> List[Tuple[float, int, Any]]:
            consumer = AIOKafkaConsumer(
                topic,
                bootstrap_servers=KAFKA,
                auto_offset_reset="earliest",
                group_id=f"bench-{uuid.uuid4().hex[:8]}",
                security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
                sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
                sasl_plain_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
                sasl_plain_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
            )
            await consumer.start()
            got: List[Tuple[float, int, Any]] = []
            try:
                deadline = time.time() + 60
                while len(got) < expected and time.time() < deadline:
                    batch = await consumer.getmany(timeout_ms=1000)
                    for messages in batch.values():
                        for message in messages:
                            value = json.loads(message.value)
                            got.append((message.timestamp / 1000, 1, [value.get("id")]))
            finally:
                await consumer.stop()
            return got

        return asyncio.run(read())


# ----- the numbers ------------------------------------------------------------------------


def most_in_window(times: List[Tuple[float, int]], seconds: float) -> int:
    """The most records that arrived in any ``seconds``-long window."""
    ordered = sorted(times)
    best = held = start = 0
    for end in range(len(ordered)):
        held += ordered[end][1]
        while ordered[end][0] - ordered[start][0] >= seconds:
            held -= ordered[start][1]
            start += 1
        best = max(best, held)
    return best


def allowed(rate_per_minute: float, seconds: float, workers: int) -> float:
    """What the limit lets through in a window: rate·T, the bucket, a lease per worker."""
    per_second = rate_per_minute / 60
    lease = max(1, min(LEASE_MAX, int(per_second)))
    return per_second * seconds + max(1.0, per_second) + workers * lease


def achieved_per_minute(times: List[Tuple[float, int]], rate_per_minute: float) -> float:
    """Records per minute after the first second's burst (what the bucket held)."""
    ordered = sorted(times)
    if len(ordered) < 2:
        return 0.0
    burst = max(1.0, rate_per_minute / 60)
    sent = 0
    for index, (_, size) in enumerate(ordered):
        sent += size
        if sent > burst:
            rest = ordered[index:]
            break
    else:
        return 0.0
    span = rest[-1][0] - rest[0][0]
    count = sum(size for _, size in rest) - rest[0][1]
    return count / span * 60 if span > 0 else math.inf


def report(
    scenario: Scenario,
    arrivals: List[Tuple[float, int, Any]],
    stats: Dict[str, Any],
    expected_ids: List[Any],
    rate: float,
    min_fraction: float,
) -> Dict[str, Any]:
    times = [(t, size) for t, size, _ in arrivals]
    received = [i for _, _, ids in arrivals for i in ids]
    missing = sorted(set(expected_ids) - set(received), key=str)
    duplicates = len(received) - len(set(received))
    achieved = achieved_per_minute(times, rate)
    windows = {
        f"max_{int(t)}s": (most_in_window(times, t), round(allowed(rate, t, WORKERS), 1))
        for t in (1.0, 10.0)
    }
    over = [name for name, (seen, bound) in windows.items() if seen > bound]
    total_seconds = (max(t for t, _ in times) - min(t for t, _ in times)) if times else 0.0
    problems = []
    if over:
        problems.append(f"over the limit in {', '.join(over)}")
    if missing:
        problems.append(f"{len(missing)} missing")
    if duplicates:
        problems.append(f"{duplicates} duplicates")
    if stats.get("state") != "completed":
        problems.append(f"ended {stats.get('state')}")
    if achieved < min_fraction * rate:
        problems.append(f"only {achieved / rate:.0%} of the rate")
    return {
        "scenario": scenario.name,
        "shape": scenario.shape if not scenario.push else "push",
        "rate_per_minute": rate,
        "records": len(received),
        "achieved_per_minute": round(achieved, 1),
        "achieved_fraction": round(achieved / rate, 3) if rate else None,
        "seconds": round(total_seconds, 2),
        **{name: {"seen": seen, "allowed": bound} for name, (seen, bound) in windows.items()},
        "duplicates": duplicates,
        "missing": len(missing),
        "state": stats.get("state"),
        "record_rate": stats.get("record_rate"),
        "ok": not problems,
        "problems": problems,
    }


# ----- scenarios --------------------------------------------------------------------------


def _patch_rate(new_rate: float, after_records: int) -> Callable[[Bench, str, str], Dict[str, Any]]:
    def change(bench: Bench, execution_id: str, channel: str) -> Dict[str, Any]:
        deadline = time.time() + 120
        while time.time() < deadline:
            if sum(size for _, size, _ in bench.arrivals(channel)) >= after_records:
                break
            time.sleep(0.2)
        changed_at = time.time()
        response = bench.http.patch(
            f"{MANAGER}/executions/{execution_id}/rate-limit",
            json={"record_rate_limit": new_rate},
        )
        assert response.status_code == 200, response.text
        return {"changed_at": changed_at}

    return change


def _beside_a_free_run(bench: Bench, execution_id: str, channel: str) -> Dict[str, Any]:
    """An unlimited run started while the limited one sends: how long it takes."""
    time.sleep(2)
    free = f"{channel}-free"
    bench.reset(free)
    started = time.time()
    free_id = bench.run(
        "dist_rr_bench",
        {"run": free, "sink_url": SINK_INTERNAL, "total": 120, "per_job": 20},
        record_rate_limit=0,
    )
    stats = bench.wait(free_id)
    took = time.time() - started
    limited_state = bench.stats(execution_id)["state"]
    bench.reset(free)
    return {
        "free_run_seconds": round(took, 2),
        "free_run_state": stats["state"],
        "limited_run_state_then": limited_state,
    }


def _restart_a_worker(bench: Bench, execution_id: str, channel: str) -> Dict[str, Any]:
    """A rolling deploy: one worker gets SIGTERM mid-run, drains its job and comes back."""
    time.sleep(4)
    done = subprocess.run(
        ["docker", "restart", "-t", "30", "reflofy-e2e-worker-2"], capture_output=True, text=True
    )
    return {"worker_restarted": done.returncode == 0}


def _two_more_limited_runs(bench: Bench, execution_id: str, channel: str) -> Dict[str, Any]:
    """Three limited runs at once: each must hold its own rate, none starve the others."""
    others = []
    for suffix in ("-r2", "-r3"):
        bench.reset(channel + suffix)
        others.append(
            (
                channel + suffix,
                bench.run(
                    "dist_rr_bench",
                    {
                        "run": channel + suffix,
                        "sink_url": SINK_INTERNAL,
                        "total": 200,
                        "per_job": 20,
                    },
                    record_rate_limit=600,
                ),
            )
        )
    results = []
    for other, other_id in others:
        stats = bench.wait(other_id)
        scenario = Scenario(other, 600, 200)
        results.append(
            report(scenario, bench.arrivals(other), stats, list(range(1, 201)), 600, 0.8)
        )
        bench.reset(other)
    return {
        "other_runs": [
            {k: r[k] for k in ("achieved_per_minute", "max_1s", "duplicates", "missing", "ok")}
            for r in results
        ],
        "other_runs_ok": all(r["ok"] for r in results),
    }


SCENARIOS: List[Scenario] = [
    Scenario("per_record_600", 600, 200),
    Scenario("per_record_60_low", 60, 25, per_job=5),
    Scenario("per_record_6000", 6000, 2000, per_job=50),
    Scenario("per_record_30000", 30000, 6000, per_job=100),
    Scenario("one_record_jobs", 600, 150, per_job=1),
    Scenario("big_jobs", 600, 200, per_job=200),
    # Longer than RECORD_RATE_PARK_SECONDS (10 s on this stack): sent in slices of 100,
    # parked between them; the rate must not notice, and other runs still get workers.
    Scenario("one_long_job_parked", 600, 600, per_job=600),
    Scenario("long_jobs_beside_a_free_run", 600, 600, per_job=300, during=_beside_a_free_run),
    Scenario("batch_destination", 600, 200, per_job=20, shape="batch"),
    Scenario("fan_out_two_tokens", 600, 100, shape="fan_out", channels=("", "-b")),
    Scenario("router", 600, 200, shape="router", channels=("", "-b")),
    Scenario(
        "retries_do_not_pay_twice",
        600,
        200,
        shape="retry_records",
        sink_rules={"record_fail_once_ids": list(range(1, 201, 3))},
    ),
    Scenario("slow_transformation", 600, 200, shape="slow_step", params={"slow_ms": 50}),
    Scenario("kafka", 1200, 400, per_job=50, shape="kafka"),
    Scenario("push_pipeline", 600, 200, push=True),
    Scenario("with_job_rate_limit", 600, 200, extra={"rate_limit": 120}),
    Scenario(
        "raised_mid_run",
        300,
        300,
        during=_patch_rate(1800, 40),
        expect_rate=1800,
    ),
    Scenario("beside_a_free_run", 600, 300, during=_beside_a_free_run),
    Scenario(
        "lowered_mid_run",
        1800,
        600,
        per_job=50,
        during=_patch_rate(300, 200),
        expect_rate=300,
    ),
    Scenario("worker_restarted_mid_run", 600, 300, during=_restart_a_worker),
    Scenario("three_limited_runs_at_once", 600, 200, during=_two_more_limited_runs),
]


PROFILES = {
    "all": SCENARIOS,
    "scheduler": [
        Scenario("medium_jobs", 600, 100, 20),
        Scenario("high_rate", 6000, 1000, 50),
        Scenario("singletons", 600, 100, 1),
        Scenario("shared_rate", 1200, 240, 20),
    ],
    "slow": [Scenario("five_per_minute", 5, 100, 100)],
}


def run_scenario(
    bench: Bench, scenario: Scenario, min_fraction: float, *, scheduler: bool = False
) -> Dict[str, Any]:
    run = f"rrb-{scenario.name}-{uuid.uuid4().hex[:6]}"
    channels = [run + suffix for suffix in scenario.channels]
    for channel in channels:
        bench.reset(channel)
        if scenario.sink_rules:
            bench.rules(channel, scenario.sink_rules)
    expected = list(range(1, scenario.total + 1))
    params: Dict[str, Any] = {"run": run, "sink_url": SINK_INTERNAL, **scenario.params}
    body: Dict[str, Any] = {"record_rate_limit": scenario.rate, **scenario.extra}
    if scheduler:
        params.update(total=scenario.total, per_job=scenario.per_job)
        execution_id = bench.run("dist_record_rate", params, **body)
    elif scenario.push:
        execution_id = bench.run(
            "dist_rr_bench_push", {**params, "records": [{"id": i} for i in expected]}, **body
        )
    else:
        params.update(total=scenario.total, per_job=scenario.per_job, shape=scenario.shape)
        execution_id = bench.run("dist_rr_bench", params, **body)
    during = scenario.during(bench, execution_id, channels[0]) if scenario.during else {}
    stats = bench.wait(
        execution_id, timeout=max(900, 120 * scenario.total / scenario.rate) if scheduler else 900
    )
    if scenario.shape == "kafka":
        arrivals = bench.kafka_arrivals(f"rr-bench-{run}", scenario.total)
    else:
        arrivals = [a for channel in channels for a in bench.arrivals(channel)]
    if scenario.shape == "fan_out":
        expected = expected * 2  # each record twice: once per channel
    rate = scenario.rate
    if scenario.expect_rate is not None and during.get("changed_at"):
        # Judge what arrived after the change against the new rate.
        after = [a for a in arrivals if a[0] >= during["changed_at"] + 1.0]
        before_ids = {i for t, _, ids in arrivals if t < during["changed_at"] + 1.0 for i in ids}
        result = report(
            scenario,
            after,
            stats,
            [i for i in expected if i not in before_ids],
            scenario.expect_rate,
            min_fraction,
        )
        result["records"] = sum(size for _, size, _ in arrivals)
        received = [i for _, _, ids in arrivals for i in ids]
        result["missing"] = len(set(range(1, scenario.total + 1)) - set(received))
        result["duplicates"] = len(received) - len(set(received))
    else:
        if scenario.shape == "fan_out":
            received = [i for _, _, ids in arrivals for i in ids]
            result = report(scenario, arrivals, stats, list(set(expected)), rate, min_fraction)
            result["duplicates"] = len(received) - 2 * len(set(received))
            result["missing"] = 2 * scenario.total - len(received)
            if result["duplicates"] or result["missing"]:
                result["ok"] = False
            else:
                result["problems"] = [p for p in result["problems"] if "duplicates" not in p]
                result["ok"] = not result["problems"]
        else:
            result = report(scenario, arrivals, stats, expected, rate, min_fraction)
    jobs = bench.jobs(execution_id)
    result["jobs"] = len(jobs)
    if scheduler:
        result["execution_id"] = execution_id
        for metric in ("record_rate_refills", "record_rate_preallocated", "record_rate_parks"):
            result[metric] = sum((j.get("stats") or {}).get(metric, 0) for j in jobs)
        timestamps = sorted(t for t, _, _ in arrivals)
        gaps = sorted(b - a for a, b in zip(timestamps, timestamps[1:]))
        if gaps:
            result["p95_gap_seconds"] = round(gaps[math.ceil(0.95 * len(gaps)) - 1], 3)
            result["max_gap_seconds"] = round(gaps[-1], 3)
    result["jobs_waited"] = sum(
        1 for j in jobs if (j.get("stats") or {}).get("record_rate_wait_seconds")
    )
    result.update(during)
    if during.get("other_runs_ok") is False:
        result["problems"].append("another limited run running beside it missed its rate")
        result["ok"] = False
    if during.get("worker_restarted") is False:
        result["problems"].append("could not restart the worker")
        result["ok"] = False
    if "free_run_seconds" in during and during.get("limited_run_state_then") != "running":
        result["problems"].append("the limited run ended before the free run: not a test")
        result["ok"] = False
    for channel in channels:
        bench.reset(channel)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--profile", choices=PROFILES, default="all")
    parser.add_argument("--only", help="comma-separated scenario names")
    parser.add_argument("--min-fraction", type=float, default=0.8)
    args = parser.parse_args()
    wanted = set(args.only.split(",")) if args.only else None
    if wanted and wanted - {s.name for s in PROFILES[args.profile]}:
        parser.error("Unknown scenario for selected profile")
    bench = Bench()
    failed = 0
    for scenario in PROFILES[args.profile]:
        if wanted and scenario.name not in wanted:
            continue
        started = time.time()
        try:
            result = run_scenario(
                bench, scenario, args.min_fraction, scheduler=args.profile != "all"
            )
        except Exception as exc:  # a scenario that breaks is a result too
            result = {"scenario": scenario.name, "ok": False, "problems": [repr(exc)]}
        result["wall_seconds"] = round(time.time() - started, 1)
        failed += not result["ok"]
        print(json.dumps(result), flush=True)  # one JSON line per scenario: redirect to keep
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
