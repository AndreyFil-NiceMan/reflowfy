"""Pipelines for the record rate limit benchmark (``scripts/bench_record_rate.py``).

``dist_rr_bench`` generates ``total`` records in jobs of ``per_job`` and sends them one way,
chosen by ``shape``; the run's ``record_rate_limit`` comes from ``/run``. Every shape
delivers to the sink, which stamps when each request arrived, so the benchmark measures
the rate from outside:

per_record      api_destination per record: one PUT per record
batch           a destination of the user's own: one POST per job (pacing ``batch``)
fan_out         per_record to two channels (``<run>`` and ``<run>-b``): two tokens a record
router          @destination(per_record=True) choosing channel ``<run>`` or ``<run>-b``
retry_records   per_record, the sink refuses each record's first request (503) and the
                destination retries it (a retry must not pay again, nor go over the rate)
slow_step       per_record behind a per-record transformation that sleeps ``slow_ms``
kafka           kafka_destination to topic ``rr-bench-<run>`` (times from the broker)

``dist_rr_bench_push`` is the PushPipeline: the pushed records, per_record, in jobs of
``records_per_job`` (100).
"""

import asyncio
from typing import Any, Dict, Iterator, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    PushPipeline,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    chunk,
    destination,
    fan_out,
    job,
    kafka_destination,
    transformation,
)
from reflowfy.destinations.api import api_destination
from reflowfy.destinations.base import RetryConfig
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
KAFKA = "reflofy-e2e-kafka:29092"


class RrBenchParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("Sink base URL as workers see it", default=SINK)]
    total: Annotated[NotRequired[int], Param("Records to generate", default=600)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=50)]
    shape: Annotated[NotRequired[str], Param("How the records are sent", default="per_record")]
    slow_ms: Annotated[NotRequired[int], Param("slow_step: ms per record", default=0)]


def _per_record(sink: str, channel: str, attempts: int = 1) -> BaseDestination:
    return each_record(
        api_destination(
            url=f"{sink}/record/{channel}/{{id}}",
            method="PUT",
            retry_config=RetryConfig(max_attempts=attempts, min_wait_seconds=0, max_wait_seconds=0),
        )
    )


class _BatchPost(BaseDestination):
    """One POST of the job's records to ``/ingest/<channel>``: the default ``batch`` pacing."""

    def __init__(self, url: str) -> None:
        super().__init__({"url": url}, RetryConfig(max_attempts=1))
        self.url = url

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.post(self.url, json={"records": records})
            response.raise_for_status()

    async def health_check(self) -> bool:
        return True


@transformation(per_record=True)
async def rr_bench_slow(record: Record, runtime_params: Dict[str, Any]) -> Record:
    await asyncio.sleep(int(runtime_params.get("slow_ms", 0)) / 1000)
    return record


@destination(per_record=True)
def rr_bench_router(record: Record, runtime_params: Dict[str, Any]) -> BaseDestination:
    sink = runtime_params.get("sink_url", SINK)
    channel = runtime_params["run"] + ("-b" if record["id"] % 2 else "")
    return api_destination(url=f"{sink}/record/{channel}/{{id}}", method="PUT")


class RrBench(AbstractPipeline[RrBenchParams]):
    name = "dist_rr_bench"
    description = "Benchmark: generated records sent one way per shape, under record_rate_limit"

    def define_jobs(self, runtime_params: RrBenchParams) -> Iterator[Any]:
        records = [{"id": i} for i in range(1, runtime_params.get("total", 600) + 1)]
        for part in chunk(records, runtime_params.get("per_job", 50)):
            yield job(part)

    def define_transformations(
        self, records: Records, runtime_params: RrBenchParams
    ) -> Transformations:
        return [rr_bench_slow] if runtime_params.get("shape") == "slow_step" else []

    def define_destination(self, records: Records, runtime_params: RrBenchParams) -> Any:
        sink = runtime_params.get("sink_url", SINK)
        run = runtime_params["run"]
        shape = runtime_params.get("shape", "per_record")
        if shape == "batch":
            return _BatchPost(f"{sink}/ingest/{run}")
        if shape == "fan_out":
            return fan_out(_per_record(sink, run), _per_record(sink, f"{run}-b"))
        if shape == "router":
            return rr_bench_router
        if shape == "retry_records":
            return _per_record(sink, run, attempts=3)
        if shape == "kafka":
            return kafka_destination(bootstrap_servers=KAFKA, topic=f"rr-bench-{run}")
        return _per_record(sink, run)


class RrBenchPushParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("Sink base URL as workers see it", default=SINK)]


class RrBenchPush(PushPipeline[RrBenchPushParams]):
    name = "dist_rr_bench_push"
    description = "Benchmark: pushed records, one PUT each, under record_rate_limit"

    def define_transformations(
        self, records: Records, runtime_params: RrBenchPushParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: RrBenchPushParams) -> Any:
        return _per_record(runtime_params.get("sink_url", SINK), runtime_params["run"])
