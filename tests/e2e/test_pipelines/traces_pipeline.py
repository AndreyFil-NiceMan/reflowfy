"""``e2e_traces``: a run of ``jobs`` jobs whose traces ``tests/e2e/test_job_traces.py`` reads.

Every job has each kind of step a trace shows: the record check, a per-record step that
retries once, skips one record and drops one that raises, a declined step, dedup and two
destinations (one optional, failing). By number: ``fail_job`` fails in its batch step;
``slow_job`` and ``drop_job`` take longer than the stack's REFLOWFY_TRACE_SLOW_JOB_SECONDS,
so their traces are always kept. The slow one also writes to Kafka and starts a child run;
the dropped one has more bad records than a span has events, then raises ``SkipJob``.
``wide_job``, slow too, routes each record to an address of its own, more than the stack's
REFLOWFY_TRACE_MAX_BUFFERED_SPANS; ``retry_job`` fails its first run and is retried.
``sick_job``'s destination does not answer its health check; ``lost_job`` gets no destination:
the hook raises.
"""

import os
import time
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Destinations,
    Param,
    Record,
    Records,
    RetryConfig,
    RuntimeParams,
    BaseDestination,
    JobRetryConfig,
    SkipJob,
    destination,
    SkipRecord,
    Transformations,
    api_destination,
    fan_out,
    job,
    kafka_destination,
    pipeline_destination,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]

QUICK = RetryConfig(max_attempts=2, min_wait_seconds=0, max_wait_seconds=0.1, multiplier=0.01)


class TracesParams(RuntimeParams, total=False):
    run: str
    jobs: Annotated[NotRequired[int], Param(default=20)]
    fail_job: Annotated[NotRequired[int], Param(default=0)]
    slow_job: Annotated[NotRequired[int], Param(default=0)]
    drop_job: Annotated[NotRequired[int], Param(default=0)]
    wide_job: Annotated[NotRequired[int], Param(default=0)]
    retry_job: Annotated[NotRequired[int], Param(default=0)]
    sick_job: Annotated[NotRequired[int], Param(default=0)]
    lost_job: Annotated[NotRequired[int], Param(default=0)]
    plan_seconds: Annotated[NotRequired[float], Param(default=0.0)]  # per job
    number: Annotated[int, Param(internal=True)]


def _slow(params: TracesParams) -> List[Any]:
    return [n for n in map(params.get, ("slow_job", "drop_job", "wide_job")) if n]


@destination(name="e2e_traces_router", per_record=True, on_error="skip")
def router(record: Record, runtime_params: TracesParams) -> BaseDestination:
    """An address per record, on purpose: a span per send."""
    if record["n"] == 0:
        raise KeyError("secret-value")
    url = f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}/wide-{record['n']}"
    return api_destination(url=url, retry_config=QUICK)


@transformation("e2e_traces_check", per_record=True, concurrency=1, on_error="skip", retry=QUICK)
async def check(record: Record, runtime_params: TracesParams) -> Record:
    if record["n"] == 1:
        raise SkipRecord("no price")
    if record["n"] == 2 or runtime_params.get("number") == runtime_params.get("drop_job"):
        raise ConnectionError("secret-value")  # retried once, then the record is dropped
    return record


@transformation("e2e_traces_declined")
def declined(records: Records, runtime_params: TracesParams) -> Records:
    return records


@transformation("e2e_traces_batch")
def batch(records: Records, runtime_params: TracesParams) -> Records:
    if runtime_params.get("number") == runtime_params.get("fail_job"):
        raise ValueError("secret-value")
    if runtime_params.get("number") == runtime_params.get("retry_job"):
        if not runtime_params.get("is_retry"):
            raise ConnectionError("secret-value")
    if runtime_params.get("number") in _slow(runtime_params):
        time.sleep(5.5)
    if runtime_params.get("number") == runtime_params.get("drop_job"):
        raise SkipJob("secret-value")
    return records


class TracesPipeline(AbstractPipeline[TracesParams]):
    name = "e2e_traces"
    record_type = Dict[str, Any]
    enable_duplicate_records = False
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=1)  # not of a ValueError

    def define_jobs(self, runtime_params: TracesParams) -> Any:
        run = runtime_params.get("run", "x")
        for number in range(1, runtime_params.get("jobs", 20) + 1):
            many = (runtime_params.get("drop_job"), runtime_params.get("wide_job"))
            count = 30 if number in many else 5
            records: List[Record] = [{"n": n, "id": f"{run}-{number}-{n}"} for n in range(count)]
            time.sleep(runtime_params.get("plan_seconds", 0.0))
            yield job(records, number=number)

    def should_apply_transformation(
        self, transformation: Any, runtime_params: TracesParams, records: Records
    ) -> bool:
        return transformation.name != "e2e_traces_declined"

    def define_transformations(
        self, records: Records, runtime_params: TracesParams
    ) -> Transformations:
        return [check, declined, batch]

    def define_destination(self, records: Records, runtime_params: TracesParams) -> Destinations:
        if runtime_params.get("number") == runtime_params.get("wide_job"):
            return router
        if runtime_params.get("number") == runtime_params.get("lost_job"):
            raise ValueError("no destination for this job")
        if runtime_params.get("number") == runtime_params.get("sick_job"):
            return each_record(api_destination(url="http://localhost:9/nobody"))
        gaps = f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}"
        main = each_record(api_destination(url=f"{gaps}/main", retry_config=QUICK))
        down = each_record(
            api_destination(url=f"{gaps}/down", params={"status": "503"}, retry_config=QUICK)
        )
        if runtime_params.get("number") != runtime_params.get("slow_job"):
            return fan_out(main, down, optional=[down])
        kafka = kafka_destination(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "reflofy-e2e-kafka:29092"),
            topic="e2e-traces",
        )
        child = pipeline_destination("e2e_start_child")
        return fan_out(main, down, kafka, child, optional=[down])
