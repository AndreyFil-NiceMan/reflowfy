"""E2E pipelines for the round-8 fixes (``tests/e2e/test_round8_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r8_kafka_down``: one job to a ``kafka_destination`` whose bootstrap server is a
  port nothing listens on (the mock HTTP server's host, port 1). Its ``health_check`` is
  turned off (a subclass answering True), so the send itself starts the producer — the
  code the fix changed; with the probe on, the failed probe was already a
  ``DestinationError``. ``job_retry`` retries once after a second.
- ``e2e_r8_push_child``: a PushPipeline declaring ``run`` and ``region``; it stamps
  ``region`` on each pushed record and sends them to ``/gaps/{run}/child``.
- ``e2e_r8_child``: an ordinary pipeline declaring ``run`` and ``region``; one record to
  ``/gaps/{run}/plain_child``.
- ``e2e_r8_start``: one job of two records; by ``scenario`` it starts the push child:
  ``ok`` (declared params), ``typo`` (``regoin``), ``negative_rate`` (``rate_limit=-1``)
  from a transformation, or ``destination_typo`` (``pipeline_destination`` with
  ``regoin``); ``hook_typo`` / ``hook_negative_rate`` run ``e2e_r8_child`` from
  ``on_execution_complete`` with ``run_pipeline`` the same wrong ways.
- ``e2e_r8_api_timeout``: a per-record ``api_destination(timeout="bad")``.
"""

from typing import Any, Dict, List, cast

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    ExecutionSummary,
    JobRetryConfig,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    job,
    pipeline_destination,
    run_pipeline,
    start_pipeline,
    transformation,
)
from reflowfy.destinations.kafka import KafkaDestination
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    MOCK_BASE,
    NO_RETRY,
    gap_destination,
    gap_url,
)
from tests.e2e.test_pipelines.each_record import each_record

#: A broker address nothing answers on: the mock HTTP server's host, port 1.
UNREACHABLE_BROKER = f"{httpx.URL(MOCK_BASE).host}:1"
KAFKA_DOWN_TOPIC = "e2e-r8-kafka-down"
#: Two attempts per send, close together: the destination's own retry is visible too.
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)


class R8Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# A broker down at producer start is a DestinationError: job_retry retries it
# ---------------------------------------------------------------------------


class E2ER8UnprobedKafka(KafkaDestination):
    """A ``kafka_destination`` whose health probe always passes, so the send starts the
    producer (a destination that skips its probe, or a broker that went down after it)."""

    async def health_check(self) -> bool:
        return True


class R8KafkaDown(AbstractPipeline[R8Params]):
    name = "e2e_r8_kafka_down"
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=1, multiplier=1)

    def define_jobs(self, runtime_params: R8Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R8Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R8Params) -> Any:
        return E2ER8UnprobedKafka(
            bootstrap_servers=UNREACHABLE_BROKER,
            topic=KAFKA_DOWN_TOPIC,
            retry_config=QUICK_RETRY,
        )


# ---------------------------------------------------------------------------
# start_pipeline / pipeline_destination / run_pipeline refuse undeclared params
# ---------------------------------------------------------------------------


class R8ChildParams(RuntimeParams, total=False):
    run: str
    region: Annotated[NotRequired[str], Param("Region stamped on the records", default="eu")]


@transformation("e2e_r8_stamp_region", per_record=True)
def e2e_r8_stamp_region(record: Dict[str, Any], runtime_params: R8ChildParams) -> Dict[str, Any]:
    return {**record, "region": runtime_params.get("region", "eu")}


class R8PushChild(PushPipeline[R8ChildParams]):
    name = "e2e_r8_push_child"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: R8ChildParams) -> Any:
        return [e2e_r8_stamp_region]

    def define_destination(self, records: List[Any], runtime_params: R8ChildParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "child")


class R8Child(AbstractPipeline[R8ChildParams]):
    name = "e2e_r8_child"

    def define_jobs(self, runtime_params: R8ChildParams) -> Any:
        yield job([{"id": 1, "region": runtime_params.get("region", "eu")}])

    def define_transformations(self, records: List[Any], runtime_params: R8ChildParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R8ChildParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "plain_child")


@transformation("e2e_r8_start_step")
def e2e_r8_start_step(records: List[Dict[str, Any]], runtime_params: R8Params) -> List[Any]:
    run = runtime_params.get("run", "x")
    scenario = runtime_params.get("scenario", "ok")
    pushed = [{"id": r["id"]} for r in records]
    if scenario == "ok":
        start_pipeline("e2e_r8_push_child", records=pushed, params={"run": run, "region": "us"})
    elif scenario == "typo":
        start_pipeline("e2e_r8_push_child", records=pushed, params={"run": run, "regoin": "us"})
    elif scenario == "negative_rate":
        start_pipeline("e2e_r8_push_child", records=pushed, params={"run": run}, rate_limit=-1)
    return records


class R8Start(AbstractPipeline[R8Params]):
    name = "e2e_r8_start"

    def define_jobs(self, runtime_params: R8Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R8Params) -> Any:
        return [e2e_r8_start_step]

    def define_destination(self, records: List[Any], runtime_params: R8Params) -> Any:
        run = runtime_params.get("run", "x")
        if runtime_params.get("scenario") == "destination_typo":
            return pipeline_destination("e2e_r8_push_child", params={"run": run, "regoin": "us"})
        return gap_destination(run, "parent")

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: R8Params) -> None:
        run = runtime_params.get("run", "x")
        scenario = runtime_params.get("scenario")
        if scenario == "hook_typo":
            run_pipeline("e2e_r8_child", {"run": run, "regoin": "us"})
        elif scenario == "hook_negative_rate":
            run_pipeline("e2e_r8_child", {"run": run}, rate_limit=-1)


# ---------------------------------------------------------------------------
# api_destination(timeout="bad") is refused when built
# ---------------------------------------------------------------------------


class R8ApiTimeout(AbstractPipeline[R8Params]):
    name = "e2e_r8_api_timeout"

    def define_jobs(self, runtime_params: R8Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R8Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R8Params) -> Any:
        run = runtime_params.get("run", "x")
        timeout = cast(float, "bad") if runtime_params.get("scenario") != "ok" else 5.0
        return each_record(
            api_destination(url=gap_url(run, "timeout"), timeout=timeout, retry_config=NO_RETRY)
        )
