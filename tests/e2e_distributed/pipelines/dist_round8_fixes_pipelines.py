"""Pipelines for the round-8 fixes over Kafka and real workers (``test_round8_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r8_kafka_down   one job of two records to a ``kafka_destination`` whose bootstrap
                         server is port 1 of the sink's host (a refused connection); its
                         health probe is off (a subclass answering True), so the worker's
                         send starts the producer. ``job_retry`` retries once after 1 s
    dist_r8_push_child   a PushPipeline declaring ``run``, ``sink_url`` and ``region``: each
                         pushed record is ``PUT /record/<run>.<region>/<id>`` (the sink
                         keeps ids, not bodies, so the channel says which region it got)
    dist_r8_child        an ordinary pipeline with the same params; one record ``{"id": 1}``
                         to ``<run>.<region>``
    dist_r8_start        one job of two records; by ``scenario`` it starts the push child:
                         ``ok`` (declared params), ``typo`` (``regoin``), ``negative_rate``
                         (``rate_limit=-1``) from a transformation, ``destination_typo``
                         (``pipeline_destination`` with ``regoin``); ``hook_typo`` runs
                         ``dist_r8_child`` with ``regoin`` from ``on_execution_complete``.
                         The parent's own records go to ``<run>.parent``
    dist_r8_api_timeout  a per-record ``api_destination(timeout="bad")`` (``scenario="ok"``:
                         5 s)
    dist_r8_backlog      ``total`` jobs of one record, no rate limit (the whole backlog is in
                         Kafka at once), each sleeping ``slow_s``, ``PUT /record/<run>/<id>``

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import time
from typing import Any, Dict, List, cast

import httpx
from typing_extensions import Annotated, NotRequired, Required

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
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
KAFKA_DOWN_TOPIC = "dist-r8-kafka-down"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)
NO_RETRY = RetryConfig(max_attempts=1)
PUSH_CHILD = "dist_r8_push_child"


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _per_record(params: Any, run: str) -> Any:
    """One ``PUT /record/<run>/<id>`` per record, the record as the body."""
    return each_record(
        api_destination(
            url=f"{_sink(params)}/record/{run}/{{id}}",
            method="PUT",
            retry_config=QUICK_RETRY,
        )
    )


class DistR8Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# A broker down at producer start is a DestinationError: job_retry retries it
# --------------------------------------------------------------------------------


class DistR8UnprobedKafka(KafkaDestination):
    """A ``kafka_destination`` whose health probe always passes, so the send starts the
    producer (a destination that skips its probe, or a broker that went down after it)."""

    async def health_check(self) -> bool:
        return True


class DistR8KafkaDown(AbstractPipeline[DistR8Params]):
    name = "dist_r8_kafka_down"
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=1, multiplier=1)

    def define_jobs(self, runtime_params: DistR8Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR8Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR8Params) -> Any:
        host = httpx.URL(_sink(runtime_params)).host
        return DistR8UnprobedKafka(
            bootstrap_servers=f"{host}:1", topic=KAFKA_DOWN_TOPIC, retry_config=QUICK_RETRY
        )


# --------------------------------------------------------------------------------
# start_pipeline / pipeline_destination / run_pipeline refuse undeclared params
# --------------------------------------------------------------------------------


class DistR8ChildParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    region: Annotated[NotRequired[str], Param("Region stamped on the records", default="eu")]


def _child_channel(params: DistR8ChildParams) -> str:
    """``<run>.<region>``: the sink keeps ids, not bodies, so the channel shows the region."""
    return f"{params['run']}.{params.get('region', 'eu')}"


class DistR8PushChild(PushPipeline[DistR8ChildParams]):
    name = PUSH_CHILD
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: DistR8ChildParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR8ChildParams) -> Any:
        return _per_record(runtime_params, _child_channel(runtime_params))


class DistR8Child(AbstractPipeline[DistR8ChildParams]):
    name = "dist_r8_child"

    def define_jobs(self, runtime_params: DistR8ChildParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR8ChildParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR8ChildParams) -> Any:
        return _per_record(runtime_params, _child_channel(runtime_params))


@transformation("dist_r8_start_step")
def dist_r8_start_step(records: List[Dict[str, Any]], runtime_params: DistR8Params) -> List[Any]:
    child = {"run": runtime_params["run"], "sink_url": _sink(runtime_params)}
    scenario = runtime_params.get("scenario", "ok")
    pushed = [{"id": r["id"]} for r in records]
    if scenario == "ok":
        start_pipeline(PUSH_CHILD, records=pushed, params={**child, "region": "us"})
    elif scenario == "typo":
        start_pipeline(PUSH_CHILD, records=pushed, params={**child, "regoin": "us"})
    elif scenario == "negative_rate":
        start_pipeline(PUSH_CHILD, records=pushed, params=child, rate_limit=-1)
    return records


class DistR8Start(AbstractPipeline[DistR8Params]):
    name = "dist_r8_start"

    def define_jobs(self, runtime_params: DistR8Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR8Params) -> Any:
        return [dist_r8_start_step]

    def define_destination(self, records: List[Any], runtime_params: DistR8Params) -> Any:
        run = runtime_params["run"]
        if runtime_params.get("scenario") == "destination_typo":
            params = {"run": run, "sink_url": _sink(runtime_params), "regoin": "us"}
            return pipeline_destination(PUSH_CHILD, params=params)
        return _per_record(runtime_params, f"{run}.parent")

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: DistR8Params
    ) -> None:
        if runtime_params.get("scenario") == "hook_typo":
            params = {"run": runtime_params["run"], "sink_url": _sink(runtime_params)}
            run_pipeline("dist_r8_child", {**params, "regoin": "us"})


# --------------------------------------------------------------------------------
# api_destination(timeout="bad") is refused when built
# --------------------------------------------------------------------------------


class DistR8ApiTimeout(AbstractPipeline[DistR8Params]):
    name = "dist_r8_api_timeout"

    def define_jobs(self, runtime_params: DistR8Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR8Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR8Params) -> Any:
        timeout = cast(float, "bad") if runtime_params.get("scenario") != "ok" else 5.0
        return each_record(
            api_destination(
                url=f"{_sink(runtime_params)}/record/{runtime_params['run']}/{{id}}",
                method="PUT",
                timeout=timeout,
                retry_config=NO_RETRY,
            )
        )


# --------------------------------------------------------------------------------
# A backlog in Kafka: pause stops it on the workers; Kafka down at a run's start
# --------------------------------------------------------------------------------


class DistR8BacklogParams(DistR8Params, total=False):
    total: Annotated[NotRequired[int], Param("Jobs, one record each", default=60)]
    slow_s: Annotated[NotRequired[float], Param("Sleep per job", default=0.0)]


@transformation("dist_r8_backlog_sleep")
def dist_r8_backlog_sleep(
    records: List[Dict[str, Any]], runtime_params: DistR8BacklogParams
) -> List[Any]:
    time.sleep(float(runtime_params.get("slow_s", 0.0)))
    return records


class DistR8Backlog(AbstractPipeline[DistR8BacklogParams]):
    """``total`` jobs of one record ``{"id": n}`` each, no rate limit: the manager sends
    them all to Kafka at once; each job sleeps ``slow_s`` before its ``PUT
    /record/<run>/<id>``."""

    name = "dist_r8_backlog"

    def define_jobs(self, runtime_params: DistR8BacklogParams) -> Any:
        for i in range(1, runtime_params.get("total", 60) + 1):
            yield job([{"id": i}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR8BacklogParams
    ) -> Any:
        return [dist_r8_backlog_sleep]

    def define_destination(self, records: List[Any], runtime_params: DistR8BacklogParams) -> Any:
        return _per_record(runtime_params, runtime_params["run"])
