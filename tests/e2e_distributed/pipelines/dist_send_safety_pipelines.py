"""Pipelines for sends that go wrong on a worker (``test_send_safety.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it. The test tells the sink how to answer (``Rules`` of
``sink/server.py``).

    dist_safety_api         ``jobs`` jobs of ``size`` records, ids counted across jobs, each
                            sent as ``PUT /record/<run>/<id>``; 3 attempts, 0.5 s between
                            them at least; a request may take five times ``timeout``.
                            ``spoil`` makes the last record of every job unsendable:
                            ``not_json`` (a ``set`` in it), ``dots`` (its id is ``..``).
                            ``host_field``: the URL's host is filled from each record
    dist_safety_kafka       four records to a ``kafka_destination`` with
                            ``max_request_size=4096``; the third is 20 kB; a None key

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import os
from typing import Any

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    api_destination,
    job,
    kafka_destination,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RETRY = RetryConfig(max_attempts=3, min_wait_seconds=0.5, max_wait_seconds=2)


class DistSafetyParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    jobs: Annotated[NotRequired[int], Param("Jobs to plan", default=1)]
    size: Annotated[NotRequired[int], Param("Records per job", default=5)]
    timeout: Annotated[NotRequired[float], Param("The destination's timeout", default=30.0)]
    host_field: Annotated[NotRequired[bool], Param("The host as a placeholder", default=False)]
    spoil: Annotated[NotRequired[str], Param("How the last record is spoilt", default="")]


@transformation("dist_safety_spoil_last")
def dist_safety_spoil_last(records: Records, runtime_params: DistSafetyParams) -> Records:
    bad = {"not_json": {"tags": {"a set"}}, "dots": {"id": ".."}}.get(
        runtime_params.get("spoil", "")
    )
    return records if bad is None else [*records[:-1], {**records[-1], **bad}]


class DistSafetyApi(AbstractPipeline[DistSafetyParams]):
    name = "dist_safety_api"

    def define_jobs(self, runtime_params: DistSafetyParams) -> Any:
        size = runtime_params.get("size", 5)
        host = httpx.URL(runtime_params.get("sink_url", SINK)).host
        for n in range(runtime_params.get("jobs", 1)):
            yield job([{"id": i, "host": host} for i in range(n * size, (n + 1) * size)])

    def define_transformations(
        self, records: Records, runtime_params: DistSafetyParams
    ) -> Transformations:
        return [dist_safety_spoil_last]

    def define_destination(
        self, records: Records, runtime_params: DistSafetyParams
    ) -> BaseDestination:
        sink = runtime_params.get("sink_url", SINK)
        if runtime_params.get("host_field"):
            sink = sink.replace(httpx.URL(sink).host, "{host}")
        return each_record(
            api_destination(
                url=f"{sink}/record/{runtime_params['run']}/{{id}}",
                method="PUT",
                timeout=runtime_params.get("timeout", 30.0),
                retry_config=RETRY,
            )
        )


class DistSafetyKafka(AbstractPipeline[DistSafetyParams]):
    name = "dist_safety_kafka"

    def define_jobs(self, runtime_params: DistSafetyParams) -> Any:
        yield job(
            [{"id": i, "customer": None, "pad": "x" * (20_000 if i == 2 else 1)} for i in range(4)]
        )

    def define_transformations(
        self, records: Records, runtime_params: DistSafetyParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: DistSafetyParams
    ) -> BaseDestination:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic="dist-send-safety",
            key="{customer}",
            retry_config=RETRY,
            max_request_size=4096,
        )
