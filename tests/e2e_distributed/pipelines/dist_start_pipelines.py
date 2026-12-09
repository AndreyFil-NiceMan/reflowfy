"""Pipelines for the start_pipeline / pipeline_destination tests (``test_start_pipelines.py``).

dist_start_parent   ``total`` generated records in jobs of ``per_job``; every job hands its
                    records to a run of ``dist_start_child``, by ``via``:
                      ``call``         start_pipeline(...) in a transformation, and the parent
                                       delivers its own records to ``<run>.parent``
                      ``split_call``   as ``call``, but one start_pipeline per record: the
                                       worker merges them into one run per job
                      ``destination``  define_destination returns pipeline_destination(...)
                                       (nothing else: the send is the request)
                      ``fan_out``      a list: the parent's own delivery + pipeline_destination
                      ``router_fan_out`` a list: a ``@destination(per_record=True)`` (bare)
                                       that sends each record to ``<run>.parent`` by
                                       ``PUT /record``, odd and even ids as two destinations,
                                       + pipeline_destination
                    (The bare-class shorthand needs a child without required params; it is
                    covered by tests/e2e and the unit tests.)
                    ``child_channels`` gives each job's child its own sink channel
                    ``<run>.<job_index>`` (the manager-restart test checks each child alone).
dist_start_child    a PushPipeline: its pushed records, ``records_per_job`` 10, delivered to
                    the sink channel ``run`` it was given; ``slow_s`` per job.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import time
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Destinations,
    Param,
    PushPipeline,
    Records,
    RuntimeParams,
    Transformations,
    chunk,
    destination,
    job,
    pipeline_destination,
    start_pipeline,
    transformation,
)
from reflowfy.destinations.api import api_destination

SINK = "http://e2e-sink:8080"
CHILD = "dist_start_child"


class DistStartParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    total: Annotated[NotRequired[int], Param("Records to generate", default=200)]
    per_job: Annotated[NotRequired[int], Param("Records per parent job", default=20)]
    via: Annotated[
        NotRequired[str],
        Param("call | split_call | destination | fan_out | router_fan_out", default="destination"),
    ]
    slow_s: Annotated[NotRequired[float], Param("Sleep per parent job", default=0.0)]
    child_slow_s: Annotated[NotRequired[float], Param("Sleep per child job", default=0.0)]
    child_channels: Annotated[
        NotRequired[bool], Param("Each job's child delivers to <run>.<job_index>", default=False)
    ]
    job_index: Annotated[int, Param(internal=True)]


class DistStartChildParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    slow_s: Annotated[NotRequired[float], Param("Sleep per job", default=0.0)]


def _child_params(params: DistStartParams) -> Dict[str, Any]:
    run = params["run"]
    if params.get("child_channels"):
        run = f"{run}.{params.get('job_index')}"
    return {
        "run": run,
        "sink_url": params.get("sink_url", SINK),
        "slow_s": params.get("child_slow_s", 0.0),
    }


def _deliver(sink: str, channel: str, records: Records) -> BaseDestination:
    body = {"records": [{"id": r["id"]} for r in records]}
    return api_destination(url=f"{sink}/ingest/{channel}", body=body)


@destination("dist_start_by_parity", per_record=True)
def dist_start_by_parity(record: Any, runtime_params: DistStartParams) -> BaseDestination:
    """The parent's own delivery, chosen per record: two destinations (odd, even)."""
    return api_destination(
        url=f"{runtime_params.get('sink_url', SINK)}/record/{runtime_params['run']}.parent/{{id}}",
        method="PUT",
        per_record=True,
        params={"job": "even" if record["id"] % 2 == 0 else "odd"},
    )


@transformation("dist_start_parent_step")
def dist_start_parent_step(records: Records, runtime_params: DistStartParams) -> Records:
    if runtime_params.get("slow_s"):
        time.sleep(float(runtime_params.get("slow_s", 0.0)))
    if runtime_params.get("via") == "call":
        start_pipeline(
            CHILD,
            records=[{"id": r["id"]} for r in records],
            params=_child_params(runtime_params),
        )
    if runtime_params.get("via") == "split_call":
        for record in records:
            start_pipeline(
                CHILD, records=[{"id": record["id"]}], params=_child_params(runtime_params)
            )
    return records


class DistStartParent(AbstractPipeline[DistStartParams]):
    name = "dist_start_parent"
    description = "Distributed E2E: every job starts a run of dist_start_child with its records"
    rate_limit = 6000

    def define_jobs(self, runtime_params: DistStartParams):
        records = [{"id": i} for i in range(1, runtime_params.get("total", 200) + 1)]
        for index, part in enumerate(chunk(records, runtime_params.get("per_job", 20))):
            yield job(part, job_index=index)

    def define_transformations(
        self, records: Records, runtime_params: DistStartParams
    ) -> Transformations:
        return [dist_start_parent_step()]

    def define_destination(self, records: Records, runtime_params: DistStartParams) -> Destinations:
        via = runtime_params.get("via", "destination")
        sink = runtime_params.get("sink_url", SINK)
        own = f"{runtime_params['run']}.parent"
        if via in ("call", "split_call"):
            return _deliver(sink, own, records)
        to_child = pipeline_destination(CHILD, params=_child_params(runtime_params))
        if via == "fan_out":
            return [_deliver(sink, own, records), to_child]
        if via == "router_fan_out":
            return [dist_start_by_parity, to_child]
        return to_child


@transformation("dist_start_child_step")
def dist_start_child_step(records: Records, runtime_params: DistStartChildParams) -> Records:
    if runtime_params.get("slow_s"):
        time.sleep(float(runtime_params.get("slow_s", 0.0)))
    return records


class DistStartChild(PushPipeline[DistStartChildParams]):
    name = CHILD
    description = "Distributed E2E: pushed records -> sink"
    rate_limit = 6000
    records_per_job = 10

    def define_transformations(
        self, records: Records, runtime_params: DistStartChildParams
    ) -> Transformations:
        return [dist_start_child_step()]

    def define_destination(
        self, records: Records, runtime_params: DistStartChildParams
    ) -> BaseDestination:
        sent: List[Any] = list(records)
        return _deliver(runtime_params.get("sink_url", SINK), runtime_params["run"], sent)
