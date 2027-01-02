"""Distributed E2E pipelines for ``test_worker_never_stuck.py``.

Same conventions as ``dist_pipelines.py``: every record a job sends is recorded by the sink.

dist_never_stuck        ``total`` jobs of one record; the step of the first ``bad`` of them
                        leaves the worker's normal paths (``scenario``).
dist_never_stuck_large  one deduplicated job whose batch step adds ``grow`` characters to each
                        of its ``total`` records, one request per record.
"""

import asyncio
import sys
import threading
from typing import Any, Iterator, List

from typing_extensions import Annotated, Literal, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RuntimeParams,
    api_destination,
    job,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"


class DistNeverStuckParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[
        Required[Literal["stop_iteration", "exit", "cancel", "nul", "hang"]],
        Param("What the step of the first ``bad`` jobs does"),
    ]
    bad: Annotated[NotRequired[int], Param("Jobs that misbehave", default=1)]
    total: Annotated[NotRequired[int], Param("Jobs, one record each", default=12)]


@transformation("dist_ns_sync")
def dist_ns_sync(records: Records, runtime_params: DistNeverStuckParams) -> Records:
    how = runtime_params["scenario"]
    if how == "stop_iteration":
        return [next(r for r in records if r["id"] == "missing")]
    if how == "exit":
        sys.exit("bad config")
    if how == "hang":
        threading.Event().wait()  # a read from a dead host, without a timeout
    raise ValueError("bad byte \x00 in the value")


@transformation("dist_ns_async")
async def dist_ns_async(records: Records, runtime_params: DistNeverStuckParams) -> Records:
    lookup = asyncio.ensure_future(asyncio.sleep(5))
    lookup.cancel()
    await lookup
    return records


class DistNeverStuck(AbstractPipeline[DistNeverStuckParams]):
    name = "dist_never_stuck"

    def define_jobs(self, runtime_params: DistNeverStuckParams) -> Iterator[Any]:
        for i in range(1, runtime_params.get("total", 12) + 1):
            yield job([{"id": i}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistNeverStuckParams
    ) -> Any:
        if records[0]["id"] > runtime_params.get("bad", 1):
            return []
        return [dist_ns_async if runtime_params["scenario"] == "cancel" else dist_ns_sync]

    def define_destination(self, records: List[Any], runtime_params: DistNeverStuckParams) -> Any:
        return api_destination(
            url=f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}",
            body={"records": records},
        )


class DistNeverStuckLargeParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    total: Annotated[NotRequired[int], Param("Records of the job", default=25)]
    grow: Annotated[NotRequired[int], Param("Characters added to each", default=300_000)]


@transformation("dist_ns_grow")
def dist_ns_grow(records: Records, runtime_params: DistNeverStuckLargeParams) -> Records:
    return [{**r, "body": "x" * runtime_params.get("grow", 300_000)} for r in records]


class DistNeverStuckLarge(AbstractPipeline[DistNeverStuckLargeParams]):
    name = "dist_never_stuck_large"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: DistNeverStuckLargeParams) -> Iterator[Any]:
        yield job([{"id": i} for i in range(1, runtime_params.get("total", 25) + 1)])

    def define_transformations(
        self, records: List[Any], runtime_params: DistNeverStuckLargeParams
    ) -> Any:
        return [dist_ns_grow]

    def define_destination(
        self, records: List[Any], runtime_params: DistNeverStuckLargeParams
    ) -> Any:
        return each_record(
            api_destination(
                url=f"{runtime_params.get('sink_url', SINK)}/record/{runtime_params['run']}/{{id}}",
                method="PUT",
            )
        )
