"""``timeout=`` of a transformation: a batch step that waits too long, a step that blocks."""

import asyncio
import time
from typing import Any, List, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Param,
    Record,
    Records,
    RuntimeParams,
    SkipJob,
    Transformations,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_http
from tests.e2e.test_pipelines.sources import e2e_mock


class StepTimeoutParams(RuntimeParams, total=False):
    marker: Required[str]
    mode: Annotated[
        NotRequired[Literal["blocks", "batch_late", "drops", "falls_back"]], Param(default="blocks")
    ]


@transformation("e2e_blocking_step", per_record=True, timeout=0.6, on_error="skip")
async def e2e_blocking_step(record: Record, runtime_params: StepTimeoutParams) -> Record:
    await asyncio.sleep(0.05)  # every record has started when the first one blocks
    if record["data"]["id"] == 1:
        time.sleep(1.2)  # the mistake under test: it holds the event loop
    else:
        await asyncio.sleep(0.1)
    return record


@transformation("e2e_late_batch", timeout=0.3)
async def e2e_late_batch(records: Records, runtime_params: StepTimeoutParams) -> Records:
    await asyncio.sleep(60)
    return records


@transformation("e2e_falls_back", per_record=True, timeout=0.3)
async def e2e_falls_back(record: Record, runtime_params: StepTimeoutParams) -> Record:
    try:
        await asyncio.sleep(60)
    except asyncio.CancelledError:  # its own timeout: it answers with what it has
        return {**record, "fallback": True}
    return record


@transformation("e2e_blocking_drop")
async def e2e_blocking_drop(records: Records, runtime_params: StepTimeoutParams) -> Records:
    time.sleep(1.2)
    raise SkipJob("nothing to send")


class E2EStepTimeoutPipeline(AbstractPipeline[StepTimeoutParams]):
    name = "e2e_step_timeout"
    description = "E2E: a batch step past its timeout, and a step that blocks the event loop"

    def define_source(self, runtime_params: StepTimeoutParams) -> BaseSource:
        data: List[Any] = [{"id": i, "marker": runtime_params["marker"]} for i in range(1, 5)]
        return e2e_mock(data=data, batch_size=4)

    def define_transformations(
        self, records: Records, runtime_params: StepTimeoutParams
    ) -> Transformations:
        return {
            "blocks": [e2e_blocking_step],
            "batch_late": [e2e_late_batch],
            "drops": [e2e_blocking_drop],
            "falls_back": [e2e_falls_back],
        }[runtime_params.get("mode", "blocks")]

    def define_destination(
        self, records: Records, runtime_params: StepTimeoutParams
    ) -> BaseDestination:
        return e2e_http(body={"records": records})
