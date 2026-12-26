"""Distributed E2E pipeline for ``test_step_timeout.py``: ``timeout=`` of a transformation.

dist_step_timeout  jobs of four records; ``mode`` picks a batch step past its ``timeout``, or a
                   per-record one whose first record of each job blocks the worker's event loop.
"""

import asyncio
import time
from typing import Any, Iterator

from typing_extensions import Annotated, Literal, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Record,
    Records,
    RuntimeParams,
    api_destination,
    job,
    transformation,
)

SINK = "http://e2e-sink:8080"


class DistStepTimeoutParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    mode: Required[Literal["blocks", "batch_late"]]
    jobs: Annotated[NotRequired[int], Param("Jobs, four records each", default=3)]


@transformation("dist_blocking_step", per_record=True, timeout=0.6, on_error="skip")
async def dist_blocking_step(record: Record, runtime_params: DistStepTimeoutParams) -> Record:
    await asyncio.sleep(0.05)  # every record has started when the first one blocks
    if record["id"] % 4 == 1:
        time.sleep(1.2)  # the mistake under test: it holds the event loop
    else:
        await asyncio.sleep(0.1)
    return record


@transformation("dist_late_batch", timeout=0.3)
async def dist_late_batch(records: Records, runtime_params: DistStepTimeoutParams) -> Records:
    await asyncio.sleep(600)
    return records


class DistStepTimeout(AbstractPipeline[DistStepTimeoutParams]):
    name = "dist_step_timeout"
    description = "Distributed E2E: a batch step past its timeout, and a step that blocks"

    def define_jobs(self, params: DistStepTimeoutParams) -> Iterator[Any]:
        for first in range(1, params.get("jobs", 3) * 4 + 1, 4):
            yield job([{"id": i} for i in range(first, first + 4)])

    def define_transformations(self, records: Records, runtime_params: DistStepTimeoutParams):
        late = runtime_params["mode"] == "batch_late"
        return [dist_late_batch if late else dist_blocking_step]

    def define_destination(self, records: Records, runtime_params: DistStepTimeoutParams):
        return api_destination(
            url=f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}",
            body={"records": records},
        )
