"""One job whose code leaves the worker's normal paths, beside one that is well.

``scenario`` picks what the first job's step does; the second job must run all the same.
"""

import asyncio
import sys
from typing import Any, Iterator

from typing_extensions import Annotated, Literal, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    console_destination,
    job,
    transformation,
)
from reflowfy.destinations.base import BaseDestination


class NeverStuckParams(RuntimeParams, total=False):
    scenario: Annotated[
        NotRequired[Literal["stop_iteration", "exit", "cancel", "nul"]],
        Param("What the first job's step does", default="stop_iteration"),
    ]


@transformation("e2e_ns_sync")
def misbehave(records: Records, runtime_params: NeverStuckParams, *, how: str) -> Records:
    if how == "stop_iteration":
        return [next(r for r in records if r["id"] == "missing")]
    if how == "exit":
        sys.exit("bad config")
    raise ValueError("bad byte \x00 in the value")


@transformation("e2e_ns_async")
async def cancel_itself(records: Records, runtime_params: NeverStuckParams) -> Records:
    lookup = asyncio.ensure_future(asyncio.sleep(5))
    lookup.cancel()
    await lookup
    return records


class E2ENeverStuckPipeline(AbstractPipeline[NeverStuckParams]):
    name = "e2e_never_stuck"
    enable_duplicate_records = True

    def define_jobs(self, runtime_params: NeverStuckParams) -> Iterator[Any]:
        for i in (1, 2):
            yield job([{"id": i}])

    def define_transformations(
        self, records: Records, runtime_params: NeverStuckParams
    ) -> Transformations:
        if not records or records[0].get("id") != 1:
            return []
        how = runtime_params.get("scenario", "stop_iteration")
        return [cancel_itself] if how == "cancel" else [misbehave(how=how)]

    def define_destination(
        self, records: Records, runtime_params: NeverStuckParams
    ) -> BaseDestination:
        return console_destination()
