"""Distributed E2E pipeline for ``test_failed_records.py``: ``on_error="keep"``.

dist_failed_records  ``total`` records in jobs of ``per_job``; the lookup of each id in ``bad``
                     times out until the run's sink flag is ``fixed``. ``batch``: a whole-batch
                     step follows it, so a job sent in parts is transformed whole.
"""

import asyncio
from typing import Any, Iterator, List

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    api_destination,
    chunk,
    job,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"


class DistFailedRecordsParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    bad: Annotated[NotRequired[List[int]], Param("Ids the lookup never answers", default=[])]
    total: Annotated[NotRequired[int], Param(default=60)]
    per_job: Annotated[NotRequired[int], Param(default=10)]
    batch: Annotated[NotRequired[bool], Param(default=False)]


@transformation("dist_fr_lookup", per_record=True, timeout=1, on_error="keep")
async def dist_fr_lookup(record: Record, runtime_params: DistFailedRecordsParams) -> Record:
    if record["id"] in runtime_params.get("bad", []):
        sink = runtime_params.get("sink_url", SINK)
        async with httpx.AsyncClient(timeout=5) as client:
            answer = await client.get(f"{sink}/flag/{runtime_params['run']}")
        if answer.json()["value"] != "fixed":
            await asyncio.sleep(600)
    return record


@transformation("dist_fr_same")
def dist_fr_same(records: Records, runtime_params: DistFailedRecordsParams) -> Records:
    return records


class DistFailedRecords(AbstractPipeline[DistFailedRecordsParams]):
    name = "dist_failed_records"
    description = "Distributed E2E: records whose lookup times out are set aside"
    record_key = "id"

    def define_jobs(self, params: DistFailedRecordsParams) -> Iterator[Any]:
        records = [{"id": i} for i in range(1, params.get("total", 60) + 1)]
        for part in chunk(records, params.get("per_job", 10)):
            yield job(part)

    def define_transformations(
        self, records: Records, runtime_params: DistFailedRecordsParams
    ) -> Transformations:
        return [dist_fr_lookup, dist_fr_same] if runtime_params.get("batch") else [dist_fr_lookup]

    def define_destination(self, records: Records, runtime_params: DistFailedRecordsParams):
        sink = runtime_params.get("sink_url", SINK)
        return each_record(
            api_destination(url=f"{sink}/record/{runtime_params['run']}/{{id}}", method="PUT")
        )
