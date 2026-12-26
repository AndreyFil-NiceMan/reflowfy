"""``on_error="keep"``: a lookup times out for some records until the test says it is fixed.

``mode``: ``keep`` (one per-record step), ``batch`` (a whole-batch step after it, so a parked
job is transformed whole), ``rebuilt`` (a batch step that makes new records: nothing can be set
aside after it), ``drop`` (a step after it drops the job), ``starts`` (as ``batch``, and every
record asks for a run of ``e2e_start_child``).

``e2e_failed_records_push``: a PushPipeline that fetches what the pushed IDs name, and whose batch
step refuses to go on when one of them was not found.
"""

import asyncio
import os
from typing import Any, List, Literal

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    ExecutionSummary,
    Param,
    PushPipeline,
    Record,
    Records,
    RuntimeParams,
    SkipJob,
    Transformations,
    api_destination,
    start_pipeline,
    transformation,
)
from tests.e2e.test_pipelines.sources import e2e_mock

MOCK = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook").rsplit("/", 1)[0]


class FailedRecordsParams(RuntimeParams, total=False):
    marker: Required[str]
    mode: Annotated[
        NotRequired[Literal["keep", "batch", "rebuilt", "drop", "starts"]], Param(default="keep")
    ]
    bad: Annotated[NotRequired[List[int]], Param("Ids the lookup never answers", default=[])]
    total: Annotated[NotRequired[int], Param(default=6)]
    per_job: Annotated[NotRequired[int], Param(default=3)]
    pad: Annotated[NotRequired[int], Param("Extra characters in every record", default=0)]


@transformation("e2e_fr_lookup", per_record=True, timeout=0.5, on_error="keep")
async def e2e_fr_lookup(record: Record, runtime_params: FailedRecordsParams) -> Record:
    if record["data"]["order_id"] in runtime_params.get("bad", []):
        async with httpx.AsyncClient(timeout=5) as client:
            answer = await client.get(f"{MOCK}/gaps/{runtime_params['marker']}/fixed")
        if not answer.json()["requests"]:
            await asyncio.sleep(60)  # the service that never answers
    record["looked_up"] = True
    return record


@transformation("e2e_fr_same")
def e2e_fr_same(records: Records, runtime_params: FailedRecordsParams) -> Records:
    return records


@transformation("e2e_fr_drop")
def e2e_fr_drop(records: Records, runtime_params: FailedRecordsParams) -> Records:
    raise SkipJob("nothing to do today")


@transformation("e2e_fr_start", per_record=True)
def e2e_fr_start(record: Record, runtime_params: FailedRecordsParams) -> Record:
    start_pipeline("e2e_start_child", records=[{"order_id": record["data"]["order_id"]}])
    return record


@transformation("e2e_fr_all_found")
def e2e_fr_all_found(records: Records, runtime_params: FailedRecordsParams) -> Records:
    found = {record["data"]["order_id"] for record in records}
    missing = [i for i in runtime_params.get("pushed_records", []) if i not in found]
    if missing:
        raise RuntimeError(f"not found: {missing}")
    return records


@transformation("e2e_fr_rebuild")
def e2e_fr_rebuild(records: Records, runtime_params: FailedRecordsParams) -> Records:
    return [dict(record) for record in records]


class E2EFailedRecordsPipeline(AbstractPipeline[FailedRecordsParams]):
    name = "e2e_failed_records"
    description = "E2E: the records a job could not look up are set aside"
    record_key = "data.order_id"

    def define_source(self, runtime_params: FailedRecordsParams) -> BaseSource:
        data: List[Any] = [
            {"order_id": i, "note": "{{ marker }}", "pad": "x" * runtime_params.get("pad", 0)}
            for i in range(1, runtime_params.get("total", 6) + 1)
        ]
        return e2e_mock(data=data, batch_size=runtime_params.get("per_job", 3))

    def define_transformations(
        self, records: Records, runtime_params: FailedRecordsParams
    ) -> Transformations:
        mode = runtime_params.get("mode")
        if mode == "rebuilt":
            return [e2e_fr_rebuild, e2e_fr_lookup]
        if mode == "starts":
            return [e2e_fr_start, e2e_fr_lookup, e2e_fr_same]
        after = {"batch": [e2e_fr_same], "drop": [e2e_fr_drop]}
        return [e2e_fr_lookup, *after.get(mode or "keep", [])]

    def define_destination(
        self, records: Records, runtime_params: FailedRecordsParams
    ) -> BaseDestination:
        return api_destination(
            url=f"{MOCK}/items/{runtime_params['marker']}/{{data.order_id}}",
            method="PUT",
            auth_token="test-webhook-token",
            per_record=True,
        )

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: FailedRecordsParams
    ) -> None:
        told = f"{summary.records_failed}-of-{summary.records_in + summary.records_failed}"
        httpx.put(
            f"{MOCK}/items/{runtime_params['marker']}-hook/{told}",
            headers={"Authorization": "Bearer test-webhook-token"},
            json={},
        ).raise_for_status()


class E2EFailedRecordsPushPipeline(PushPipeline[FailedRecordsParams]):
    name = "e2e_failed_records_push"
    description = "E2E: the pushed IDs whose record failed are fetched for again, alone"
    record_key = "order_id"

    def define_source(self, records: List[Any], runtime_params: FailedRecordsParams) -> BaseSource:
        return e2e_mock(data=[{"order_id": i} for i in records])

    def define_transformations(
        self, records: Records, runtime_params: FailedRecordsParams
    ) -> Transformations:
        return [e2e_fr_all_found, e2e_fr_lookup]

    def define_destination(
        self, records: Records, runtime_params: FailedRecordsParams
    ) -> BaseDestination:
        return api_destination(
            url=f"{MOCK}/items/{runtime_params['marker']}/{{data.order_id}}",
            method="PUT",
            auth_token="test-webhook-token",
            per_record=True,
        )
