"""Distributed E2E pipeline for sources read inside transformations.

Same conventions as ``dist_pipelines.py``. Each job's records are looked up in the sink's
mock users API (``/api/{run}/users/{id}``) on the workers; ``define_transformations``
reads user 0 of it, and the API counts the calls.
"""

from typing import Any, List
from urllib.parse import quote

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    id_based_api_source,
    sql_source,
    transformation,
)

SINK = "http://e2e-sink:8080"
SQL = "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"


class StepFetchParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    sql_url: Annotated[NotRequired[str], Param("A Postgres the workers reach", default=SQL)]


def user(params: StepFetchParams, key: str) -> Any:
    base = f"{params.get('sink_url', SINK)}/api/{params.get('run', '')}"
    return id_based_api_source(base, "/users/{id}", ids=[key])


@transformation(per_record=True)
async def dist_sf_user(record: Any, runtime_params: StepFetchParams) -> Any:
    source = user(runtime_params, quote(str(record["id"]), safe=""))
    retry = RetryConfig(max_attempts=4, min_wait_seconds=0.1, multiplier=0.1)
    rows: Any = await source.with_retry(retry).fetch_async(runtime_params)
    return {**record, "name": rows[0]["data"]["name"]}


@transformation(per_record=True)
async def dist_sf_sql(record: Any, runtime_params: StepFetchParams) -> Any:
    source = sql_source(runtime_params.get("sql_url", SQL), "SELECT {{ key }}::text AS key")
    params: Any = {**runtime_params, "key": str(record["id"])}
    rows: Any = await source.fetch_async(params)
    return {**record, "key": rows[0]["data"]["key"]}


class DistStepFetch(PushPipeline[StepFetchParams]):
    name = "dist_step_fetch"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        user(runtime_params, "0").fetch(runtime_params)
        return [dist_sf_user, dist_sf_sql]

    def define_destination(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        sink = runtime_params.get("sink_url", SINK)
        return api_destination(
            url=f"{sink}/ingest/{runtime_params.get('run', '')}",
            body={"records": [{"id": r["id"]} for r in records], "seen": records},
        )
