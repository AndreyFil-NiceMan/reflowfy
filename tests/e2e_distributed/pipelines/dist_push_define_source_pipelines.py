"""Distributed E2E pipelines for ``define_source`` in a PushPipeline
(``test_push_define_source.py``).

``dist_key_parent`` generates ``total`` records in jobs of ``per_job`` and sends each job's,
whole, to a run of ``dist_key_child`` (``pipeline_destination``). The child fetches them
back by the id in each from the sink's mock users API and
delivers what it got to the sink channel ``run``.
"""

from typing import Any, Dict, Iterator, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    chunk,
    id_based_api_source,
    pipeline_destination,
)

SINK = "http://e2e-sink:8080"


class DistKeyParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


class DistKeyParentParams(DistKeyParams, total=False):
    total: Annotated[NotRequired[int], Param("Records to generate", default=60)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=20)]
    field: Annotated[NotRequired[str], Param("The field that holds the id", default="id")]


class DistKeyParent(AbstractPipeline[DistKeyParentParams]):
    name = "dist_key_parent"

    def define_jobs(self, runtime_params: DistKeyParentParams) -> Iterator[Any]:
        field = runtime_params.get("field", "id")
        count = runtime_params.get("total", 60)
        rows = [{"data": {field: i, "friend": i + 1000}} for i in range(1, count + 1)]
        yield from chunk(rows, runtime_params.get("per_job", 20))

    def define_transformations(
        self, records: List[Any], runtime_params: DistKeyParentParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistKeyParentParams) -> Any:
        given: Dict[str, Any] = dict(runtime_params)
        return pipeline_destination(
            "dist_key_child", params={key: given[key] for key in ("run", "sink_url")}
        )


class DistKeyChild(PushPipeline[DistKeyParams]):
    name = "dist_key_child"
    records_per_job = 7

    def define_source(self, records: List[Any], runtime_params: DistKeyParams) -> BaseSource:
        sink = runtime_params.get("sink_url", SINK)
        return id_based_api_source(
            f"{sink}/api/{runtime_params.get('run', 'x')}",
            "/users/{id}",
            ids=[r["data"]["id"] for r in records],
        )

    def define_transformations(self, records: List[Any], runtime_params: DistKeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistKeyParams) -> Any:
        body = {
            "records": [{"id": r["data"]["id"]} for r in records],
            "pushed": [r["data"]["id"] for r in runtime_params.get("pushed_records", [])],
        }
        sink = runtime_params.get("sink_url", SINK)
        return api_destination(url=f"{sink}/ingest/{runtime_params.get('run', '')}", body=body)
