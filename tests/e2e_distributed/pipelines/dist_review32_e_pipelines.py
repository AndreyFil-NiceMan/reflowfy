"""Pipelines for ``tests/e2e_distributed/test_review32_e.py`` (copy them into the stack like
the other ``dist_*.py`` files).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r32e_api_params  one one-record job; ``tags`` (a list, default ``["a"]``, in the
                          API run route's JSON body) and ``level`` (a mixed
                          ``Literal["auto", 1, 2]``, in its query string) are sent in the
                          batch, with ``level``'s Python type name, as the worker got them
"""

from typing import Any, Iterator, List, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, api_destination, job

SINK = "http://e2e-sink:8080"


class DistR32eApiParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    tags: Annotated[NotRequired[List[str]], Param("Tags", default=["a"])]
    level: Annotated[NotRequired[Literal["auto", 1, 2]], Param("A mixed choice", default="auto")]


class DistR32eApiParamsPipeline(AbstractPipeline[DistR32eApiParams]):
    name = "dist_r32e_api_params"

    def define_jobs(self, runtime_params: DistR32eApiParams) -> Iterator[Any]:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32eApiParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32eApiParams) -> Any:
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}"
        level = runtime_params.get("level")
        return api_destination(
            url=url,
            body={
                "records": [{"id": r["id"]} for r in records],
                "tags": runtime_params.get("tags"),
                "level": level,
                "level_type": type(level).__name__,
            },
            dedup_identity={"url": url},
        )
