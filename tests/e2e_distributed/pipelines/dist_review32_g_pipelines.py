"""Pipelines for review 32, part G, over Kafka and real workers and in `reflowfy test`
(``test_review32_g.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the caller sees it. It imports only ``reflowfy``.

    dist_r32g_cli     two orders (``data.id`` 1 and 2; the first one's ``name`` holds Rich
                      markup, ``[bold]dist-r32g[/bold]``), by ``scenario``:
        ok            each record ``PUT /record/<run>/<id>``
        brackets      its step raises ``ValueError("dist_r32g return [records] from apply")``
        api404        each record ``POST /r32g-nowhere/<run>/<id>``: the sink answers 404
        route_fails   a ``@destination(per_record=True)`` raising
                      ``ValueError("dist_r32g no region for [eu-west]")``
        route_none    a ``@destination(per_record=True)`` returning None
        starts        one job per order; each job's step asks
                      ``start_pipeline("dist_r32g_child")`` with its order's id
        child_fails   the same, and the child's step raises
    dist_r32g_child   PushPipeline: each pushed record ``PUT /record/<run>/<id>``; ``fail``
                      makes its step raise ``ValueError("dist_r32g child broke")``
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    PushPipeline,
    RecordDestination,
    RetryConfig,
    RuntimeParams,
    api_destination,
    destination,
    mock_source,
    start_pipeline,
    transformation,
)


@destination("each_review32_g", per_record=True)
def _to_one(record: Any, runtime_params: Any, *, one: BaseDestination) -> BaseDestination:
    return one


def each_record(one: BaseDestination) -> RecordDestination:
    """As tests/e2e/test_pipelines/each_record.py, which the project this file is copied to lacks."""
    return _to_one(one=one)


SINK = "http://e2e-sink:8080"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)
STARTS = ("starts", "child_fails")


class DistR32gParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the caller sees it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


class DistR32gChildParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the caller sees it", default=SINK)
    ]
    fail: Annotated[NotRequired[bool], Param("Fail the child's step", default=False)]


def _per_record(params: Any, key: str) -> Any:
    return each_record(
        api_destination(
            url=f"{params.get('sink_url', SINK)}/record/{params['run']}/{{{key}}}",
            method="PUT",
            retry_config=QUICK_RETRY,
        )
    )


@transformation
def dist_r32g_step(records: List[Dict[str, Any]], runtime_params: DistR32gParams) -> List[Any]:
    scenario = runtime_params.get("scenario", "ok")
    if scenario == "brackets":
        raise ValueError("dist_r32g return [records] from apply")
    if scenario in STARTS:
        start_pipeline(
            "dist_r32g_child",
            records=[{"id": record["data"]["id"]} for record in records],
            params={
                "run": f"{runtime_params['run']}.child",
                "sink_url": runtime_params.get("sink_url", SINK),
                "fail": scenario == "child_fails",
            },
        )
    return records


@destination(per_record=True)
def dist_r32g_route(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Any:
    raise ValueError("dist_r32g no region for [eu-west]")


@destination(per_record=True)
def dist_r32g_route_none(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Any:
    return None  # not a destination: the route fails with no exception under it


class DistR32gCli(AbstractPipeline[DistR32gParams]):
    name = "dist_r32g_cli"

    def define_source(self, runtime_params: DistR32gParams) -> Any:
        orders = [{"id": 1, "name": "[bold]dist-r32g[/bold]"}, {"id": 2, "name": "plain"}]
        return mock_source(orders, batch_size=1 if runtime_params.get("scenario") in STARTS else 10)

    def define_transformations(self, records: List[Any], runtime_params: DistR32gParams) -> Any:
        return [dist_r32g_step]

    def define_destination(self, records: List[Any], runtime_params: DistR32gParams) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        if scenario == "api404":
            sink = runtime_params.get("sink_url", SINK)
            return each_record(
                api_destination(
                    url=f"{sink}/r32g-nowhere/{runtime_params['run']}/{{data.id}}",
                    retry_config=QUICK_RETRY,
                )
            )
        if scenario == "route_fails":
            return dist_r32g_route
        if scenario == "route_none":
            return dist_r32g_route_none
        return _per_record(runtime_params, "data.id")


@transformation
def dist_r32g_child_step(
    records: List[Dict[str, Any]], runtime_params: DistR32gChildParams
) -> List[Dict[str, Any]]:
    if runtime_params.get("fail"):
        raise ValueError("dist_r32g child broke")
    return records


class DistR32gChild(PushPipeline[DistR32gChildParams]):
    name = "dist_r32g_child"

    def define_transformations(
        self, records: List[Any], runtime_params: DistR32gChildParams
    ) -> Any:
        return [dist_r32g_child_step]

    def define_destination(self, records: List[Any], runtime_params: DistR32gChildParams) -> Any:
        return _per_record(runtime_params, "id")
