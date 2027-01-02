"""Pipelines for the core and connector fixes over Kafka and real workers (``test_core_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_core_typed     ``record_type`` is a TypedRecord subclass
                        (``DistTaxedOrder(TypedRecord[DistOrder])``), ``on_invalid_record
                        = "skip"``: orders whose ``data.id`` is a str are skipped on the
                        worker, the rest delivered to ``/ingest/<run>``
    dist_core_planning  ``scenario="records_from_define_source"``: ``define_source`` returns
                        record dicts, the run fails at planning naming ``define_source``;
                        ``scenario="option_typo"``: a step built with ``facotr=2`` fails each
                        job on the worker with "did you mean"; otherwise delivers ids 1..4.
                        ``items`` is a list parameter for a broken-JSON ``/run``
    dist_core_headers   a per-record ``api_destination`` (``PUT /record/<run>/<id>``) whose
                        header values are not ASCII: static + templated, or a function
                        (``scenario``); ``scenario="bad_auth"`` gives an unknown
                        ``auth_type``
    dist_core_sql       an ``sql_source`` query ending ``;  -- note`` split by ``id_column``
                        windows over ``table`` (the stack's seeded ``test_events``), and an unused
                        ``time_column`` on the unsplit variant

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    TypedRecord,
    api_destination,
    chunk,
    sql_source,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _ingest(params: Any, records: List[Any]) -> Any:
    ids = [r["data"]["id"] if "data" in r else r["id"] for r in records]
    return api_destination(
        url=f"{_sink(params)}/ingest/{params['run']}",
        body={"records": [{"id": i} for i in ids]},
    )


# --------------------------------------------------------------------------------
# record_type: a TypedRecord subclass
# --------------------------------------------------------------------------------


class DistOrder(TypedDict):
    id: int
    amount: float


class DistTaxedOrder(TypedRecord[DistOrder]):
    tax: NotRequired[float]


class DistCoreParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="")]


@transformation("dist_core_add_tax")
def dist_core_add_tax(
    records: List[DistTaxedOrder], runtime_params: DistCoreParams
) -> List[DistTaxedOrder]:
    return [{"data": r["data"], "tax": round(r["data"]["amount"] * 0.2, 2)} for r in records]


class DistCoreTyped(AbstractPipeline[DistCoreParams]):
    name = "dist_core_typed"
    record_type = DistTaxedOrder
    on_invalid_record = "skip"
    validate_steps = True

    def define_jobs(self, runtime_params: DistCoreParams) -> Any:
        # ids 1..12, three jobs of four; every id divisible by 4 is a str.
        orders: List[Any] = [
            {"data": {"id": str(i) if i % 4 == 0 else i, "amount": float(i)}} for i in range(1, 13)
        ]
        return chunk(orders, size=4)

    def define_transformations(self, records: List[Any], runtime_params: DistCoreParams) -> Any:
        return [dist_core_add_tax()]

    def define_destination(self, records: List[Any], runtime_params: DistCoreParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# Planning and option errors
# --------------------------------------------------------------------------------


@transformation("dist_core_multiply")
def dist_core_multiply(
    records: List[Dict[str, Any]], runtime_params: Any, *, factor: int
) -> List[Dict[str, Any]]:
    return [{**r, "value": r["id"] * factor} for r in records]


class DistCorePlanningParams(DistCoreParams, total=False):
    items: Annotated[NotRequired[List[Any]], Param("Any list, checked by /run")]


class DistCorePlanning(AbstractPipeline[DistCorePlanningParams]):
    name = "dist_core_planning"

    def define_source(self, runtime_params: DistCorePlanningParams) -> Any:
        if runtime_params.get("scenario") == "records_from_define_source":
            return [{"id": 1}, {"id": 2}]  # records, not a source
        return [[{"id": 1}, {"id": 2}], [{"id": 3}, {"id": 4}]]  # two jobs

    def define_transformations(
        self, records: List[Any], runtime_params: DistCorePlanningParams
    ) -> Any:
        if runtime_params.get("scenario") == "option_typo":
            options: Dict[str, Any] = {"facotr": 2}
            return [dist_core_multiply(**options)]
        return [dist_core_multiply(factor=2)]

    def define_destination(self, records: List[Any], runtime_params: DistCorePlanningParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# api_destination: non-ASCII header values, auth_type checked when built
# --------------------------------------------------------------------------------

CITIES = {1: "Zürich", 2: "Kraków", 3: "São Paulo", 4: "Reykjavík"}


def _owner_header(record: Dict[str, Any]) -> Dict[str, str]:
    return {"x-owner": f"José {record['id']}"}


class DistCoreHeaders(AbstractPipeline[DistCoreParams]):
    name = "dist_core_headers"

    def define_jobs(self, runtime_params: DistCoreParams) -> Any:
        records = [{"id": i, "city": city} for i, city in CITIES.items()]
        return chunk(records, size=2)

    def define_transformations(self, records: List[Any], runtime_params: DistCoreParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistCoreParams) -> Any:
        url = f"{_sink(runtime_params)}/record/{runtime_params['run']}/{{id}}"
        scenario = runtime_params.get("scenario", "")
        if scenario == "function":
            return each_record(api_destination(url=url, method="PUT", headers=_owner_header))
        if scenario == "bad_auth":
            return each_record(
                api_destination(url=url, method="PUT", auth_type="oauth", auth_token="t")
            )
        return each_record(
            api_destination(
                url=url,
                method="PUT",
                headers={"x-static": "café", "x-city": "{city}"},
            )
        )


# --------------------------------------------------------------------------------
# sql_source: a comment after the trailing ';'
# --------------------------------------------------------------------------------


class DistCoreSqlParams(DistCoreParams, total=False):
    sql_url: Annotated[NotRequired[str], Param("Postgres as the workers see it", default="")]
    table: Annotated[NotRequired[str], Param("SQL table the test made", default="")]
    split: Annotated[NotRequired[bool], Param("Split by id_column", default=True)]
    above: Annotated[NotRequired[int], Param("Rows with a larger id (split)", default=0)]


class DistCoreSql(AbstractPipeline[DistCoreSqlParams]):
    name = "dist_core_sql"

    def define_source(self, runtime_params: DistCoreSqlParams) -> Any:
        url = runtime_params.get("sql_url", "")
        if runtime_params.get("split", True):
            return sql_source(
                connection_url=url,
                query="SELECT id FROM {{ table | ident }} WHERE id > {{ above }};  -- note",
                id_column="id",
                batch_size=100,
            )
        return sql_source(
            connection_url=url,
            query="SELECT id FROM {{ table | ident }} ORDER BY id;  -- all of them",
            time_column="created_at",
        )

    def define_transformations(self, records: List[Any], runtime_params: DistCoreSqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistCoreSqlParams) -> Any:
        return _ingest(runtime_params, records)
