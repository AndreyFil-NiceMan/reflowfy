"""E2E pipelines for the core and connector fixes (``tests/e2e/test_core_fixes.py``).

Each sends to the mock API (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key, so tests never see each other's requests.

- ``e2e_core_typed_subclass``: ``record_type`` is a ``TypedRecord`` subclass
  (``CoreTaxedOrder(TypedRecord[CoreOrder])``) with ``on_invalid_record = "skip"``: the
  order whose ``data.id`` is a string is skipped (a subclass used to check nothing), the
  others get a tax and arrive at ``/gaps/{run}/typed``.
- ``e2e_core_planning``: ``scenario="records_from_define_source"`` returns record dicts
  from ``define_source`` (the run fails naming ``define_source`` and ``mock_source``);
  ``scenario="option_typo"`` builds ``core_multiply(facotr=2)`` (the job fails with "did
  you mean"). ``items`` is a list parameter for the broken-JSON ``/run``.
- ``e2e_core_utf8_headers``: a per-record ``api_destination`` to ``/items/{run}/{id}``
  whose header values are not ASCII: static, templated, or from a function
  (``scenario``); ``scenario="bad_auth"`` gives an unknown ``auth_type``.
- ``e2e_core_sql_comment``: an ``sql_source`` query ending ``;  -- note`` (wrapped by the
  planning probe, or with ``split`` by ``id_column`` windows), with an unused
  ``time_column``.
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, TypedDict

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    TypedRecord,
    api_destination,
    job,
    sql_source,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    MOCK_BASE,
    SQL_URL,
    gap_destination,
)
from tests.e2e.test_pipelines.each_record import each_record

# ---------------------------------------------------------------------------
# record_type: a TypedRecord subclass
# ---------------------------------------------------------------------------


class CoreOrder(TypedDict):
    id: int
    amount: float


class CoreTaxedOrder(TypedRecord[CoreOrder]):
    tax: NotRequired[float]


class CoreRunParams(RuntimeParams, total=False):
    run: str


@transformation("e2e_core_add_tax")
def e2e_core_add_tax(
    records: List[CoreTaxedOrder], runtime_params: CoreRunParams
) -> List[CoreTaxedOrder]:
    return [{"data": r["data"], "tax": round(r["data"]["amount"] * 0.2, 2)} for r in records]


class CoreTypedSubclass(AbstractPipeline[CoreRunParams]):
    name = "e2e_core_typed_subclass"
    record_type = CoreTaxedOrder
    on_invalid_record = "skip"
    validate_steps = True

    def define_jobs(self, runtime_params: CoreRunParams) -> Any:
        orders: List[Any] = [
            {"data": {"id": 1, "amount": 10.0}},
            {"data": {"id": "two", "amount": 1.0}},  # id is a str: does not match CoreOrder
            {"data": {"id": 3, "amount": 5.0}},
        ]
        yield job(orders)

    def define_transformations(
        self, records: List[CoreTaxedOrder], runtime_params: CoreRunParams
    ) -> Any:
        return [e2e_core_add_tax()]

    def define_destination(
        self, records: List[CoreTaxedOrder], runtime_params: CoreRunParams
    ) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "typed")


# ---------------------------------------------------------------------------
# Planning and option errors
# ---------------------------------------------------------------------------


@transformation("e2e_core_multiply")
def e2e_core_multiply(
    records: List[Dict[str, Any]], runtime_params: Any, *, factor: int
) -> List[Dict[str, Any]]:
    return [{**r, "value": r["id"] * factor} for r in records]


class CorePlanningParams(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]
    items: Annotated[NotRequired[List[Any]], Param("Any list, checked by /run")]


class CorePlanning(AbstractPipeline[CorePlanningParams]):
    name = "e2e_core_planning"

    def define_source(self, runtime_params: CorePlanningParams) -> Any:
        if runtime_params.get("scenario") == "records_from_define_source":
            return [{"id": 1}, {"id": 2}]  # records, not a source
        return [[{"id": 1}, {"id": 2}]]  # one job of two records

    def define_transformations(self, records: List[Any], runtime_params: CorePlanningParams) -> Any:
        if runtime_params.get("scenario") == "option_typo":
            options: Dict[str, Any] = {"facotr": 2}
            return [e2e_core_multiply(**options)]
        return [e2e_core_multiply(factor=2)]

    def define_destination(self, records: List[Any], runtime_params: CorePlanningParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "planning")


# ---------------------------------------------------------------------------
# api_destination: non-ASCII header values, auth_type checked when built
# ---------------------------------------------------------------------------


class CoreHeadersParams(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="templates")]


def _owner_header(record: Dict[str, Any]) -> Dict[str, str]:
    return {"X-Owner": f"José {record['id']}"}


class CoreUtf8Headers(AbstractPipeline[CoreHeadersParams]):
    name = "e2e_core_utf8_headers"

    def define_jobs(self, runtime_params: CoreHeadersParams) -> Any:
        yield job([{"id": 1, "city": "Zürich"}, {"id": 2, "city": "Kraków"}])

    def define_transformations(self, records: List[Any], runtime_params: CoreHeadersParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: CoreHeadersParams) -> Any:
        url = f"{MOCK_BASE}/items/{runtime_params.get('run', 'x')}/{{id}}"
        scenario = runtime_params.get("scenario", "templates")
        if scenario == "function":
            return each_record(api_destination(url=url, method="PUT", headers=_owner_header))
        if scenario == "bad_auth":
            return each_record(
                api_destination(url=url, method="PUT", auth_type="oauth", auth_token="t")
            )
        # A static value rides on the client (and its health check); a template per request.
        return each_record(
            api_destination(
                url=url,
                method="PUT",
                headers={"X-Static": "café", "X-City": "{city}"},
            )
        )


# ---------------------------------------------------------------------------
# sql_source: a comment after the trailing ';', an unused time_column
# ---------------------------------------------------------------------------


class CoreSqlParams(RuntimeParams, total=False):
    run: str
    status: Annotated[NotRequired[str], Param(default="active")]
    split: Annotated[NotRequired[bool], Param(default=False)]


class CoreSqlComment(AbstractPipeline[CoreSqlParams]):
    name = "e2e_core_sql_comment"

    def define_source(self, runtime_params: CoreSqlParams) -> Any:
        if runtime_params.get("split"):
            return sql_source(
                connection_url=SQL_URL,
                query="SELECT id, status FROM test_events WHERE status = {{ status }};  -- note",
                id_column="id",
                batch_size=1000,
            )
        return sql_source(
            connection_url=SQL_URL,
            query=(
                "SELECT id, status FROM test_events WHERE status = {{ status }} "
                "ORDER BY id LIMIT 5;  -- the first five"
            ),
            time_column="created_at",
        )

    def define_transformations(self, records: List[Any], runtime_params: CoreSqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: CoreSqlParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "sqlc")
