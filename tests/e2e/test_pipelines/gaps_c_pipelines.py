"""E2E pipelines for the changed core/worker/manager lines (``tests/e2e/test_core_fixes.py``).

Each sends to the mock API (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key, so tests never see each other's requests.

- ``e2e_gc_typed``: ``record_type`` is a TypedDict two levels below a generic envelope
  (``GcAudited(GcTaxed)``, ``GcTaxed(GcEnvelope[GcOrder])``) whose ``history: List[T]``
  must be checked as ``List[GcOrder]``: the record with a string id in its history is
  skipped. ``validate_steps`` checks the step's ``-> List[TypedRecord[GcOrder]]`` (a
  subscripted generic, used as it is).
- ``e2e_gc_bytes_param``: ``define_jobs`` tags its job with a PostgreSQL ``bytea`` value
  (a ``memoryview``); the job's records arrive carrying it as bytes are shown.
- ``e2e_gc_health``: a destination of the user's own whose ``health_check`` says no
  without saying why (``healthy=False``), on a pipeline with
  ``enable_duplicate_records = False``: the job fails and its dedup claims are let go.
- ``e2e_gc_child``: two records to ``/gaps/{run}/child-{tag}``; started by
  ``e2e_gc_parent``, which asks for it from a transformation with ``start_pipeline``
  (params only, no records: ``via="start"``) or ``run_pipeline`` (``via="run"``,
  outside any lifecycle hook, so the run has no parent).
"""

from typing import Any, Dict, Generic, Iterator, List, Optional, TypeVar

from sqlalchemy import create_engine, text
from typing_extensions import Annotated, Literal, NotRequired, Required, TypedDict

import httpx

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    RuntimeParams,
    TypedRecord,
    job,
    run_pipeline,
    start_pipeline,
    transformation,
)
from reflowfy.core.planning import PlannedJob
from tests.e2e.test_pipelines.framework_gaps_pipelines import SQL_URL, gap_destination, gap_url

T = TypeVar("T")


class GcRunParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]


# ---------------------------------------------------------------------------
# record_type: a TypedDict below a generic envelope with a List[T] field
# ---------------------------------------------------------------------------


class GcOrder(TypedDict):
    id: int


class GcEnvelope(TypedDict, Generic[T]):
    data: T
    history: List[T]


class GcTaxed(GcEnvelope[GcOrder]):
    tax: NotRequired[float]


class GcAudited(GcTaxed):
    note: NotRequired[str]


@transformation("e2e_gc_keep_data")
def e2e_gc_keep_data(
    records: List[GcAudited], runtime_params: GcRunParams
) -> List[TypedRecord[GcOrder]]:
    return [{"data": r["data"]} for r in records]


class GcTyped(AbstractPipeline[GcRunParams]):
    name = "e2e_gc_typed"
    record_type = GcAudited
    on_invalid_record = "skip"
    validate_steps = True

    def define_jobs(self, runtime_params: GcRunParams) -> Iterator[PlannedJob]:
        orders: List[Dict[str, Any]] = [
            {"data": {"id": 1}, "history": [{"id": 0}]},
            {"data": {"id": 2}, "history": [{"id": "old"}]},  # history holds a str id
            {"data": {"id": 3}, "history": []},
        ]
        yield job(orders)

    def define_transformations(self, records: List[GcAudited], runtime_params: GcRunParams) -> Any:
        return [e2e_gc_keep_data()]

    def define_destination(self, records: List[Any], runtime_params: GcRunParams) -> Any:
        return gap_destination(runtime_params["run"], "typed")


# ---------------------------------------------------------------------------
# A job param read from a bytea column
# ---------------------------------------------------------------------------


@transformation("e2e_gc_stamp_checksum")
def e2e_gc_stamp_checksum(records: List[Dict[str, Any]], runtime_params: Any) -> List[Any]:
    checksum: Any = runtime_params.get("checksum")
    return [{**r, "checksum": checksum} for r in records]


class GcBytesParam(AbstractPipeline[GcRunParams]):
    name = "e2e_gc_bytes_param"

    def define_jobs(self, runtime_params: GcRunParams) -> Iterator[PlannedJob]:
        engine = create_engine(SQL_URL)
        try:
            with engine.connect() as connection:
                checksum = connection.execute(text("SELECT decode('01ff', 'hex')")).scalar()
        finally:
            engine.dispose()
        yield job([{"id": 1}, {"id": 2}], checksum=checksum)

    def define_transformations(self, records: List[Any], runtime_params: GcRunParams) -> Any:
        return [e2e_gc_stamp_checksum()]

    def define_destination(self, records: List[Any], runtime_params: GcRunParams) -> Any:
        return gap_destination(runtime_params["run"], "bytes")


# ---------------------------------------------------------------------------
# An unhealthy destination of the user's own, with record dedup on
# ---------------------------------------------------------------------------


class GcHealthParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]
    healthy: Annotated[NotRequired[bool], Param("What health_check answers", default=True)]


class GcPostEach(BaseDestination):
    """POSTs each record to ``/gaps/{run}/health``; ``healthy`` is kept off ``config``, so
    a healthy and an unhealthy run hash their records the same way."""

    def __init__(self, run: str, healthy: bool) -> None:
        super().__init__({"run": run})
        self.healthy = healthy

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        async with httpx.AsyncClient(timeout=10.0) as client:
            for record in records:
                url = gap_url(str(self.config["run"]), "health")
                (await client.post(url, json=record)).raise_for_status()

    async def health_check(self) -> bool:
        return self.healthy  # says no without a reason


class GcHealth(AbstractPipeline[GcHealthParams]):
    name = "e2e_gc_health"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: GcHealthParams) -> Iterator[PlannedJob]:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: GcHealthParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GcHealthParams) -> Any:
        return GcPostEach(runtime_params["run"], runtime_params.get("healthy", True))


# ---------------------------------------------------------------------------
# A child run asked for from a job: start_pipeline with params only, run_pipeline
# ---------------------------------------------------------------------------


class GcChildParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]
    tag: Annotated[NotRequired[str], Param("Names the /gaps key", default="x")]


class GcChild(AbstractPipeline[GcChildParams]):
    name = "e2e_gc_child"

    def define_jobs(self, runtime_params: GcChildParams) -> Iterator[PlannedJob]:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: GcChildParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GcChildParams) -> Any:
        tag = runtime_params.get("tag", "x")
        return gap_destination(runtime_params["run"], f"child-{tag}")


class GcParentParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]
    via: Annotated[NotRequired[Literal["start", "run"]], Param("How", default="start")]


@transformation("e2e_gc_ask_for_child")
def e2e_gc_ask_for_child(records: List[Dict[str, Any]], runtime_params: Any) -> List[Any]:
    run = str(runtime_params["run"])
    if runtime_params.get("via") == "run":
        child_id = run_pipeline("e2e_gc_child", {"run": run, "tag": "run"})
        return [{**r, "child_execution_id": child_id} for r in records]
    start_pipeline("e2e_gc_child", params={"run": run, "tag": "start"})
    return records


class GcParent(AbstractPipeline[GcParentParams]):
    name = "e2e_gc_parent"

    def define_jobs(self, runtime_params: GcParentParams) -> Iterator[PlannedJob]:
        yield job([{"id": 10}])

    def define_transformations(self, records: List[Any], runtime_params: GcParentParams) -> Any:
        return [e2e_gc_ask_for_child()]

    def define_destination(self, records: List[Any], runtime_params: GcParentParams) -> Any:
        return gap_destination(runtime_params["run"], "parent")
