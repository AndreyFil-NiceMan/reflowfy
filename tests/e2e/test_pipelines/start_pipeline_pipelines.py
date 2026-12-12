"""start_pipeline / pipeline_destination E2E pipelines.

- ``e2e_start_child``: a PushPipeline, 2 records per job, that the others start.
- ``e2e_start_plain_child``: an ordinary pipeline (its own source) started with params.
- ``e2e_start_parent``: a transformation calls ``start_pipeline`` twice: the PushPipeline
  child with the job's ids, the plain child with params.
- ``e2e_start_via_destination``: ``define_destination`` returns the child's class.
- ``e2e_start_bad_call``: asks for a pipeline that does not exist; its job fails.
- ``e2e_start_per_record``: an async per-record step (with a timeout) asks for the push
  child once per record, and a per-record destination (with a timeout) routes them.
  Production merges the job's requests into one run; ``reflowfy test`` runs one per call.
- ``e2e_start_too_many``: one job asks for more records than ``PIPELINE_START_MAX_RECORDS``
  (10 000); the job fails and nothing is started.
- ``e2e_start_loop``: a PushPipeline that starts itself, so each run is one level deeper
  than its parent until ``PIPELINE_START_MAX_DEPTH`` (10) refuses the call.
"""

from typing import Any, Dict, List, cast

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    destination,
    BaseDestination,
    BaseSource,
    Param,
    PushPipeline,
    Records,
    RuntimeParams,
    Transformations,
    start_pipeline,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console
from tests.e2e.test_pipelines.sources import e2e_mock


class ChildParams(RuntimeParams, total=False):
    tag: Annotated[NotRequired[str], Param("Who started this run", default="none")]


class E2EStartChild(PushPipeline[ChildParams]):
    name = "e2e_start_child"
    records_per_job = 2

    def define_transformations(
        self, records: Records, runtime_params: ChildParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: ChildParams) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=2)


def _id(record: Any) -> Any:
    """The mock record's id, whether or not the source wrapped it in ``data``."""
    if not isinstance(record, dict):
        return None
    fields = cast(Dict[str, Any], record)
    inner: Any = fields.get("data", fields)
    return cast(Dict[str, Any], inner).get("id") if isinstance(inner, dict) else None


class PlainChildParams(RuntimeParams, total=False):
    region: Annotated[str, Param("Region to export")]
    count: Annotated[NotRequired[int], Param("Records to generate", default=3)]


class E2EStartPlainChild(AbstractPipeline[PlainChildParams]):
    name = "e2e_start_plain_child"

    def define_source(self, runtime_params: PlainChildParams) -> BaseSource:
        return e2e_mock(count=runtime_params.get("count", 3), batch_size=10)

    def define_transformations(
        self, records: Records, runtime_params: PlainChildParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: PlainChildParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=1)


@transformation("e2e_start_children")
def e2e_start_children(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    start_pipeline(
        "e2e_start_child",
        records=[{"parent_id": _id(r)} for r in records],
        params={"tag": "from_parent"},
    )
    start_pipeline("e2e_start_plain_child", params={"region": "eu", "count": 4})
    return records


@transformation("e2e_start_missing")
def e2e_start_missing(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    start_pipeline("e2e_no_such_pipeline", params={})
    return records


class E2EStartParent(AbstractPipeline[RuntimeParams]):
    name = "e2e_start_parent"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return e2e_mock(count=5, batch_size=5)

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return [e2e_start_children]

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=1)


class E2EStartViaDestination(AbstractPipeline[RuntimeParams]):
    name = "e2e_start_via_destination"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return e2e_mock(count=4, batch_size=4)

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Any:
        return E2EStartChild


class E2EStartBadCall(AbstractPipeline[RuntimeParams]):
    name = "e2e_start_bad_call"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return e2e_mock(count=2, batch_size=2)

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return [e2e_start_missing]

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=1)


@transformation("e2e_start_each", per_record=True, concurrency=4, timeout=5.0)
async def e2e_start_each(record: Any, runtime_params: Dict[str, Any]) -> Any:
    start_pipeline("e2e_start_child", records=[{"parent_id": _id(record)}])
    return record


@destination(name="e2e_start_route", per_record=True, timeout=5.0)
async def e2e_start_route(record: Any, runtime_params: Dict[str, Any]) -> Any:
    return e2e_console(pretty_print=False, max_records_display=1)


class E2EStartPerRecord(AbstractPipeline[RuntimeParams]):
    name = "e2e_start_per_record"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return e2e_mock(count=6, batch_size=6)

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return [e2e_start_each]

    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Any:
        return e2e_start_route


@transformation("e2e_start_too_many_step")
def e2e_start_too_many_step(records: Records, runtime_params: Dict[str, Any]) -> Records:
    start_pipeline("e2e_start_child", records=[{"i": i} for i in range(10_001)])
    return records


class E2EStartTooMany(AbstractPipeline[RuntimeParams]):
    name = "e2e_start_too_many"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return e2e_mock(count=2, batch_size=2)

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return [e2e_start_too_many_step]

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=1)


@transformation("e2e_start_loop_step")
def e2e_start_loop_step(records: Records, runtime_params: Dict[str, Any]) -> Records:
    start_pipeline("e2e_start_loop", records=[{"again": True}])
    return records


class E2EStartLoop(PushPipeline[RuntimeParams]):
    name = "e2e_start_loop"
    records_per_job = 10

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return [e2e_start_loop_step]

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=1)
