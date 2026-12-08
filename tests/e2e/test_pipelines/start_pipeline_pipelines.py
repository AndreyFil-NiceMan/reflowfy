"""start_pipeline / pipeline_destination E2E pipelines.

- ``e2e_start_child``: a PushPipeline, 2 records per job, that the others start.
- ``e2e_start_parent``: a transformation calls ``start_pipeline`` with the job's ids.
- ``e2e_start_via_destination``: ``define_destination`` returns the child's class.
- ``e2e_start_bad_call``: asks for a pipeline that does not exist; its job fails.
"""

from typing import Any, Dict, List, cast

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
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


@transformation("e2e_start_children")
def e2e_start_children(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    start_pipeline(
        "e2e_start_child",
        records=[{"parent_id": _id(r)} for r in records],
        params={"tag": "from_parent"},
    )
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
