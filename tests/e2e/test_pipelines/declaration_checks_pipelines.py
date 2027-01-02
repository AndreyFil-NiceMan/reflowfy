"""E2E: pipelines whose code makes one authoring mistake (``test_declaration_checks.py``).

- ``e2e_ac_mistakes``: ``scenario`` picks the mistake: ``should_apply_transformation`` returning None, a
  framework key as a job param, ``start_pipeline`` in ``define_transformations``, and
  ``record["amount"]`` for what is under ``record["data"]``; ``ok`` makes none. In
  ``bad_value`` it is a record's value that a per-record step cannot use, not the code.
- ``e2e_ac_defaults``: changes a mutable default in place.
- ``e2e_ac_typed_list``: a parameter with a default that is not ``NotRequired``.

A mistake that keeps a pipeline from registering is not here: it would be a problem of the
whole project. ``tests/unit/test_declaration_checks.py`` has those.
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseTransformation,
    Destinations,
    Param,
    PushPipeline,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    SkipJob,
    destination,
    job,
    mock_source,
    start_pipeline,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_destination, gap_request


class AcParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param("Key of the mock server", default="x")]
    scenario: Annotated[NotRequired[str], Param("Which mistake to make", default="ok")]


class AcRequiredParams(RuntimeParams):
    run: str
    days: Annotated[int, Param("Not marked NotRequired, but it has a default", default=9)]


@transformation("e2e_ac_step")
def e2e_ac_step(records: Records, runtime_params: AcParams) -> Records:
    return records


@transformation("e2e_ac_flat_key")
def e2e_ac_flat_key(records: Records, runtime_params: AcParams) -> Records:
    return [{"id": record["id"], "amount": record["amount"]} for record in records]


@transformation("e2e_ac_amount", per_record=True)
def e2e_ac_amount(record: Record, runtime_params: AcParams) -> Record:
    if not record["data"]["amount"].isdigit():
        raise ValueError("amount is not a number")
    return record


@transformation("e2e_ac_unwrap")
def e2e_ac_unwrap(records: Records, runtime_params: AcRequiredParams) -> Records:
    return [record["data"] for record in records]


class AcChild(PushPipeline[RuntimeParams]):
    """What ``scenario="start"`` would start, and a list's bare class in ``e2e_ac_typed_list``."""

    name = "e2e_ac_child"

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Destinations:
        raise SkipJob("nothing to write")


class AcMistakes(AbstractPipeline[AcParams]):
    name = "e2e_ac_mistakes"

    def define_jobs(self, runtime_params: AcParams) -> Any:
        rows: List[Record] = [{"id": 1, "data": {"id": 1, "amount": "SEKRET-ac"}}]
        if runtime_params.get("scenario") == "job_param":
            return [job(rows, batch_id="mine")]
        return [rows]

    def define_transformations(self, records: Records, runtime_params: AcParams) -> Transformations:
        scenario = runtime_params.get("scenario")
        if scenario == "start":
            start_pipeline("e2e_ac_child", records=[{"id": 1}])
        if scenario == "flat_key":
            return [e2e_ac_flat_key]
        if scenario == "bad_value":
            return [e2e_ac_amount]
        return [e2e_ac_step]

    def should_apply_transformation(
        self, transformation: BaseTransformation, runtime_params: AcParams, records: Records
    ) -> Any:
        return None if runtime_params.get("scenario") == "should_apply" else True

    def define_destination(self, records: Records, runtime_params: AcParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "out")


class AcDefaultParams(AcParams, total=False):
    tags: Annotated[NotRequired[List[str]], Param("Changed in place", default=["a"])]


class AcDefaults(AbstractPipeline[AcDefaultParams]):
    """``define_jobs`` changes its default list in place: the next run must not see it."""

    name = "e2e_ac_defaults"

    def define_jobs(self, runtime_params: AcDefaultParams) -> Any:
        tags = runtime_params.get("tags", [])
        tags.append("b")
        return [[{"id": "".join(tags)}]]

    def define_transformations(
        self, records: Records, runtime_params: AcDefaultParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: AcDefaultParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "out")


@destination(per_record=True)
def e2e_ac_route(record: Record, runtime_params: AcRequiredParams) -> Any:
    return gap_request(runtime_params["run"], "out")


class AcTypedList(AbstractPipeline[AcRequiredParams]):
    """A default on a key that is not ``NotRequired``; a list holding a pipeline's class."""

    name = "e2e_ac_typed_list"

    def define_source(self, runtime_params: AcRequiredParams) -> Any:
        rows: List[Dict[str, int]] = [{"id": runtime_params["days"]}]
        return mock_source(rows)

    def define_transformations(
        self, records: Records, runtime_params: AcRequiredParams
    ) -> Transformations:
        return [e2e_ac_unwrap]

    def define_destination(
        self, records: Records, runtime_params: AcRequiredParams
    ) -> Destinations:
        return [e2e_ac_route, AcChild]
