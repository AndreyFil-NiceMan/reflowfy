"""Distributed E2E: pipelines whose code makes one authoring mistake (``test_declaration_checks.py``).

- ``dist_ac_mistakes``: ``scenario`` picks the mistake: a hook that returned None
  (``no_jobs``, ``no_destination``), ``should_apply_transformation`` returning None, a
  framework key as a job param, ``start_pipeline`` in ``define_transformations``, and
  ``record["amount"]`` for what is under ``record["data"]``; ``ok`` makes none.
- ``dist_ac_defaults``: changes a mutable default in place.
- ``dist_ac_typed_list``: a parameter with a default that is not ``NotRequired``.

A mistake that keeps a pipeline from registering is not here: it would be a problem of the
whole project. ``tests/unit/test_declaration_checks.py`` has those.
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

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
    api_destination,
    destination,
    job,
    mock_source,
    start_pipeline,
    transformation,
)

SINK = "http://e2e-sink:8080"


def _send(url: str, run: str) -> Any:
    """One ``PUT /record/<run>/<id>`` per record."""
    return api_destination(url=f"{url}/record/{run}/{{id}}", method="PUT", per_record=True)


class DistAcParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("The sink as workers see it", default=SINK)]
    scenario: Annotated[NotRequired[str], Param("Which mistake to make", default="ok")]


class DistAcRequiredParams(RuntimeParams):
    run: str
    sink_url: str
    days: Annotated[int, Param("Not marked NotRequired, but it has a default", default=9)]


@transformation("dist_ac_step")
def dist_ac_step(records: Records, runtime_params: DistAcParams) -> Records:
    return records


@transformation("dist_ac_flat_key")
def dist_ac_flat_key(records: Records, runtime_params: DistAcParams) -> Records:
    return [{"id": record["id"], "amount": record["amount"]} for record in records]


@transformation("dist_ac_unwrap")
def dist_ac_unwrap(records: Records, runtime_params: DistAcRequiredParams) -> Records:
    return [record["data"] for record in records]


class DistAcChild(PushPipeline[RuntimeParams]):
    """What ``scenario="start"`` would start, and a list's bare class in ``dist_ac_typed_list``."""

    name = "dist_ac_child"

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Destinations:
        raise SkipJob("nothing to write")


class DistAcMistakes(AbstractPipeline[DistAcParams]):
    name = "dist_ac_mistakes"

    def define_jobs(self, runtime_params: DistAcParams) -> Any:
        rows: List[Record] = [{"id": 1, "data": {"id": 1, "amount": "SEKRET-ac"}}]
        if runtime_params.get("scenario") == "job_param":
            return [job(rows, batch_id="mine")]
        if runtime_params.get("scenario") == "no_jobs":
            return None
        return [rows]

    def define_transformations(
        self, records: Records, runtime_params: DistAcParams
    ) -> Transformations:
        scenario = runtime_params.get("scenario")
        if scenario == "start":
            start_pipeline("dist_ac_child", records=[{"id": 1}])
        if scenario == "flat_key":
            return [dist_ac_flat_key]
        return [dist_ac_step]

    def should_apply_transformation(
        self, transformation: BaseTransformation, runtime_params: DistAcParams, records: Records
    ) -> Any:
        return None if runtime_params.get("scenario") == "should_apply" else True

    def define_destination(self, records: Records, runtime_params: DistAcParams) -> Any:
        if runtime_params.get("scenario") == "no_destination":
            return None
        return _send(runtime_params.get("sink_url", SINK), runtime_params.get("run", ""))


class DistAcDefaultParams(DistAcParams, total=False):
    tags: Annotated[NotRequired[List[str]], Param("Changed in place", default=["a"])]


class DistAcDefaults(AbstractPipeline[DistAcDefaultParams]):
    """``define_jobs`` changes its default list in place: the next run must not see it."""

    name = "dist_ac_defaults"

    def define_jobs(self, runtime_params: DistAcDefaultParams) -> Any:
        tags = runtime_params.get("tags", [])
        tags.append("b")
        return [[{"id": "".join(tags)}]]

    def define_transformations(
        self, records: Records, runtime_params: DistAcDefaultParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: DistAcDefaultParams) -> Any:
        return _send(runtime_params.get("sink_url", SINK), runtime_params.get("run", ""))


@destination(per_record=True)
def dist_ac_route(record: Record, runtime_params: DistAcRequiredParams) -> Any:
    return _send(runtime_params["sink_url"], runtime_params["run"])


class DistAcTypedList(AbstractPipeline[DistAcRequiredParams]):
    """A default on a key that is not ``NotRequired``; a list holding a pipeline's class."""

    name = "dist_ac_typed_list"

    def define_source(self, runtime_params: DistAcRequiredParams) -> Any:
        rows: List[Dict[str, int]] = [{"id": runtime_params["days"]}]
        return mock_source(rows)

    def define_transformations(
        self, records: Records, runtime_params: DistAcRequiredParams
    ) -> Transformations:
        return [dist_ac_unwrap]

    def define_destination(
        self, records: Records, runtime_params: DistAcRequiredParams
    ) -> Destinations:
        return [dist_ac_route, DistAcChild]
