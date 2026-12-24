"""E2E pipeline for the API's UI gateway (``tests/e2e/test_ui_gateway.py``) and live updates.

Run only by those two files, which never run at once (``SHARED_GROUPS`` in conftest.py), so
what is listed and counted under its name is the test's own.
"""

from typing import Any, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Param,
    Record,
    Records,
    RuntimeParams,
    SkipRecord,
    Transformations,
    job,
    sql_source,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console


class UiGatewayParams(RuntimeParams, total=False):
    # Records 1..size, half in each of two jobs (the history test asks for more than 20 a
    # job, so the console's view of the job payload is cut short).
    size: Annotated[NotRequired[int], Param(default=4)]
    # The record whose step raises ValueError, failing its job (0: none).
    fail_on: Annotated[NotRequired[int], Param(default=0)]


@transformation(name="ui_gateway_skip_three", per_record=True)
def skip_three(record: Record, runtime_params: UiGatewayParams) -> Record:
    """Drops record 3 with a reason, so the run's skipped total is not zero; fails the job
    holding record ``fail_on``."""
    if record["id"] == runtime_params.get("fail_on", 0):
        raise ValueError("ui gateway was asked to fail")
    if record["id"] == 3:
        raise SkipRecord("three")
    return record


class E2EUiGatewayPipeline(AbstractPipeline[UiGatewayParams]):
    name = "e2e_ui_gateway"
    description = "Two small jobs to a console, read back through the API"

    def define_jobs(self, runtime_params: UiGatewayParams) -> Any:
        size = runtime_params.get("size", 4)
        rows: List[Any] = [{"id": i} for i in range(1, size + 1)]
        yield job(rows[: size // 2])
        yield job(rows[size // 2 :])

    def define_transformations(
        self, records: Records, runtime_params: UiGatewayParams
    ) -> Transformations:
        return [skip_three]

    def define_destination(
        self, records: Records, runtime_params: UiGatewayParams
    ) -> BaseDestination:
        return e2e_console()


class StepsNeedARunParams(RuntimeParams, total=False):
    region: Required[str]  # no default: a description without a run has none


class E2EUiGatewayStepsNeedARunPipeline(AbstractPipeline[StepsNeedARunParams]):
    """Never run: its steps depend on a parameter with no default, so the pipeline list
    cannot say what they are (``describe_steps`` fails and reports none)."""

    name = "e2e_ui_gateway_steps_need_a_run"
    description = "Steps picked by a required region, unknown until a run"

    def define_jobs(self, runtime_params: StepsNeedARunParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: Records, runtime_params: StepsNeedARunParams
    ) -> Transformations:
        return [skip_three] if runtime_params["region"] == "eu" else []

    def define_destination(
        self, records: Records, runtime_params: StepsNeedARunParams
    ) -> BaseDestination:
        return e2e_console()


class E2EUiGatewayDescribedPipeline(AbstractPipeline[RuntimeParams]):
    """Never run: the pipeline list describes its source, whose binds hold a long list (a
    batch of ids) and a short one deep in the settings."""

    name = "e2e_ui_gateway_described"
    description = "A SQL source with 100 ids bound, as GET /pipelines shows it"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return sql_source(
            connection_url="postgresql://reader:not-shown@postgres:5432/reflowfy",
            query="SELECT id FROM accounts WHERE id IN :ids AND region IN :regions",
            params={"ids": list(range(1, 101)), "regions": ["eu", "us"]},
        )

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console()


class _UndescribableSource:
    """What define_source builds for the pipeline below: its own describe() fails."""

    def describe(self) -> Any:
        raise AttributeError("config is not a dict")


class E2EUiGatewayUndescribablePipeline(AbstractPipeline[RuntimeParams]):
    """Never run: a source whose describe() raises is shown as "needs a run" (None); the
    pipeline list still answers for every pipeline."""

    name = "e2e_ui_gateway_undescribable"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return _UndescribableSource()

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console()


class _SourceWithoutDescribe:
    """A duck source that has no describe() at all."""


class E2EUiGatewayDuckSourcePipeline(AbstractPipeline[RuntimeParams]):
    """Never run: a source with no describe() is shown as "needs a run" (None)."""

    name = "e2e_ui_gateway_duck_source"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return _SourceWithoutDescribe()

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console()


class _OddlyDescribedSource:
    """A duck source whose describe() answers a name, not a type and its settings."""

    def describe(self) -> Any:
        return "MySource"


class E2EUiGatewayOddlyDescribedPipeline(AbstractPipeline[RuntimeParams]):
    """Never run: GET /pipelines promises a source as a type and settings, and the API
    checks its answer, so a describe() of another shape is "needs a run" (None), not a 500
    for the whole list."""

    name = "e2e_ui_gateway_oddly_described"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return _OddlyDescribedSource()

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console()
