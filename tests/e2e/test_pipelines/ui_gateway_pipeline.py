"""E2E pipeline for the API's UI gateway (``tests/e2e/test_ui_gateway.py``).

Run only there, so the executions listed under its name are the test's own.
"""

from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Record,
    Records,
    RuntimeParams,
    SkipRecord,
    Transformations,
    job,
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
