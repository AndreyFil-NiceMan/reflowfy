"""E2E pipeline for the API's UI gateway (``tests/e2e/test_ui_gateway.py``).

Run only there, so the executions listed under its name are the test's own.
"""

from typing import Any, List

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Record,
    Records,
    RuntimeParams,
    SkipRecord,
    Transformations,
    job,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console


@transformation(name="ui_gateway_skip_three", per_record=True)
def skip_three(record: Record, runtime_params: RuntimeParams) -> Record:
    """Drops record 3 with a reason, so the run's skipped total is not zero."""
    if record["id"] == 3:
        raise SkipRecord("three")
    return record


class E2EUiGatewayPipeline(AbstractPipeline[RuntimeParams]):
    name = "e2e_ui_gateway"
    description = "Two small jobs to a console, read back through the API"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        rows: List[Any] = [{"id": i} for i in range(1, 5)]
        yield job(rows[:2])
        yield job(rows[2:])

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return [skip_three]

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console()
