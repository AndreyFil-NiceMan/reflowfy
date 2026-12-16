"""E2E pipeline for the API's UI gateway (``tests/e2e/test_ui_gateway.py``).

Run only there, so the executions listed under its name are the test's own.
"""

from typing import Any, List

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Records,
    RuntimeParams,
    Transformations,
    job,
)
from tests.e2e.test_pipelines.destinations import e2e_console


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
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return e2e_console()
