"""``e2e_date_params``: a day and a moment, echoed to the mock webhook as the hooks got them."""

from typing import Any, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams
from tests.e2e.test_pipelines.destinations import e2e_http_runtime_params
from tests.e2e.test_pipelines.sources import e2e_mock


class DateParams(RuntimeParams, total=False):
    from_day: Required[Annotated[str, Param("First day to send", format="date")]]
    since: Annotated[NotRequired[str], Param("Updated from here", format="datetime")]


class E2EDateParams(AbstractPipeline[DateParams]):
    name = "e2e_date_params"

    def define_source(self, runtime_params: DateParams) -> Any:
        return e2e_mock(count=1, batch_size=1)

    def define_transformations(self, records: List[Any], runtime_params: DateParams) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: DateParams) -> Any:
        return e2e_http_runtime_params(body={"records": records, "runtime_params": runtime_params})
