"""A pipeline whose source has no data, for ``tests/e2e/test_no_data.py``.

``scenario="no_jobs"``: the source plans no job (as an Elasticsearch count of 0 or an empty
SQL table does): the manager completes the execution at once, marked ``no_data``,
without a dispatch loop. ``scenario="no_records"``: the source plans two jobs whose fetch
returns nothing (as a custom source that plans its jobs without asking whether they
hold data): they run, and the execution completes marked ``no_data`` too.
``scenario="with_data"``: the last of the two jobs fetches a record, so the run is an
ordinary success (``no_data`` false).
Writes to the console: nothing is sent unless a job fetched a record. With ``run`` set,
``on_execution_complete`` posts its ``ExecutionSummary`` to the mock server
(``/gaps/<run>/hook_complete``), so a test reads ``summary.no_data`` as a hook gets it.

A custom source and not ``job([])``: an empty static slice plans no job at all.
"""

from typing import Any, Dict, Iterator, List, Literal, Optional

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    ExecutionSummary,
    Param,
    Records,
    RuntimeParams,
    Transformations,
)
from tests.e2e.test_pipelines.destinations import e2e_console
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_url


class E2EEmptyPagesSource(BaseSource):
    """``pages`` jobs; each fetches nothing, but page ``record_on`` fetches one record."""

    def __init__(self, pages: int, record_on: int = -1, page: int = -1):
        super().__init__({"pages": pages, "record_on": record_on, "page": page})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["E2EEmptyPagesSource"]:
        for page in range(self.config["pages"]):
            yield E2EEmptyPagesSource(self.config["pages"], self.config["record_on"], page)

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        return [{"id": 1}] if self.config["page"] == self.config["record_on"] else []

    def health_check(self) -> bool:
        return True


class NoDataParams(RuntimeParams, total=False):
    scenario: Annotated[
        NotRequired[Literal["no_jobs", "no_records", "with_data"]],
        Param("What is empty", default="no_jobs"),
    ]
    run: NotRequired[str]


class E2ENoDataPipeline(AbstractPipeline[NoDataParams]):
    name = "e2e_no_data"

    def define_source(self, runtime_params: NoDataParams) -> BaseSource:
        mode = runtime_params.get("scenario", "no_jobs")
        if mode == "no_jobs":
            return E2EEmptyPagesSource(0)
        return E2EEmptyPagesSource(2, record_on=1 if mode == "with_data" else -1)

    def define_transformations(
        self, records: Records, runtime_params: NoDataParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: NoDataParams) -> BaseDestination:
        return e2e_console()

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: NoDataParams
    ) -> None:
        run = runtime_params.get("run")
        if run:
            url = gap_url(run, "hook_complete")
            httpx.post(url, json=summary.to_dict(), timeout=10).raise_for_status()
