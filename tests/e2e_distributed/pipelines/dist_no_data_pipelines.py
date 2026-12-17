"""Pipelines for the no-data tests (``test_no_data.py``).

dist_no_data   ``scenario="no_jobs"``: plans no job (an empty source), so the manager
               completes the run at once, marked ``no_data``, without dispatching.
               ``scenario="no_records"``: plans ``jobs`` jobs whose fetch returns nothing;
               the workers run them and the run completes marked ``no_data``.
               ``scenario="with_data"``: as no_records, but the last job fetches one record,
               delivered to the sink channel ``run``: an ordinary success.
               A custom source and not ``job([])``: an empty static slice plans no job.
               ``on_execution_complete`` posts its ``ExecutionSummary`` to the sink
               channel ``<run>-hook``, so a test reads ``summary.no_data`` as a hook gets it.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, Iterator, List, Literal, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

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
from reflowfy.destinations.api import api_destination

SINK = "http://e2e-sink:8080"


class DistEmptyPagesSource(BaseSource):
    """``pages`` jobs; each fetches nothing, but page ``record_on`` fetches one record."""

    def __init__(self, pages: int, record_on: int = -1, page: int = -1):
        super().__init__({"pages": pages, "record_on": record_on, "page": page})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["DistEmptyPagesSource"]:
        for page in range(self.config["pages"]):
            yield DistEmptyPagesSource(self.config["pages"], self.config["record_on"], page)

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        return [{"id": 1}] if self.config["page"] == self.config["record_on"] else []

    def health_check(self) -> bool:
        return True


class DistNoDataParams(RuntimeParams, total=False):
    run: Required[str]
    scenario: Annotated[
        NotRequired[Literal["no_jobs", "no_records", "with_data"]],
        Param("What is empty", default="no_jobs"),
    ]
    jobs: Annotated[NotRequired[int], Param("Jobs to plan (no_records, with_data)", default=3)]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


class DistNoData(AbstractPipeline[DistNoDataParams]):
    name = "dist_no_data"
    description = "Distributed E2E: a source with no data"

    def define_source(self, runtime_params: DistNoDataParams) -> BaseSource:
        mode = runtime_params.get("scenario", "no_jobs")
        if mode == "no_jobs":
            return DistEmptyPagesSource(0)
        count = runtime_params.get("jobs", 3)
        return DistEmptyPagesSource(count, record_on=count - 1 if mode == "with_data" else -1)

    def define_transformations(
        self, records: Records, runtime_params: DistNoDataParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: DistNoDataParams
    ) -> BaseDestination:
        body: Dict[str, Any] = {"records": [{"id": r["id"]} for r in records]}
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}"
        return api_destination(url=url, body=body)

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: DistNoDataParams
    ) -> None:
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}-hook"
        body = {"records": [{"id": "complete"}], "summary": summary.to_dict()}
        httpx.post(url, json=body, timeout=10).raise_for_status()
