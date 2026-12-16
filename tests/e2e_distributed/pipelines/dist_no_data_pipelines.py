"""Pipelines for the no-data tests (``test_no_data.py``).

dist_no_data   ``mode="no_jobs"``: plans no job (an empty source), so the manager
               completes the run at once, marked ``no_data``, without dispatching.
               ``mode="no_records"``: plans ``jobs`` jobs whose fetch returns nothing;
               the workers run them and the run completes marked ``no_data``.
               ``mode="with_data"``: as no_records, but the last job carries one record,
               delivered to the sink channel ``run``: an ordinary success.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, Iterator, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    job,
)
from reflowfy.core.planning import PlannedJob
from reflowfy.destinations.api import api_destination

SINK = "http://e2e-sink:8080"


class DistNoDataParams(RuntimeParams, total=False):
    run: Required[str]
    mode: Annotated[
        NotRequired[Literal["no_jobs", "no_records", "with_data"]],
        Param("What is empty", default="no_jobs"),
    ]
    jobs: Annotated[NotRequired[int], Param("Jobs to plan (no_records, with_data)", default=3)]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    job_index: NotRequired[int]


class DistNoData(AbstractPipeline[DistNoDataParams]):
    name = "dist_no_data"
    description = "Distributed E2E: a source with no data"

    def define_jobs(self, runtime_params: DistNoDataParams) -> Iterator[PlannedJob]:
        mode = runtime_params.get("mode", "no_jobs")
        if mode == "no_jobs":
            return
        count = runtime_params.get("jobs", 3)
        for index in range(count):
            last = index == count - 1
            records = [{"id": 1}] if mode == "with_data" and last else []
            yield job(records, job_index=index)

    def define_transformations(
        self, records: Records, runtime_params: DistNoDataParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: DistNoDataParams
    ) -> BaseDestination:
        body: Dict[str, Any] = {
            "job_index": runtime_params.get("job_index"),
            "records": [{"id": r["id"]} for r in records],
        }
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}"
        return api_destination(url=url, body=body)
