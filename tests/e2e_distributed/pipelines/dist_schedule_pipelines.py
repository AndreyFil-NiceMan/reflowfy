"""Pipelines for the schedule pause/resume tests (``test_schedules.py``).

dist_scheduled   fires every minute (``schedules``) with ``run`` = ``dist-scheduled``:
                 ``total`` generated records in jobs of ``per_job``, delivered to the sink
                 channel ``run`` by the workers. A manual ``/run`` passes its own ``run``.

The test leaves the schedule paused when it ends, so a deployment that carries this file
is not sent a run every minute between test runs; the test resumes it itself.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    ScheduledRun,
    Transformations,
    chunk,
    job,
)
from reflowfy.destinations.api import api_destination

SINK = "http://e2e-sink:8080"
SCHEDULED_CHANNEL = "dist-scheduled"


class DistScheduledParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    total: Annotated[NotRequired[int], Param("Records to generate", default=4)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=2)]
    job_index: NotRequired[int]


class DistScheduled(AbstractPipeline[DistScheduledParams]):
    name = "dist_scheduled"
    description = "Distributed E2E: a cron schedule (every minute) -> sink"
    schedules = [ScheduledRun(name="default", cron="* * * * *", params={"run": SCHEDULED_CHANNEL})]

    def define_jobs(self, runtime_params: DistScheduledParams):
        records = [{"id": i} for i in range(1, runtime_params.get("total", 4) + 1)]
        for index, part in enumerate(chunk(records, runtime_params.get("per_job", 2))):
            yield job(part, job_index=index)

    def define_transformations(
        self, records: Records, runtime_params: DistScheduledParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: DistScheduledParams
    ) -> BaseDestination:
        body: Dict[str, Any] = {
            "job_index": runtime_params.get("job_index"),
            "records": [{"id": r["id"]} for r in records],
        }
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}"
        return api_destination(url=url, body=body)
