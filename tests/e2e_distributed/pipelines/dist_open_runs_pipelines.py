"""Pipelines for ``test_manager_never_locks_up.py``.

dist_open_run      ``total`` one-record jobs to the sink channel ``run`` at one job a minute:
                   a run that stays open while it does next to nothing. ``fail`` fails every
                   job. A run with ``rate_limit=0`` is unlimited.
dist_due_schedule  a schedule that comes due once a year, so only the test makes it due.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    ScheduledRun,
    api_destination,
    console_destination,
    job,
    transformation,
)

SINK = "http://e2e-sink:8080"


class DistOpenRunParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("Sink URL as workers see it", default=SINK)]
    total: Annotated[NotRequired[int], Param("Jobs of one record each", default=3)]
    fail: Annotated[NotRequired[bool], Param("Fail every job", default=False)]
    job_index: NotRequired[int]


@transformation("dist_open_run_fail_if_asked")
def fail_if_asked(records: Records, runtime_params: DistOpenRunParams) -> Records:
    if runtime_params.get("fail"):
        raise RuntimeError("asked to fail")
    return records


class DistOpenRun(AbstractPipeline[DistOpenRunParams]):
    name = "dist_open_run"
    rate_limit = 1

    def define_jobs(self, runtime_params: DistOpenRunParams):
        for i in range(runtime_params.get("total", 3)):
            yield job([{"id": i}], job_index=i)

    def define_transformations(
        self, records: Records, runtime_params: DistOpenRunParams
    ) -> List[Any]:
        return [fail_if_asked]

    def define_destination(
        self, records: Records, runtime_params: DistOpenRunParams
    ) -> BaseDestination:
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}"
        body = {"job_index": runtime_params.get("job_index"), "records": records}
        return api_destination(url=url, body=body)


class DistDueSchedule(AbstractPipeline[RuntimeParams]):
    name = "dist_due_schedule"
    schedules = [ScheduledRun(name="yearly", cron="0 0 1 1 *")]

    def define_jobs(self, runtime_params: RuntimeParams):
        yield job([{"id": 1}])

    def define_transformations(self, records: Records, runtime_params: RuntimeParams) -> List[Any]:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return console_destination()
