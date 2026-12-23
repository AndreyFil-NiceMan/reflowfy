"""Pipelines for ``tests/e2e/test_manager_never_locks_up.py``.

e2e_open_run      three one-record jobs at one job a minute: a run that stays open while it
                  does next to nothing. ``fail`` fails every job (run it with
                  ``rate_limit=0``, unlimited, to have them all fail at once).
e2e_due_schedule  a schedule that comes due once a year, so only the test makes it due.
"""

from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    ScheduledRun,
    console_destination,
    job,
    transformation,
)

JOBS = 3


class OpenRunParams(RuntimeParams, total=False):
    fail: Annotated[NotRequired[bool], Param("Fail every job", default=False)]


@transformation("e2e_open_run_fail_if_asked")
def fail_if_asked(records: Records, runtime_params: OpenRunParams) -> Records:
    if runtime_params.get("fail"):
        raise RuntimeError("asked to fail")
    return records


class OpenRunPipeline(AbstractPipeline[OpenRunParams]):
    name = "e2e_open_run"
    rate_limit = 1

    def define_jobs(self, runtime_params: OpenRunParams):
        for i in range(JOBS):
            yield job([{"id": i}])

    def define_transformations(self, records: Records, runtime_params: OpenRunParams) -> List[Any]:
        return [fail_if_asked]

    def define_destination(
        self, records: Records, runtime_params: OpenRunParams
    ) -> BaseDestination:
        return console_destination()


class DueSchedulePipeline(AbstractPipeline[RuntimeParams]):
    name = "e2e_due_schedule"
    schedules = [ScheduledRun(name="yearly", cron="0 0 1 1 *")]

    def define_jobs(self, runtime_params: RuntimeParams):
        yield job([{"id": 1}])

    def define_transformations(self, records: Records, runtime_params: RuntimeParams) -> List[Any]:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return console_destination()
