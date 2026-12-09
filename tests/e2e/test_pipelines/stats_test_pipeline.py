"""E2E pipeline for the dashboard stats tests (``tests/e2e/test_stats_routes.py``).

Its own name, run by nothing else (no schedule), so the per-pipeline numbers under
``/stats`` are exact. ``fail_jobs``: how many of its 2 jobs raise (0, 1 or 2).
"""

from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    job,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console


class StatsParams(RuntimeParams, total=False):
    fail_jobs: Annotated[NotRequired[int], Param("Jobs (of 2) that fail", default=0)]
    job_index: NotRequired[int]


@transformation("e2e_stats_maybe_fail")
def e2e_stats_maybe_fail(records: Records, runtime_params: StatsParams) -> Records:
    if runtime_params.get("job_index", 0) < runtime_params.get("fail_jobs", 0):
        raise RuntimeError("e2e_stats_test: failing on purpose")
    return records


class E2EStatsTestPipeline(AbstractPipeline[StatsParams]):
    name = "e2e_stats_test"

    def define_jobs(self, runtime_params: StatsParams) -> Any:
        rows: List[Any] = [{"id": i} for i in range(1, 5)]
        yield job(rows[:2], job_index=0)
        yield job(rows[2:], job_index=1)

    def define_transformations(
        self, records: Records, runtime_params: StatsParams
    ) -> Transformations:
        return [e2e_stats_maybe_fail]

    def define_destination(self, records: Records, runtime_params: StatsParams) -> BaseDestination:
        return e2e_console()
