"""Pipelines for the run-lifecycle fixes over Kafka (``test_run_lifecycle.py``).

``run`` is the sink channel, ``sink_url`` the sink as the workers see it.

    dist_run_dedup        one job of ``count`` records, ``PUT /record/<run>/<id>`` one at
                          a time, no retry, with content dedup
    dist_run_slow         ``jobs`` jobs of one record, each taking ``seconds``; the query
                          names the process that ran it (``host``). ``define_rate_limit``
                          reads a key only ``define_jobs`` adds, which the stored params do
                          not hold
    dist_run_broken_plan  ``define_jobs`` raises after 1001 jobs (one saved batch and one)
    dist_run_odd_text     one job dropped and one failed, each with a reason holding a lone
                          surrogate and a NUL, which Postgres cannot store

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import socket
import time
from typing import Any, List, cast

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    api_destination,
    destination,
    job,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"


def _record_request(run_params: Any, **options: Any) -> Any:
    return api_destination(
        url=f"{run_params.get('sink_url', SINK)}/record/{run_params['run']}/{{id}}",
        method="PUT",
        retry_config=RetryConfig(max_attempts=1),
        **options,
    )


def _per_record(run_params: Any, **options: Any) -> Any:
    return each_record(_record_request(run_params, **options))


class DistRunParams(RuntimeParams, total=False):
    run: Required[str]
    count: Annotated[NotRequired[int], Param(default=5)]
    jobs: Annotated[NotRequired[int], Param(default=3)]
    seconds: Annotated[NotRequired[float], Param(default=0.0)]
    sink_url: Annotated[NotRequired[str], Param(default=SINK)]
    planned_rate: NotRequired[float]  # added by define_jobs


@destination(name="dist_run_one_at_a_time", per_record=True, concurrency=1)
def one_at_a_time(record: Any, runtime_params: DistRunParams) -> Any:
    return _record_request(runtime_params)


@transformation(name="dist_run_take_a_while")
def take_a_while(records: Records, runtime_params: DistRunParams) -> Records:
    time.sleep(runtime_params.get("seconds", 0.0))
    return [{**r, "host": socket.gethostname()} for r in records]


class DistRunDedup(AbstractPipeline[DistRunParams]):
    name = "dist_run_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: DistRunParams) -> Any:
        yield job([{"id": i} for i in range(1, runtime_params.get("count", 5) + 1)])

    def define_transformations(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return one_at_a_time


class DistRunSlow(AbstractPipeline[DistRunParams]):
    name = "dist_run_slow"

    def define_jobs(self, runtime_params: DistRunParams) -> Any:
        runtime_params["planned_rate"] = 6000.0
        return [job([{"id": i}]) for i in range(1, runtime_params.get("jobs", 3) + 1)]

    def define_rate_limit(self, runtime_params: DistRunParams) -> float:
        return float(cast(Any, runtime_params)["planned_rate"])

    def define_transformations(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return [take_a_while]

    def define_destination(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return _per_record(runtime_params, params={"host": "{host}"})


class DistRunBrokenPlan(AbstractPipeline[DistRunParams]):
    name = "dist_run_broken_plan"

    def define_jobs(self, runtime_params: DistRunParams) -> Any:
        for i in range(1001):
            yield job([{"id": i}])
        raise RuntimeError("the source broke")

    def define_transformations(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return _per_record(runtime_params)


class DistRunOddText(AbstractPipeline[DistRunParams]):
    name = "dist_run_odd_text"

    def define_jobs(self, runtime_params: DistRunParams) -> Any:
        yield job([{"id": 1}])
        yield job([{"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        if records[0]["id"] == 1:
            raise SkipJob("cut emoji \ud83d and \x00")
        raise ValueError("cut emoji \ud83d and \x00")

    def define_destination(self, records: List[Any], runtime_params: DistRunParams) -> Any:
        return _per_record(runtime_params)
