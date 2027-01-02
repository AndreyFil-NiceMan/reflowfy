"""Pipelines for the run-lifecycle fixes (``tests/e2e/test_run_lifecycle.py``).

They send to the mock HTTP server's ``/gaps/{run}/{id}``, one key per record.

- ``e2e_run_dedup``: one job of ``count`` records sent one at a time, no retry, with
  content dedup; the mock refuses the first request for the record ``refuse_once``.
- ``e2e_run_fan_out``: the same records to a list: Kafka (record 1 is larger than its default
  ``max_request_size``), a webhook told once a job, then as ``e2e_run_dedup``.
- ``e2e_run_no_body``: two records, and an ``api_destination`` without ``body=``.
- ``e2e_run_slow``: ``jobs`` jobs of one record, each taking ``seconds``.
  ``define_rate_limit`` reads a key only ``define_jobs`` adds, which the stored params do
  not hold.
- ``e2e_run_slow_plan_end``: ``jobs`` jobs; ``define_jobs`` tells the mock (``planned``) after
  the last one and ends ``seconds`` later.
- ``e2e_run_broken_plan``: ``define_jobs`` raises after 1001 jobs (one saved batch and one).
- ``e2e_run_odd_text``: one job dropped and one failed, each with a reason holding a lone
  surrogate and a NUL, which Postgres cannot store.
"""

import os
import time
from typing import Any, List, Literal, cast

import httpx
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
    kafka_destination,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_url
from tests.e2e.test_pipelines.each_record import each_record


def _record_request(run_params: Any, **options: Any) -> Any:
    return api_destination(
        url=gap_url(run_params["run"], "{id}"),
        retry_config=RetryConfig(max_attempts=1),
        **options,
    )


def _per_record(run_params: Any, **options: Any) -> Any:
    return each_record(_record_request(run_params, **options))


class E2eRunParams(RuntimeParams, total=False):
    run: Required[str]
    count: Annotated[NotRequired[int], Param(default=5)]
    jobs: Annotated[NotRequired[int], Param(default=3)]
    seconds: Annotated[NotRequired[float], Param(default=0.0)]
    refuse_once: Annotated[NotRequired[int], Param(default=0)]
    method: Annotated[NotRequired[Literal["PUT", "GET"]], Param(default="PUT")]
    planned_rate: NotRequired[float]  # added by define_jobs


@destination(name="e2e_run_one_at_a_time", per_record=True, concurrency=1)
def one_at_a_time(record: Any, runtime_params: E2eRunParams) -> Any:
    return _record_request(runtime_params, params={"fail_first": "{fail_first}"})


@transformation(name="e2e_run_take_a_while")
def take_a_while(records: Records, runtime_params: E2eRunParams) -> Records:
    time.sleep(runtime_params.get("seconds", 0.0))
    return records


@transformation(name="e2e_run_with_message", per_record=True)
def with_message(record: Any, runtime_params: E2eRunParams) -> Any:
    size = 1_500_000 if record["id"] == 1 else 1
    message = {"run": runtime_params["run"], "id": record["id"], "text": "x" * size}
    return {**record, "message": message}


class E2eRunDedup(AbstractPipeline[E2eRunParams]):
    name = "e2e_run_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: E2eRunParams) -> Any:
        refused = runtime_params.get("refuse_once", 0)
        ids = range(1, runtime_params.get("count", 5) + 1)
        yield job([{"id": i, "fail_first": int(i == refused)} for i in ids])

    def define_transformations(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return one_at_a_time


class E2eRunFanOut(E2eRunDedup):
    name = "e2e_run_fan_out"

    def define_transformations(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return [with_message]

    def define_destination(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        # In this order, one after the other: one_at_a_time's concurrency is the list's.
        return [
            kafka_destination(
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9095"),
                topic="e2e-run-lifecycle",
                value_field="message",
                max_request_size=4_000_000,
            ),
            api_destination(url=gap_url(runtime_params["run"], "told"), body={"told": True}),
            one_at_a_time,
        ]


class E2eRunNoBody(AbstractPipeline[E2eRunParams]):
    name = "e2e_run_no_body"

    def define_jobs(self, runtime_params: E2eRunParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        # The mock's other name: the warning is once per host, and others use the usual one.
        url = gap_url(runtime_params["run"], "trigger").replace("reflofy-e2e-mock", "e2e-mock")
        return api_destination(url=url, method=runtime_params.get("method", "PUT"))


class E2eRunSlow(AbstractPipeline[E2eRunParams]):
    name = "e2e_run_slow"

    def define_jobs(self, runtime_params: E2eRunParams) -> Any:
        runtime_params["planned_rate"] = 6000.0
        return [job([{"id": i}]) for i in range(1, runtime_params.get("jobs", 3) + 1)]

    def define_rate_limit(self, runtime_params: E2eRunParams) -> float:
        return float(cast(Any, runtime_params)["planned_rate"])

    def define_transformations(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return [take_a_while]

    def define_destination(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return _per_record(runtime_params)


class E2eRunSlowPlanEnd(E2eRunSlow):
    name = "e2e_run_slow_plan_end"

    def define_jobs(self, runtime_params: E2eRunParams) -> Any:
        for i in range(1, runtime_params.get("jobs", 3) + 1):
            yield job([{"id": i}])
        httpx.post(gap_url(runtime_params["run"], "planned"), json={}, timeout=10)
        time.sleep(runtime_params.get("seconds", 0.0))

    def define_rate_limit(self, runtime_params: E2eRunParams) -> float:
        return 6000.0


class E2eRunBrokenPlan(AbstractPipeline[E2eRunParams]):
    name = "e2e_run_broken_plan"

    def define_jobs(self, runtime_params: E2eRunParams) -> Any:
        for i in range(1001):
            yield job([{"id": i}])
        raise RuntimeError("the source broke")

    def define_transformations(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return _per_record(runtime_params)


class E2eRunOddText(AbstractPipeline[E2eRunParams]):
    name = "e2e_run_odd_text"

    def define_jobs(self, runtime_params: E2eRunParams) -> Any:
        yield job([{"id": 1}])
        yield job([{"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        if records[0]["id"] == 1:
            raise SkipJob("cut emoji \ud83d and \x00")
        raise ValueError("cut emoji \ud83d and \x00")

    def define_destination(self, records: List[Any], runtime_params: E2eRunParams) -> Any:
        return _per_record(runtime_params)
