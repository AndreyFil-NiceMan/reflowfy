"""Pipelines for the analytics history tests (``test_analytics_history.py``).

dist_analytics  a PushPipeline: ``records_per_job`` records per job, each delivered to the
                sink channel ``run`` (one request per job). A record with ``"fail": true``
                fails its job (``KeyError``, never retried), so a run has one outcome of each
                kind the history keeps apart. ``"seconds": n`` keeps a job running that long.

dist_analytics_wide  the same with a second step, whose concurrency is more than its
                history column holds.

dist_analytics_two_errors  the same under a name of its own: with ``"other_error_after": t``
                a job retried after ``t`` fails with another error type.

dist_analytics_idle  plans no job, so its runs end ``no_data``: a pipeline with runs and no
                job durations in the history.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import time
from typing import Any, Dict, Iterable

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    PushPipeline,
    Records,
    RuntimeParams,
    Transformations,
)
from reflowfy.destinations.api import api_destination
from reflowfy.transformations.decorators import transformation

SINK = "http://e2e-sink:8080"


class DistAnalyticsParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


@transformation("dist_analytics_check")
def dist_analytics_check(records: Records, runtime_params: DistAnalyticsParams) -> Records:
    for record in records:
        if time.time() > record.get("other_error_after", float("inf")):
            raise RuntimeError("failed with another error")
        if record.get("fail"):
            raise KeyError("a record that fails its job")
        time.sleep(record.get("seconds", 0))
    return records


@transformation("dist_analytics_wide_step", per_record=True, concurrency=100_000)
async def dist_analytics_wide_step(
    record: Dict[str, Any], runtime_params: DistAnalyticsParams
) -> Dict[str, Any]:
    return record


class DistAnalytics(PushPipeline[DistAnalyticsParams]):
    name = "dist_analytics"
    description = "Distributed E2E: run history copied to ClickHouse"
    records_per_job = 2

    def define_transformations(
        self, records: Records, runtime_params: DistAnalyticsParams
    ) -> Transformations:
        return [dist_analytics_check()]

    def define_destination(
        self, records: Records, runtime_params: DistAnalyticsParams
    ) -> BaseDestination:
        body: Dict[str, Any] = {"records": [{"id": r["id"]} for r in records]}
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}"
        return api_destination(url=url, body=body)


class DistAnalyticsTwoErrors(DistAnalytics):
    name = "dist_analytics_two_errors"
    description = "Distributed E2E: a job that fails with one error type, then another"


class DistAnalyticsWide(DistAnalytics):
    name = "dist_analytics_wide"
    description = "Distributed E2E: a number its history column cannot hold"

    def define_transformations(
        self, records: Records, runtime_params: DistAnalyticsParams
    ) -> Transformations:
        return [dist_analytics_check(), dist_analytics_wide_step()]


class DistAnalyticsIdle(AbstractPipeline[RuntimeParams]):
    name = "dist_analytics_idle"
    description = "Distributed E2E: runs with no job, for the history's empty aggregates"

    def define_jobs(self, runtime_params: RuntimeParams) -> Iterable[Any]:
        return ()

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return api_destination(url=f"{SINK}/ingest/unused", body={})
