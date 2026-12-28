"""A push pipeline whose jobs end each way, for ``tests/e2e/test_analytics_history.py``.

Two records a job. A job holding a record with ``"fail": true`` fails (``KeyError`` from
its step: not retried), one with ``"skip": true`` is dropped by ``SkipJob``, the others
complete through two steps to the console; ``"seconds": n`` keeps a job running that long.
The history in ClickHouse is compared with
the job rows in Postgres.
"""

import time
from typing import Any, Dict, Iterable

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Destinations,
    Param,
    PushPipeline,
    Records,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    Transformations,
    job,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console
from tests.e2e.test_pipelines.framework_gaps_pipelines import NO_RETRY, gap_destination


@transformation("e2e_history_check")
def e2e_history_check(records: Records, runtime_params: Dict[str, Any]) -> Records:
    for record in records:
        if record.get("skip"):
            raise SkipJob("asked to skip")
        if record.get("fail"):
            raise KeyError("missing_field")
        time.sleep(record.get("seconds", 0))
    return records


@transformation("e2e_history_stamp")
def e2e_history_stamp(records: Records, runtime_params: Dict[str, Any]) -> Records:
    return [{**record, "stamped": True} for record in records]


class E2EAnalyticsHistory(PushPipeline[RuntimeParams]):
    name = "e2e_analytics_history"
    records_per_job = 2

    def define_transformations(self, records: Any, runtime_params: Any) -> Transformations:
        return [e2e_history_check(), e2e_history_stamp()]

    def define_destination(self, records: Any, runtime_params: Any) -> Destinations:
        return e2e_console(max_records_display=1)


@transformation("e2e_history_price", per_record=True)
def e2e_history_price(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Dict[str, Any]:
    if record.get("drop"):
        raise SkipRecord("no price")
    return record


@transformation("e2e_history_wide", per_record=True, concurrency=100_000)
async def e2e_history_wide(
    record: Dict[str, Any], runtime_params: Dict[str, Any]
) -> Dict[str, Any]:
    return record


class E2EAnalyticsWide(PushPipeline[RuntimeParams]):
    """A step whose concurrency its history column (``UInt16``) cannot hold."""

    name = "e2e_analytics_wide"
    records_per_job = 2

    def define_transformations(self, records: Any, runtime_params: Any) -> Transformations:
        return [e2e_history_wide()]

    def define_destination(self, records: Any, runtime_params: Any) -> Destinations:
        return e2e_console(max_records_display=1)


class E2EAnalyticsApi(PushPipeline[RuntimeParams]):
    """The same jobs under a name of its own, so ``tests/e2e/test_analytics_api.py`` reads
    this pipeline's history and no other test's. A record with ``"drop": true`` is skipped
    by a per-record step (``SkipRecord``)."""

    name = "e2e_analytics_api"
    records_per_job = 2

    def define_transformations(self, records: Any, runtime_params: Any) -> Transformations:
        return [e2e_history_check(), e2e_history_price(), e2e_history_stamp()]

    def define_destination(self, records: Any, runtime_params: Any) -> Destinations:
        return e2e_console(max_records_display=1)


class TwoErrorsParams(RuntimeParams, total=False):
    run: Required[str]


class E2EAnalyticsTwoErrors(AbstractPipeline[TwoErrorsParams]):
    """A job that fails with one error type and, retried, with another: the mock answers the
    first request with a 503 and the next with a 404."""

    name = "e2e_analytics_two_errors"

    def define_jobs(self, runtime_params: TwoErrorsParams) -> Iterable[Any]:
        yield job([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Transformations:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Destinations:
        return gap_destination(
            runtime_params["run"], "two", status=404, fail_first=1, retry_config=NO_RETRY
        )


class IdleParams(RuntimeParams, total=False):
    wait_seconds: Annotated[NotRequired[float], Param(default=0.0)]


class E2EAnalyticsIdle(AbstractPipeline[IdleParams]):
    """Runs that plan no job (``no_data``): in the history its pipeline has runs and no job
    durations, so its percentiles are null. A run starts once ``define_jobs`` has answered, so
    with ``wait_seconds`` it waits that long and then ends at once."""

    name = "e2e_analytics_idle"

    def define_jobs(self, runtime_params: IdleParams) -> Iterable[Any]:
        time.sleep(runtime_params.get("wait_seconds", 0.0))
        return ()

    def define_transformations(self, records: Any, runtime_params: Any) -> Transformations:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Destinations:
        return e2e_console(max_records_display=1)
