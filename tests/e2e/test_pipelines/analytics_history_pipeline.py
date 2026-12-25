"""A push pipeline whose jobs end each way, for ``tests/e2e/test_analytics_history.py``.

Two records a job. A job holding a record with ``"fail": true`` fails (``KeyError`` from
its step: not retried), one with ``"skip": true`` is dropped by ``SkipJob``, the others
complete through two steps to the console; ``"seconds": n`` keeps a job running that long,
``"other_error_after": t`` fails it with a ``RuntimeError`` instead once the time is past ``t``.
The history in ClickHouse is compared with
the job rows in Postgres.
"""

import time
from typing import Any, Dict, Iterable

from reflowfy import (
    AbstractPipeline,
    Destinations,
    PushPipeline,
    Records,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    Transformations,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console


@transformation("e2e_history_check")
def e2e_history_check(records: Records, runtime_params: Dict[str, Any]) -> Records:
    for record in records:
        if record.get("skip"):
            raise SkipJob("asked to skip")
        if time.time() > record.get("other_error_after", float("inf")):
            raise RuntimeError("failed with another error")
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


class E2EAnalyticsTwoErrors(E2EAnalyticsApi):
    """A job that fails with one error type and, retried, with another."""

    name = "e2e_analytics_two_errors"


class E2EAnalyticsIdle(AbstractPipeline[RuntimeParams]):
    """Runs that plan no job (``no_data``): in the history its pipeline has runs and no job
    durations, so its percentiles are null."""

    name = "e2e_analytics_idle"

    def define_jobs(self, runtime_params: RuntimeParams) -> Iterable[Any]:
        return ()

    def define_transformations(self, records: Any, runtime_params: Any) -> Transformations:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Destinations:
        return e2e_console(max_records_display=1)
