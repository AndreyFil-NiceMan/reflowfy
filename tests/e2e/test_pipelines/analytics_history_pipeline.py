"""A push pipeline whose jobs end each way, for ``tests/e2e/test_analytics_history.py``.

Two records a job. A job holding a record with ``"fail": true`` fails (``KeyError`` from
its step: not retried), one with ``"skip": true`` is dropped by ``SkipJob``, the others
complete through two steps to the console. The history in ClickHouse is compared with
the job rows in Postgres.
"""

from typing import Any, Dict

from reflowfy import (
    Destinations,
    PushPipeline,
    Records,
    RuntimeParams,
    SkipJob,
    Transformations,
    transformation,
)
from tests.e2e.test_pipelines.destinations import e2e_console


@transformation("e2e_history_check")
def e2e_history_check(records: Records, runtime_params: Dict[str, Any]) -> Records:
    for record in records:
        if record.get("skip"):
            raise SkipJob("asked to skip")
        if record.get("fail"):
            raise KeyError("missing_field")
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
