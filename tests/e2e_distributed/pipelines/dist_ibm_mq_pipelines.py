"""The pipeline of ``test_ibm_mq_destination.py``: jobs of several workers to one queue.

    dist_ibm_mq     ``jobs`` jobs of ``size`` records, ids counted across jobs, each record
                    one message on ``queue`` with the properties ``run`` and ``record_id``

The queue manager is the one of ``docker-compose.e2e-infra.yml``; its queues are defined in
``tests/e2e/ibm_mq.mqsc``. Copy into a project with ``sync_pipelines.sh`` like the other
``dist_*.py`` files.
"""

import os
from typing import Any, Iterable, Tuple

from typing_extensions import Annotated, NotRequired, Required, override

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Record,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    ibm_mq_destination,
    job,
)

CONN_NAME = os.getenv("E2E_IBM_MQ_CONN_NAME", "reflofy-e2e-ibm-mq(1414)")


class DistIBMMQParams(RuntimeParams, total=False):
    run: Required[str]
    queue: Required[str]
    jobs: Annotated[NotRequired[int], Param("Jobs to plan", default=1)]
    size: Annotated[NotRequired[int], Param("Records per job", default=100)]


def _identity(record: Record, runtime_params: DistIBMMQParams) -> Tuple[str, int]:
    return record["run"], record["id"]


class DistIBMMQ(AbstractPipeline[DistIBMMQParams]):
    name = "dist_ibm_mq"
    enable_duplicate_records = False  # /retry-failed sends only what was not written
    dedup_key = staticmethod(_identity)

    @override
    def define_jobs(self, runtime_params: DistIBMMQParams) -> Iterable[Any]:
        size = runtime_params.get("size", 100)
        for n in range(runtime_params.get("jobs", 1)):
            yield job(
                [{"run": runtime_params["run"], "id": n * size + i, "job": n} for i in range(size)]
            )

    @override
    def define_transformations(
        self, records: Records, runtime_params: DistIBMMQParams
    ) -> Transformations:
        return []

    @override
    def define_destination(
        self, records: Records, runtime_params: DistIBMMQParams
    ) -> BaseDestination:
        return ibm_mq_destination(
            queue_manager="QM1",
            conn_name=CONN_NAME,
            channel="DEV.REFLOWFY.PLAIN",
            queue=runtime_params["queue"],
            username="app",
            password="passw0rd",
            properties={"run": "{run}", "record_id": "{id}"},
            retry_config=RetryConfig(max_attempts=1),
        )
