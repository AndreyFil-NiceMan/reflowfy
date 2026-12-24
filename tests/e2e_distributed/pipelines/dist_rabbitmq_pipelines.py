"""Distributed E2E pipeline for ``rabbitmq_destination``.

``run`` names the queue, which the test declares; records are generated (``id = 1..total``).

    dist_rabbitmq         records to one queue, from every worker at once
    dist_rabbitmq_dedup   every record to two queues named by functions, once each
"""

import os
from typing import Callable

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Record,
    Records,
    RetryConfig,
    RuntimeParams,
    chunk,
    rabbitmq_destination,
)

RABBITMQ_URL = os.getenv("E2E_RABBITMQ_INTERNAL_URL", "amqp://reflofy-e2e-rabbitmq:5672/")


class RabbitMQParams(RuntimeParams, total=False):
    run: Required[str]
    total: Annotated[NotRequired[int], Param("Records", default=600)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=50)]
    attempts: Annotated[NotRequired[int], Param("Attempts of a send", default=1)]


class DistRabbitMQPipeline(AbstractPipeline[RabbitMQParams]):
    name = "dist_rabbitmq"

    def define_jobs(self, params: RabbitMQParams):
        records = [{"id": i} for i in range(1, params.get("total", 600) + 1)]
        return chunk(records, size=params.get("per_job", 50))

    def define_transformations(self, records: Records, runtime_params: RabbitMQParams):
        return []

    def define_destination(self, records: Records, runtime_params: RabbitMQParams):
        return rabbitmq_destination(
            url=RABBITMQ_URL,
            username="reflowfy",
            password="e2e",
            queue=runtime_params["run"],
            retry_config=RetryConfig(
                max_attempts=runtime_params.get("attempts", 1),
                min_wait_seconds=0.2,
                max_wait_seconds=0.5,
            ),
        )


def _to_queue(name: str) -> Callable[[Record], str]:
    return lambda record: name


class DistRabbitMQDedupPipeline(DistRabbitMQPipeline):
    name = "dist_rabbitmq_dedup"
    enable_duplicate_records = False

    def define_destination(self, records: Records, runtime_params: RabbitMQParams):
        return [
            rabbitmq_destination(
                url=RABBITMQ_URL,
                username="reflowfy",
                password="e2e",
                exchange="",
                routing_key=_to_queue(f"{runtime_params['run']}-{name}"),
            )
            for name in ("a", "b")
        ]
