"""
RabbitMQ destination.

Generated records, each stamped with the test's ``run``, go to RabbitMQ in one of these
ways (``scenario``); the test declares the queue or exchange, named after the run:

- ``queue``: straight to the queue named in each record, with templated headers;
- ``exchange``: through an exchange, with a routing key and typed headers per record;
- ``missing``: to a queue that does not exist, so every job fails and none is retried.
"""

import os
from typing import Callable, Dict, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Destinations,
    Param,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    rabbitmq_destination,
    transformation,
)
from reflowfy.destinations.rabbitmq import RabbitMQHeaderValue
from tests.e2e.test_pipelines.sources import e2e_mock

RABBITMQ_URL = os.getenv("E2E_RABBITMQ_INTERNAL_URL", "amqp://reflofy-e2e-rabbitmq:5672/")


class RabbitMQParams(RuntimeParams, total=False):
    """Parameters for :class:`E2ERabbitMQPipeline`."""

    run: Annotated[Required[str], Param("Stamped on every record, and names the queue")]
    scenario: Annotated[
        NotRequired[Literal["queue", "exchange", "missing"]],
        Param("Where the records go", default="queue"),
    ]
    count: Annotated[NotRequired[int], Param("Records to generate", default=20)]
    batch_size: Annotated[NotRequired[int], Param("Records per job", default=10)]


@transformation("stamp_rabbitmq_run")
def stamp_rabbitmq_run(records: Records, runtime_params: RabbitMQParams) -> Records:
    # The mock source wraps every item as {"data": item}.
    return [
        {
            "run": runtime_params["run"],
            "data": {"id": r["data"]["id"], "run": runtime_params["run"]},
        }
        for r in records
    ]


def _routing_key(record: Record) -> str:
    return "orders.even" if record["data"]["id"] % 2 == 0 else "orders.odd"


def _headers(record: Record) -> Dict[str, RabbitMQHeaderValue]:
    return {"record-id": record["data"]["id"], "ratio": 0.5, "nullable": None}


class E2ERabbitMQPipeline(AbstractPipeline[RabbitMQParams]):
    """E2E pipeline for ``rabbitmq_destination``."""

    name = "e2e_rabbitmq_test"
    rate_limit = 6000  # jobs per minute

    def define_source(self, runtime_params: RabbitMQParams):
        return e2e_mock(
            count=runtime_params.get("count", 20),
            batch_size=runtime_params.get("batch_size", 10),
        )

    def define_transformations(
        self, records: Records, runtime_params: RabbitMQParams
    ) -> Transformations:
        return [stamp_rabbitmq_run()]

    def define_destination(self, records: Records, runtime_params: RabbitMQParams) -> Destinations:
        if runtime_params.get("scenario") == "exchange":
            return rabbitmq_destination(
                url=RABBITMQ_URL,
                username="reflowfy",
                password="e2e",
                exchange=runtime_params["run"],
                routing_key=_routing_key,
                headers=_headers,
            )
        return rabbitmq_destination(
            url=RABBITMQ_URL,
            username="reflowfy",
            password="e2e",
            queue="{run}",
            value_field="data",
            headers={"record-id": "{data.id}"},
        )


def _to_queue(name: str) -> Callable[[Record], str]:
    return lambda record: f"{record['run']}-{name}"


class E2ERabbitMQDedupPipeline(E2ERabbitMQPipeline):
    """Every record to two queues, named by two functions made in one place."""

    name = "e2e_rabbitmq_dedup_test"
    enable_duplicate_records = False

    def define_destination(self, records: Records, runtime_params: RabbitMQParams) -> Destinations:
        return [
            rabbitmq_destination(
                url=RABBITMQ_URL,
                username="reflowfy",
                password="e2e",
                exchange="",
                routing_key=_to_queue(name),
            )
            for name in ("a", "b")
        ]
