"""
record_rate_limit: records sent per minute, applied by the worker as it sends.

Generated records go to the destination ``dest`` names, at ``record_rate_limit`` (600 a
minute, 10 a second, unless ``/run`` overrides it):

- ``api``: ``api_destination(per_record=True)``, one ``PUT /items/<run>/<id>`` per record to
  the mock webhook server, which stamps when each arrived (one token per request);
- ``kafka``: the ``e2e-kafka-concurrency`` topic, each record stamped with ``run`` (sent in
  slices of about a second's worth);
- ``console``: ``console_destination`` (sliced too; nothing to check but completion);
- ``custom``: a destination of the user's own (one token per record, then one send);
- ``batch_api``: a batch ``api_destination``, which cannot follow a record limit and fails
  the job;
- ``fan_out``: every record to ``PUT /items/<run>/<id>`` and ``PUT /items/<run>-b/<id>`` (two
  tokens a record).

``grow`` (bytes) makes every record that much larger in a per-record transformation: an id
in, a large record out.
"""

import os
from typing import Any, Dict, List, Optional

import httpx
from typing_extensions import Annotated, Literal, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Destinations,
    Param,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    transformation,
)
from reflowfy.destinations.api import api_destination
from reflowfy.destinations.console import console_destination
from reflowfy.destinations.kafka import kafka_destination
from tests.e2e.test_pipelines.sources import e2e_mock

MOCK_BASE_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook").removesuffix("/webhook")
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",  # Docker-internal PLAINTEXT (set by run script)
    os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095"),
)
TOPIC = os.getenv("E2E_KAFKA_CONCURRENCY_TOPIC", "e2e-kafka-concurrency")
TOKEN = "test-webhook-token"


class RecordRateParams(RuntimeParams, total=False):
    """Parameters for :class:`E2ERecordRatePipeline`."""

    run: Annotated[Required[str], Param("Key the records are filed / stamped under")]
    count: Annotated[NotRequired[int], Param("Records to generate", default=30)]
    batch_size: Annotated[NotRequired[int], Param("Records per job", default=10)]
    dest: Annotated[
        NotRequired[Literal["api", "kafka", "console", "custom", "batch_api", "fan_out"]],
        Param("Where the records go", default="api"),
    ]
    grow: Annotated[NotRequired[int], Param("Bytes a transformation adds a record", default=0)]


@transformation("record_rate_shape")
def record_rate_shape(records: Records, runtime_params: RecordRateParams) -> Records:
    # The mock source wraps every item as {"data": item}.
    return [{"id": r["data"]["id"], "run": runtime_params["run"]} for r in records]


@transformation("record_rate_grow", per_record=True)
def record_rate_grow(record: Record, runtime_params: RecordRateParams) -> Record:
    return {
        "id": record["data"]["id"],
        "run": runtime_params["run"],
        "body": "x" * runtime_params.get("grow", 0),
    }


class ItemsOneByOne(BaseDestination):
    """A destination of the user's own: the default pacing, a token per record, then send."""

    def __init__(self, run: str) -> None:
        super().__init__({"run": run})

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        headers = {"Authorization": f"Bearer {TOKEN}"}
        async with httpx.AsyncClient(headers=headers, timeout=10.0) as client:
            for record in records:
                url = f"{MOCK_BASE_URL}/items/{self.config['run']}/{record['id']}"
                (await client.put(url, json=record)).raise_for_status()

    async def health_check(self) -> bool:
        return True


def _items(run: str) -> BaseDestination:
    """One ``PUT /items/<run>/<id>`` per record to the mock webhook server."""
    return api_destination(
        url=f"{MOCK_BASE_URL}/items/{run}/{{id}}",
        method="PUT",
        auth_type="bearer",
        auth_token=TOKEN,
        per_record=True,
    )


class E2ERecordRatePipeline(AbstractPipeline[RecordRateParams]):
    """E2E pipeline for ``record_rate_limit`` (records per minute)."""

    name = "e2e_record_rate_test"
    record_rate_limit = 600  # records per minute: 10 a second

    def define_source(self, runtime_params: RecordRateParams):
        return e2e_mock(
            count=runtime_params.get("count", 30),
            batch_size=runtime_params.get("batch_size", 10),
        )

    def define_transformations(
        self, records: Records, runtime_params: RecordRateParams
    ) -> Transformations:
        return [record_rate_grow if runtime_params.get("grow") else record_rate_shape]

    def define_destination(
        self, records: Records, runtime_params: RecordRateParams
    ) -> Destinations:
        run = runtime_params["run"]
        dest = runtime_params.get("dest", "api")
        if dest == "kafka":
            return kafka_destination(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, topic=TOPIC)
        if dest == "console":
            return console_destination(max_records_display=1)
        if dest == "custom":
            return ItemsOneByOne(run)
        if dest == "fan_out":
            return [_items(run), _items(f"{run}-b")]
        return api_destination(
            url=(
                f"{MOCK_BASE_URL}/items/{run}/{{id}}"
                if dest == "api"
                else f"{MOCK_BASE_URL}/webhook"
            ),
            method="PUT" if dest == "api" else "POST",
            auth_type="bearer",
            auth_token=TOKEN,
            per_record=dest == "api",
            body=None if dest == "api" else {"records": records},
        )
