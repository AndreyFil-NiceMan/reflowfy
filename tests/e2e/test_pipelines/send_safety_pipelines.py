"""E2E pipelines for ``tests/e2e/test_send_safety.py``: a send that must not lose, repeat
or misplace records.

``e2e_safety_api`` sends ``size`` records of one job, one request each, to the mock
server's ``PUT /safety/{run}/out/{id}`` (``tests/e2e/destinations/mock_api_server.py``),
which stores the item, sets a cookie and answers as told. ``scenario``:

- ``ok``, ``cut``, ``trickle``: the 200's body is whole, cut off, or never ends
  (``timeout=1``: the request is given up after 5 s);
- ``one_off_errors``: the first request of eight records answers 503 with
  ``Retry-After: 0`` (3 attempts, 0.5 s between them at least);
- ``host``: the URL's host is a ``{host}`` placeholder, the health check on;
- ``not_json``, ``dots``, ``none``: the last record holds a ``set``, or its id is ``..`` or
  None.

``e2e_safety_kafka`` writes four records to topic ``e2e-send-safety`` with
``key="{customer}"``, two of them with no customer.
"""

import os
from typing import Any, List

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Record,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    api_destination,
    job,
    kafka_destination,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import MOCK_BASE
from tests.e2e.test_pipelines.each_record import each_record

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "e2e-send-safety"
FAIL_ONCE = ",".join(str(i) for i in range(0, 40, 5))


class SafetyParams(RuntimeParams, total=False):
    run: Required[str]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]
    size: Annotated[NotRequired[int], Param("Records in the job", default=5)]


@transformation("e2e_safety_spoil_last")
def e2e_safety_spoil_last(records: Records, runtime_params: SafetyParams) -> Records:
    """The last record made unsendable (after the fetch, so JSON never carried it)."""
    bad = {
        "not_json": {"tags": {"a set"}},
        "dots": {"id": ".."},
        "none": {"id": None},
    }.get(runtime_params.get("scenario", "ok"))
    return records if bad is None else [*records[:-1], {**records[-1], **bad}]


class E2ESafetyApi(AbstractPipeline[SafetyParams]):
    name = "e2e_safety_api"

    def define_jobs(self, runtime_params: SafetyParams) -> Any:
        host = httpx.URL(MOCK_BASE).host
        yield job([{"id": i, "host": host} for i in range(runtime_params.get("size", 5))])

    def define_transformations(
        self, records: Records, runtime_params: SafetyParams
    ) -> Transformations:
        return [e2e_safety_spoil_last]

    def define_destination(self, records: Records, runtime_params: SafetyParams) -> BaseDestination:
        scenario = runtime_params.get("scenario", "ok")
        base = httpx.URL(MOCK_BASE)
        origin = f"http://{{host}}:{base.port}" if scenario == "host" else MOCK_BASE
        options = {
            "cut": {"answer": "cut"},
            "trickle": {"answer": "trickle"},
            "one_off_errors": {"fail_once": FAIL_ONCE},
        }
        return each_record(
            api_destination(
                url=f"{origin}/safety/{runtime_params['run']}/out/{{id}}",
                method="PUT",
                params=options.get(scenario),
                timeout=1 if scenario == "trickle" else 30,
                retry_config=RetryConfig(max_attempts=3, min_wait_seconds=0.5, max_wait_seconds=2),
            )
        )


class E2ESafetyKafka(AbstractPipeline[SafetyParams]):
    name = "e2e_safety_kafka"

    def define_jobs(self, runtime_params: SafetyParams) -> Any:
        records: List[Record] = [
            {"id": i, "run": runtime_params["run"], "customer": customer}
            for i, customer in enumerate(["ann", None, "None", None])
        ]
        yield job(records)

    def define_transformations(
        self, records: Records, runtime_params: SafetyParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: SafetyParams) -> BaseDestination:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, topic=TOPIC, key="{customer}"
        )
