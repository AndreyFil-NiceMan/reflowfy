"""
Kafka destination: keys, values and headers per record, and the ways they fail.

``e2e_cov_c_kafka`` writes generated records, each stamped with the test's ``run``, to
topic ``cov_c_kafka``. ``scenario`` picks the destination:

- ``templates``: ``key="{data.region}-{id}"`` (a nested field), ``value_field="data"``,
  static headers with a nested placeholder, a comma-separated ``bootstrap_servers`` and
  two producer settings (one aiokafka takes, one it does not, which is ignored);
- ``functions``: a key function (str, bytes or None) and a headers function (a mapping
  or None);
- ``lag_ok`` / ``lag_high``: the consumer-lag health check under / over its threshold;
- the failures, each failing every job before anything is written (or, ``too_large``,
  at hand-over): ``key_type``, ``key_raises``, ``key_missing``, ``headers_not_mapping``,
  ``header_name``, ``header_value``, ``headers_raises``, ``not_json``, ``too_large``.
"""

import os
from typing import Any, Dict, List, Literal, Optional, Union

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
    chunk,
    kafka_destination,
    transformation,
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",  # Docker-internal PLAINTEXT (set by the run script)
    os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095"),
)
TOPIC = "cov_c_kafka"

Scenario = Literal[
    "templates",
    "functions",
    "lag_ok",
    "lag_high",
    "key_type",
    "key_raises",
    "key_missing",
    "headers_not_mapping",
    "header_name",
    "header_value",
    "headers_raises",
    "not_json",
    "too_large",
]


class CovCKafkaParams(RuntimeParams, total=False):
    """Parameters for :class:`E2ECovCKafkaPipeline`."""

    run: Annotated[Required[str], Param("Stamped on every record, so a test finds its own")]
    scenario: Annotated[NotRequired[Scenario], Param("What to exercise", default="templates")]
    count: Annotated[NotRequired[int], Param("Records to generate", default=6)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=3)]


@transformation("cov_c_kafka_shape")
def cov_c_kafka_shape(records: Records, runtime_params: CovCKafkaParams) -> Records:
    """Adds what a failure scenario needs: an unserializable value, or a big one."""
    scenario = runtime_params.get("scenario", "templates")
    if scenario == "not_json":
        return [{**r, "tags": {"a", "b"}} for r in records]
    if scenario == "too_large":
        return [{**r, "pad": "x" * 4096} for r in records]
    return records


def _key(record: Record) -> Union[str, bytes, None]:
    record_id: int = record["id"]
    if record_id % 3 == 0:
        return None
    if record_id % 3 == 1:
        return f"k{record_id}"
    return f"b{record_id}".encode()


def _headers(record: Record) -> Optional[Dict[str, Union[str, bytes, None]]]:
    if record["id"] % 2:
        return None
    return {"h": "v", "empty": None, "raw": b"\x01"}


def _bad_key(record: Record) -> Any:
    return 5


def _raises(record: Record) -> Any:
    raise LookupError("no key for this record")


def _not_mapping(record: Record) -> Any:
    return [("h", "v")]


def _bad_name(record: Record) -> Any:
    return {1: "v"}


def _bad_value(record: Record) -> Any:
    return {"h": 5}


_FAILING_KEYS: Dict[str, Any] = {
    "key_type": _bad_key,
    "key_raises": _raises,
    "key_missing": "{data.missing}",
}
_FAILING_HEADERS: Dict[str, Any] = {
    "headers_not_mapping": _not_mapping,
    "header_name": _bad_name,
    "header_value": _bad_value,
    "headers_raises": _raises,
}


class E2ECovCKafkaPipeline(AbstractPipeline[CovCKafkaParams]):
    """Generated records to ``cov_c_kafka`` with per-record keys, values and headers."""

    name = "e2e_cov_c_kafka"
    rate_limit = 6000

    def define_jobs(self, runtime_params: CovCKafkaParams) -> List[List[Record]]:
        run = runtime_params["run"]
        records: List[Record] = [
            {
                "id": i,
                "run": run,
                "data": {"id": i, "run": run, "region": "eu" if i % 2 else "us"},
            }
            for i in range(1, runtime_params.get("count", 6) + 1)
        ]
        return chunk(records, size=runtime_params.get("per_job", 3))

    def define_transformations(
        self, records: Records, runtime_params: CovCKafkaParams
    ) -> Transformations:
        return [cov_c_kafka_shape()]

    def define_destination(
        self, records: Records, runtime_params: CovCKafkaParams
    ) -> BaseDestination:
        scenario = runtime_params.get("scenario", "templates")
        once = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.1)
        if scenario == "templates":
            return kafka_destination(
                bootstrap_servers=f"{KAFKA_BOOTSTRAP_SERVERS},{KAFKA_BOOTSTRAP_SERVERS}",
                topic=TOPIC,
                key="{data.region}-{id}",
                value_field="data",
                headers={"region": "{data.region}", "static": "cov-c"},
                linger_ms=5,
                cov_c_not_a_producer_setting=1,
            )
        if scenario == "functions":
            return kafka_destination(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                topic=TOPIC,
                key=_key,
                headers=_headers,
            )
        if scenario in ("lag_ok", "lag_high"):
            return kafka_destination(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                topic=TOPIC,
                lag_health_check_enabled=True,
                consumer_group_id=f"cov-c-lag-{runtime_params['run']}",
                lag_threshold=10**9 if scenario == "lag_ok" else -1,
            )
        if scenario == "too_large":
            return kafka_destination(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                topic=TOPIC,
                retry_config=once,
                max_request_size=1024,
            )
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=TOPIC,
            retry_config=once,
            key=_FAILING_KEYS.get(scenario),
            headers=_FAILING_HEADERS.get(scenario),
        )
