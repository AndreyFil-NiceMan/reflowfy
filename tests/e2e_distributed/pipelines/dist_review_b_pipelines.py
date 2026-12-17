"""Pipelines for ``test_review_fixes_b.py``: user-testing fixes checked over Kafka and real
workers, and through ``reflowfy test`` / ``reflowfy.testing`` in a project that holds this
file next to the deployment.

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the caller sees it (the workers' view by default).

    dist_rvb_skips        two jobs: ids 1-4 (id 3 raises ``SkipRecord`` with
                          ``extra={"rvb_order_id": 3}``) and ids 5-6 (id 5 raises ``SkipJob``
                          with ``extra={"rvb_batch": "rvb-b2"}``); 1, 2 and 4 reach ``<run>``
    dist_rvb_lookup_users one job of ids 1 and 2, each looked up at the sink's users API
                          (``/api/<run>/users/<id>``) by ``dist_rvb_lookup``
    dist_rvb_to_kafka     one record to the Kafka topic ``dist-rvb`` at ``bootstrap`` (else
                          ``KAFKA_BOOTSTRAP_SERVERS``)
    dist_rvb_fixture      ids 1 and 2, looked up at the users API with an ``api_key`` query
                          value, then sent to ``/ingest/<run>?apikey=…`` with a ``Cookie``
                          header; declares an ``api_token`` parameter
    dist_rvb_push         a PushPipeline (two records per job): id 7 raises ``SkipRecord``
                          ("rvb seven"), id 99 a ``ValueError``; the rest reach ``<run>``

The credential-looking values here are fixed canaries a test looks for in a saved fixture.
Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import os
from typing import Any, Dict, List

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    api_destination,
    job,
    kafka_destination,
    transformation,
)

SINK = "http://e2e-sink:8080"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)
#: Canaries: a saved fixture must hold none of them.
QUERY_KEY = "RVB-QUERY-CANARY"
URL_KEY = "RVB-APIKEY-CANARY"
COOKIE = "sid=RVB-COOKIE-CANARY"


class RvbParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("The sink as the caller sees it", default=SINK)]


def _sink(params: Any) -> str:
    return str(params.get("sink_url") or SINK)


def _ingest(params: Any, records: List[Any], query: str = "", **options: Any) -> Any:
    """One POST of the job's ids to the sink's ``/ingest/<run>``."""
    return api_destination(
        url=f"{_sink(params)}/ingest/{params['run']}{query}",
        body={"records": [{"id": r["id"]} for r in records]},
        retry_config=QUICK_RETRY,
        **options,
    )


# --------------------------------------------------------------------------------
# SkipRecord / SkipJob with extra=
# --------------------------------------------------------------------------------


@transformation("dist_rvb_skip_with_extra", per_record=True)
def dist_rvb_skip_with_extra(record: Dict[str, Any], runtime_params: RvbParams) -> Dict[str, Any]:
    if record.get("drop_job"):
        raise SkipJob("rvb job dropped", extra={"rvb_batch": "rvb-b2"})
    if record["id"] == 3:
        raise SkipRecord("rvb record skipped", extra={"rvb_order_id": 3})
    return record


class DistRvbSkips(AbstractPipeline[RvbParams]):
    name = "dist_rvb_skips"

    def define_jobs(self, runtime_params: RvbParams) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4}])
        yield job([{"id": 5, "drop_job": True}, {"id": 6}])

    def define_transformations(self, records: List[Any], runtime_params: RvbParams) -> Any:
        return [dist_rvb_skip_with_extra]

    def define_destination(self, records: List[Any], runtime_params: RvbParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# A step that calls out, and a Kafka destination
# --------------------------------------------------------------------------------


@transformation("dist_rvb_lookup")
def dist_rvb_lookup(records: List[Dict[str, Any]], runtime_params: RvbParams) -> List[Any]:
    with httpx.Client(timeout=10) as client:
        for record in records:
            url = f"{_sink(runtime_params)}/api/{runtime_params['run']}/users/{record['id']}"
            record["name"] = client.get(url).json().get("name")
    return records


class DistRvbLookupUsers(AbstractPipeline[RvbParams]):
    name = "dist_rvb_lookup_users"

    def define_jobs(self, runtime_params: RvbParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RvbParams) -> Any:
        return [dist_rvb_lookup]

    def define_destination(self, records: List[Any], runtime_params: RvbParams) -> Any:
        return _ingest(runtime_params, records)


class RvbKafkaParams(RvbParams, total=False):
    bootstrap: Annotated[NotRequired[str], Param("Kafka bootstrap servers", default="")]


class DistRvbToKafka(AbstractPipeline[RvbKafkaParams]):
    name = "dist_rvb_to_kafka"

    def define_jobs(self, runtime_params: RvbKafkaParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvbKafkaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvbKafkaParams) -> Any:
        servers = runtime_params.get("bootstrap") or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        return kafka_destination(topic="dist-rvb", bootstrap_servers=servers)


# --------------------------------------------------------------------------------
# A fixture that must keep its credentials out of the file
# --------------------------------------------------------------------------------


class RvbFixtureParams(RvbParams, total=False):
    api_token: NotRequired[str]


@transformation("dist_rvb_keyed_lookup")
def dist_rvb_keyed_lookup(records: List[Dict[str, Any]], runtime_params: RvbParams) -> List[Any]:
    with httpx.Client(timeout=10) as client:
        for record in records:
            response = client.get(
                f"{_sink(runtime_params)}/api/{runtime_params['run']}/users/{record['id']}",
                params={"api_key": QUERY_KEY},
            )
            record["name"] = response.json().get("name")
    return records


class DistRvbFixture(AbstractPipeline[RvbFixtureParams]):
    name = "dist_rvb_fixture"

    def define_jobs(self, runtime_params: RvbFixtureParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RvbFixtureParams) -> Any:
        return [dist_rvb_keyed_lookup]

    def define_destination(self, records: List[Any], runtime_params: RvbFixtureParams) -> Any:
        return _ingest(
            runtime_params,
            records,
            query=f"?apikey={URL_KEY}",
            headers={"Cookie": COOKIE, "X-Rvb": "ok"},
        )


# --------------------------------------------------------------------------------
# A PushPipeline for reflowfy.testing's input checks
# --------------------------------------------------------------------------------


@transformation("dist_rvb_check", per_record=True)
def dist_rvb_check(record: Dict[str, Any], runtime_params: RvbParams) -> Dict[str, Any]:
    if record.get("id") == 99:
        raise ValueError("rvb record 99 is broken")
    if record.get("id") == 7:
        raise SkipRecord("rvb seven")
    return record


class DistRvbPush(PushPipeline[RvbParams]):
    name = "dist_rvb_push"
    records_per_job = 2

    def define_transformations(self, records: List[Any], runtime_params: RvbParams) -> Any:
        return [dist_rvb_check]

    def define_destination(self, records: List[Any], runtime_params: RvbParams) -> Any:
        return _ingest(runtime_params, records)
