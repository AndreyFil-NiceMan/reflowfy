"""
API destination in per-record mode.

Every record goes in its own ``PUT /items/<run>/<id>`` to the mock webhook server:
the record's ``id`` fills the URL placeholder, and the record (or only its ``payload``
with ``use_body_field``) is the body. A plain ``api_destination`` keeps up to 16
requests in flight per job (the default); ``concurrency`` instead wraps it in a
``@destination(per_record=True)`` with that limit, which is how a pipeline sets one. The mock
holds each request for ``delay_ms`` and counts how many of a job's requests were open
at once (the job is tagged by its first record id), so a test can check the cap.
"""

from reflowfy import destination
import os

from typing_extensions import Annotated, NotRequired, Required

from typing import Any, Dict

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Record,
    Records,
    RecordDestination,
    RuntimeParams,
    Transformations,
    transformation,
)
from reflowfy.destinations.api import api_destination
from tests.e2e.test_pipelines.sources import e2e_mock

MOCK_BASE_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook").removesuffix("/webhook")


class ApiPerRecordParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EApiPerRecordPipeline`."""

    run: Annotated[Required[str], Param("Key the mock server files this run's requests under")]
    count: Annotated[NotRequired[int], Param("Records to generate", default=40)]
    batch_size: Annotated[NotRequired[int], Param("Records per job", default=20)]
    concurrency: Annotated[
        NotRequired[int],
        Param(
            "Requests in flight per job via @destination(per_record=True) (0: the default, 16)",
            default=0,
        ),
    ]
    delay_ms: Annotated[NotRequired[int], Param("Mock holds each request this long", default=0)]
    fail_id: Annotated[NotRequired[str], Param("Mock answers 503 for this id", default="")]
    use_body_field: Annotated[
        NotRequired[bool], Param("Send only record['payload'] (body_field)", default=False)
    ]
    body: Annotated[
        NotRequired[str],
        Param(
            "'function': body= is a function of the record. 'value': one value for all. "
            "'params': query parameters from the record. 'same': a request built per record "
            "in a @destination, all with one url and body, one record twice. "
            "'per_job': a function without per_record, refused",
            default="",
        ),
    ]


@transformation("per_record_shape")
def per_record_shape(records: Records, runtime_params: ApiPerRecordParams) -> Records:
    """Unwrap the mock source's ``{"data": item}`` to id/name; with use_body_field nest
    them under ``payload`` beside a field that must NOT be sent."""
    flat = [{"id": r["data"]["id"], "name": r["data"]["first_name"]} for r in records]
    if runtime_params.get("use_body_field"):
        return [{"id": r["id"], "payload": r, "internal": "x"} for r in flat]
    if runtime_params.get("body") == "params":
        return [{**r, "query": {"job": "from-record"}} for r in flat]
    if runtime_params.get("body") == "same":
        return [*flat, flat[0]]
    return flat


def _only_the_name(record: Record) -> Record:
    return {"only": record["name"]}


BODIES: Dict[str, Any] = {
    "function": _only_the_name,
    "value": {"state": "done"},
    "per_job": _only_the_name,
}


def _items_destination(params: ApiPerRecordParams, job: str) -> BaseDestination:
    return api_destination(
        url=f"{MOCK_BASE_URL}/items/{params['run']}/{{id}}",
        method="PUT",
        auth_type="bearer",
        auth_token="test-webhook-token",
        per_record=params.get("body") != "per_job",
        body_field="payload" if params.get("use_body_field") else None,
        body=BODIES.get(params.get("body", "")),
        params_field="query" if params.get("body") == "params" else None,
        params={
            "delay_ms": str(params.get("delay_ms", 0)),
            "fail_id": params.get("fail_id", ""),
            "job": job,
        },
    )


def _routed(record: Record, runtime_params: ApiPerRecordParams, job: str = "") -> BaseDestination:
    # The same destination for every record: one group, so the limit is the job's.
    return _items_destination(runtime_params, job)


@destination("e2e_api_same_request", per_record=True)
def same_request(record: Record, runtime_params: ApiPerRecordParams) -> BaseDestination:
    return api_destination(
        url=f"{MOCK_BASE_URL}/items/{runtime_params['run']}/0",
        auth_type="bearer",
        auth_token="test-webhook-token",
        body={"same": True},
    )


# A @destination(per_record=True)'s limit is fixed where it is declared: one per value tested.
LIMITED: Dict[int, "type[RecordDestination]"] = {
    n: destination(f"e2e_api_per_record_c{n}", per_record=True, concurrency=n)(_routed)
    for n in (1, 4, 8, 10)
}


class E2EApiPerRecordPipeline(AbstractPipeline[ApiPerRecordParams]):
    """E2E pipeline for ``api_destination(per_record=True)``, alone or in a record destination."""

    name = "e2e_api_per_record_test"
    rate_limit = 6000  # jobs per minute

    def define_source(self, runtime_params: ApiPerRecordParams):
        return e2e_mock(
            count=runtime_params.get("count", 40),
            batch_size=runtime_params.get("batch_size", 20),
        )

    def define_transformations(
        self, records: Records, runtime_params: ApiPerRecordParams
    ) -> Transformations:
        return [per_record_shape()]

    def define_destination(
        self, records: Records, runtime_params: ApiPerRecordParams
    ) -> BaseDestination:
        if runtime_params.get("body") == "same":
            return same_request()
        job = str(records[0]["id"]) if records else ""
        limit = runtime_params.get("concurrency", 0)
        if not limit:
            return _items_destination(runtime_params, job)
        limited: Any = LIMITED[limit](job=job)
        return limited


class ApiBodyDedupParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EApiBodyDedupPipeline`."""

    run: Annotated[Required[str], Param("Key the mock server files this run's requests under")]
    part: Annotated[Required[str], Param("The field of each record that is sent; '': no body")]
    identity: Annotated[NotRequired[str], Param("The destination's dedup_identity", default="")]


class E2EApiBodyDedupPipeline(AbstractPipeline[ApiBodyDedupParams]):
    """A body function with duplicate protection: what it sends counts."""

    name = "e2e_api_body_dedup_test"
    rate_limit = 6000
    enable_duplicate_records = False
    dedup_key = "id"  # the mock source makes new names for every run

    def define_source(self, runtime_params: ApiBodyDedupParams):
        return e2e_mock(count=10, batch_size=10)

    def define_transformations(
        self, records: Records, runtime_params: ApiBodyDedupParams
    ) -> Transformations:
        return [per_record_shape()]

    def define_destination(
        self, records: Records, runtime_params: ApiBodyDedupParams
    ) -> BaseDestination:
        part = runtime_params["part"]
        return api_destination(
            url=f"{MOCK_BASE_URL}/items/{runtime_params['run']}/{{id}}",
            auth_type="bearer",
            auth_token="test-webhook-token",
            per_record=True,
            body=lambda record: {part: record[part]} if part else None,
            dedup_identity=runtime_params.get("identity") or None,
        )
