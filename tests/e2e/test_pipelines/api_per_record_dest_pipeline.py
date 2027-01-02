"""
API destination in a ``@destination(per_record=True)``: one request per record.

Every record goes in its own ``PUT /items/<run>/<id>`` to the mock webhook server:
the record's ``id`` fills the URL placeholder, and the record (or only its ``payload``
with ``use_body_field``, or what ``body`` chooses) is the body. Up to 16 requests are in
flight per job (the default); ``concurrency`` takes a decorator with that limit. The mock
holds each request for ``delay_ms`` and counts how many of a job's requests were open
at once (the job is tagged by its first record id), so a test can check the cap.
"""

import os

from typing_extensions import Annotated, NotRequired, Required

from typing import Any, Dict

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Destinations,
    Param,
    Record,
    Records,
    RecordDestination,
    RuntimeParams,
    Transformations,
    console_destination,
    destination,
    fan_out,
    job,
    transformation,
)
from reflowfy.destinations.api import api_destination
from tests.e2e.test_pipelines.sources import e2e_mock
from tests.e2e.test_pipelines.each_record import each_record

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
            "'field': body= is a field of the record. 'same': one url and body for every "
            "record, one record twice. 'none': body=None. 'not_json': record 10's is a set. 'params': query parameters from the "
            "record. 'per_job': {id} without the decorator, refused. 'copies': several requests per record. 'removed': the old per_record=",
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


def _item_request(params: ApiPerRecordParams, job: str) -> BaseDestination:
    return api_destination(
        url=f"{MOCK_BASE_URL}/items/{params['run']}/{{id}}",
        method="PUT",
        auth_type="bearer",
        auth_token="test-webhook-token",
        body_field="payload" if params.get("use_body_field") else None,
        params_field="query" if params.get("body") == "params" else None,
        params={
            "delay_ms": str(params.get("delay_ms", 0)),
            "fail_id": params.get("fail_id", ""),
            "job": job,
        },
    )


def _items_destination(params: ApiPerRecordParams, job: str) -> BaseDestination:
    return each_record(_item_request(params, job))


def _routed(record: Record, runtime_params: ApiPerRecordParams, job: str = "") -> BaseDestination:
    # The same destination for every record: one group, so the limit is the job's.
    return _item_request(runtime_params, job)


@destination("e2e_api_record_body", per_record=True)
def chosen_body(record: Record, runtime_params: ApiPerRecordParams) -> BaseDestination:
    how = runtime_params.get("body", "")
    bodies: Dict[str, Any] = {"field": record["name"], "same": {"same": True}, "none": None}
    bodies["not_json"] = {1} if record["id"] == 10 else record["id"]
    return api_destination(
        url=f"{MOCK_BASE_URL}/items/{runtime_params['run']}/{'0' if how == 'same' else '{id}'}",
        auth_type="bearer",
        auth_token="test-webhook-token",
        body=bodies[how],
    )


@destination("e2e_api_copies", per_record=True)
def copies(record: Record, runtime_params: ApiPerRecordParams) -> Any:
    def request(body: Any) -> BaseDestination:
        return api_destination(
            url=f"{MOCK_BASE_URL}/items/{runtime_params['run']}/{{id}}",
            auth_type="bearer",
            auth_token="test-webhook-token",
            body=body,
            params_field="query",
        )

    name = request(record["name"])
    if record["id"] == 10:
        return [name, request({"also": 10}), console_destination()]
    audit = request({"audit": record["id"]})
    return fan_out(name, audit, optional=[audit])


@destination("e2e_api_removed_option", per_record=True, on_error="skip")
def removed_option(record: Record, runtime_params: ApiPerRecordParams) -> BaseDestination:
    old: Any = {"per_record": True}
    return api_destination(url=f"{MOCK_BASE_URL}/items/{runtime_params['run']}/{{id}}", **old)


# A @destination(per_record=True)'s limit is fixed where it is declared: one per value tested.
LIMITED: Dict[int, "type[RecordDestination]"] = {
    n: destination(f"e2e_api_per_record_c{n}", per_record=True, concurrency=n)(_routed)
    for n in (1, 4, 8, 10)
}


class E2EApiPerRecordPipeline(AbstractPipeline[ApiPerRecordParams]):
    """E2E pipeline for an ``api_destination`` that sends each record."""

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
    ) -> Destinations:
        job = str(records[0]["id"]) if records else ""
        if runtime_params.get("body") in ("field", "same", "none", "not_json"):
            return chosen_body()
        if runtime_params.get("body") == "copies":
            url = f"{MOCK_BASE_URL}/items/{runtime_params['run']}/0"
            token = "test-webhook-token"
            whole = api_destination(
                url=url, auth_type="bearer", auth_token=token, body={"job": job}
            )
            return [copies(), whole, console_destination()]
        if runtime_params.get("body") == "removed":
            return removed_option()
        if runtime_params.get("body") == "per_job":
            return _item_request(runtime_params, job)
        limit = runtime_params.get("concurrency", 0)
        if not limit:
            return _items_destination(runtime_params, job)
        limited: Any = LIMITED[limit](job=job)
        return limited


class ApiBodyDedupParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EApiBodyDedupPipeline`."""

    run: Annotated[Required[str], Param("Key the mock server files this run's requests under")]
    part: Annotated[Required[str], Param("The field of each record that is sent")]


@destination("e2e_api_body_part", per_record=True)
def body_part(record: Record, runtime_params: ApiBodyDedupParams) -> BaseDestination:
    return api_destination(
        url=f"{MOCK_BASE_URL}/items/{runtime_params['run']}/{{id}}",
        auth_type="bearer",
        auth_token="test-webhook-token",
        body={"part": runtime_params["part"], "value": record[runtime_params["part"]]},
    )


class E2EApiBodyDedupPipeline(AbstractPipeline[ApiBodyDedupParams]):
    """A part of each record with duplicate protection: what is sent counts."""

    name = "e2e_api_body_dedup_test"
    rate_limit = 6000
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: ApiBodyDedupParams) -> Any:
        yield job([{"id": i, "name": f"n{i}"} for i in range(10)])

    def define_transformations(
        self, records: Records, runtime_params: ApiBodyDedupParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: ApiBodyDedupParams
    ) -> Destinations:
        return body_part
