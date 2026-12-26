"""Pipelines for the faults of the 2026-12-23 bug hunt: runs that completed with wrong,
missing or repeated records (``tests/e2e/test_silent_faults.py``, and over Kafka
``tests/e2e_distributed/test_silent_faults.py``).

Everything is sent to the mock's ``/gaps/{run}/{name}``, which logs each request's body, query
and ``x-tenant`` header.

``e2e_fault_destinations``  a URL with a query of its own, credentials, functions kept off
                            the config (``how``)
``e2e_fault_sources``       templates in every setting, PostgreSQL types, S3 files (``kind``)
``e2e_fault_elastic``       ``now`` in the query, and sort fields a range must know about
``e2e_fault_steps``         a retried step that changes its records, child runs asked for
                            with records changed later or with NaN (``how``)
``e2e_fault_retried``       one job a record, and each fails (quoting ``note``)
``e2e_fault_parked``        a rate-limited job whose last slice holds a duplicate
"""

import base64
import json
import os
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Set

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    destination,
    elastic_source,
    id_based_api_source,
    job,
    kafka_destination,
    secret,
    sql_source,
    start_pipeline,
    transformation,
)

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://reflofy-e2e-elasticsearch:9200")
SQL_URL = os.getenv("SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@postgres:5432/reflowfy")
MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]
KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
)
KAFKA_TOPIC = os.getenv("E2E_KAFKA_HEADERS_TOPIC", "e2e-kafka-headers")


class FaultParams(RuntimeParams, total=False):
    run: str
    how: Annotated[NotRequired[str], Param("Which case", default="query")]
    token: Annotated[NotRequired[str], Param("destinations: the API token", default="t")]
    top: Annotated[NotRequired[int], Param("An optional parameter")]
    note: Annotated[NotRequired[str], Param("Any text, shown by the routes", default="")]


def _to(runtime_params: Any, name: str, **options: Any) -> Any:
    run = runtime_params.get("run", "x")
    return api_destination(url=f"{MOCK_BASE}/gaps/{run}/{name}", **options)


# ----- destinations -----------------------------------------------------------------------------


@destination(per_record=True)
def e2e_fault_by_tenant(record: Any, runtime_params: FaultParams) -> Any:
    """The same class and config for each tenant: only what the function holds differs."""
    tenant = str(record["tenant"])

    def headers(_: Any) -> Dict[str, str]:
        return {"X-Tenant": tenant}

    return _to(runtime_params, "{id}", method="PUT", per_record=True, headers=headers)


_TABLE = {str(i): i for i in range(500)}
_TLS = ssl.create_default_context()


class _Signer:
    """What a project's own headers come from, made again for every record."""

    def __init__(self, tenant: str) -> None:
        self.tenant, self.key, self.scopes = tenant, b"key", {"read", "write"}
        self.lock = threading.Lock()
        self.outer = self

    def sign(self) -> Dict[str, str]:
        with self.lock:
            return {"X-Tenant": self.tenant}


@destination(per_record=True)
def e2e_fault_by_signer(record: Any, runtime_params: FaultParams) -> Any:
    signer, table, tls = _Signer(str(record["tenant"])), _TABLE, _TLS

    def headers(_: Any) -> Dict[str, str]:
        return {**signer.sign(), "X-Sizes": f"{len(table)} {tls.verify_mode.value}"}

    return _to(runtime_params, "{id}", method="PUT", per_record=True, headers=headers)


class _OwnClient:
    """A credential with no text of its own: ``str()`` gives its address."""

    def __init__(self, token: str) -> None:
        self.token = token


class _NamedClient(_OwnClient):
    """One that says whose it is."""

    def __str__(self) -> str:
        return "the orders account"


class FaultOwnDestination(BaseDestination):
    def __init__(self, url: str, client: _OwnClient) -> None:
        super().__init__({"url": url, "auth_token": client})

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        headers = {"X-Api-Key": self.config["auth_token"].token}
        async with httpx.AsyncClient(headers=headers, timeout=10) as client:
            for record in records:
                url = f"{self.config['url']}/{record['id']}"
                (await client.put(url, json=record)).raise_for_status()

    async def health_check(self) -> bool:
        return True


def _one_account(runtime_params: FaultParams, how: str) -> Any:
    """The same place whatever ``token`` is: what tells accounts apart does not change."""
    token = runtime_params.get("token", "t")
    if how in ("object", "described"):
        run = runtime_params.get("run", "x")
        client = _OwnClient(token) if how == "object" else _NamedClient(token)
        return FaultOwnDestination(f"{MOCK_BASE}/gaps/{run}", client)
    if how == "kafka":
        waits = {"one": 0, "two": 5}[token]
        return kafka_destination(KAFKA_SERVERS, KAFKA_TOPIC, linger_ms=waits)
    options: Dict[str, Any] = {
        "secret": {"headers": {"X-Api-Key": secret("PIPELINE_MODULE"), "X-Name": "n"}},
        "basic": {"auth_type": "basic", "auth_token": f"app:{token}"},
        "named": {"headers": {"X-Api-Key": token}, "dedup_identity": "orders"},
    }[how]
    return _to(runtime_params, "{id}", method="PUT", per_record=True, **options)


class E2EFaultDestinations(AbstractPipeline[FaultParams]):
    name = "e2e_fault_destinations"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: FaultParams) -> Any:
        run = runtime_params.get("run", "x")
        yield job([{"id": i, "tenant": "ab"[i % 2], "run": run} for i in range(4)])

    def define_transformations(self, records: List[Any], runtime_params: FaultParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: FaultParams) -> Any:
        how = runtime_params.get("how", "query")
        if how == "query":  # one request per record
            url, more = "{id}?key={tenant}&version=3", {"dry_run": "false"}
            return _to(runtime_params, url, method="PUT", per_record=True, params=more)
        if how == "query_per_job":
            return _to(runtime_params, "dest?version=3", body=records, params={"dry_run": "false"})
        if how == "tenants":
            return e2e_fault_by_tenant
        if how == "signers":
            return e2e_fault_by_signer
        if how == "two":
            names = ("{id}", "copy-{id}")
            return [_to(runtime_params, n, method="PUT", per_record=True) for n in names]
        if how == "bad_url":
            url = "http://mock:{tenant}/x"  # no port
            return api_destination(url=url, method="PUT", per_record=True, params={"v": 1})
        if how != "token":
            return _one_account(runtime_params, how)
        return _to(
            runtime_params,
            "{id}",
            method="PUT",
            per_record=True,
            headers={"X-Tenant": "same", "X-Api-Key": runtime_params.get("token", "t")},
        )


# ----- sources ----------------------------------------------------------------------------------


class FaultSourceParams(RuntimeParams, total=False):
    run: str
    kind: Annotated[NotRequired[str], Param("sql | api | api_batch | s3 | own", default="sql")]
    body: Annotated[NotRequired[str], Param("api: none | text | object", default="none")]
    base: Annotated[NotRequired[str], Param("api: the server", default=MOCK_BASE)]
    database: Annotated[NotRequired[str], Param("sql: the database", default=SQL_URL)]
    day: Annotated[NotRequired[str], Param("In the path, the query and the key", default="mon")]


BODIES: Dict[str, Any] = {"none": None, "text": "plain", "object": {"day": "{{ day }}"}}


class FaultBucket(BaseHTTPRequestHandler):
    """A bucket on the worker itself: JSON behind a byte order mark, a picture, another day."""

    objects = {
        "mon-a.json": b"\xef\xbb\xbf" + json.dumps([{"n": 1}, {"n": 2}]).encode(),
        "tue-a.json": json.dumps([{"n": 99}]).encode(),
        "wed-a.csv": b"\xef\xbb\xbfn,day\r\n3,wed\r\n",
        "wed-a.txt": b"\xef\xbb\xbfplain",
    }

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def do_GET(self) -> None:
        body = self.objects.get(self.path.partition("?")[0].rsplit("/", 1)[-1], b"")
        if "list-type" in self.path:
            keys = "".join(
                f"<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                f"<ETag>e</ETag><Size>{len(data)}</Size></Contents>"
                for key, data in self.objects.items()
            )
            listing = f"<IsTruncated>false</IsTruncated>{keys}"
            body = f"<ListBucketResult>{listing}</ListBucketResult>".encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True


@transformation
def e2e_fault_read_s3(records: List[Any], runtime_params: FaultSourceParams) -> Any:
    from reflowfy import s3_source  # boto3 is optional

    server = ThreadingHTTPServer(("127.0.0.1", 0), FaultBucket)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    settings: Dict[str, Any] = {
        "endpoint_url": "{{ bucket_server }}",
        "aws_access_key_id": "e2e",
        "aws_secret_access_key": "e2e",
        "page_size": None,  # boto3's own
    }
    params = {**runtime_params, "bucket_server": f"http://127.0.0.1:{server.server_port}"}
    try:
        as_json = s3_source("{{ day }}", file_pattern="{{ day }}-*.json", **settings)
        raw = s3_source("b", file_pattern="tue-*", content_type="binary", **settings)
        by_type = [
            s3_source("b", file_pattern=f"wed-*.{end}", content_type=kind, **settings)
            for end, kind in (("csv", "csv"), ("txt", "text"))
        ]
        try:
            s3_source("b", content_type="jsno", **settings)
            refused = ""
        except ValueError as e:
            refused = str(e)
        read = {
            "json": [record["data"] for record in as_json.fetch(params)],
            # A step has the bytes themselves; JSON does not.
            "raw": [base64.b64encode(record["data"]).decode() for record in raw.fetch(params)],
            # As jobs read them: the keys are listed once, then each job fetches its own.
            "others": [
                record["data"]
                for source in by_type
                for part in source.split(params)
                for record in part.fetch(params)
            ],
        }
        return [{"data": {**read, "refused": refused, "nothing": records[0]["nothing"]}}]
    finally:
        server.shutdown()
        server.server_close()


class _Nothing:
    """An object with no attributes."""


class FaultOwnSource(BaseSource):
    """A project's own source, reading its settings as the built-in ones do."""

    def __init__(self, day: str) -> None:
        super().__init__({"day": day})

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        source = self.filled(self.resolve_parameters(runtime_params) or self.config)
        day = (source.resolve_parameters(runtime_params) or {})["day"]
        return [{"data": {"day": day}, "nothing": _Nothing()}]

    def health_check(self) -> bool:
        return True


class E2EFaultSources(AbstractPipeline[FaultSourceParams]):
    name = "e2e_fault_sources"

    def define_jobs(self, runtime_params: FaultSourceParams) -> Any:
        kind = runtime_params.get("kind", "sql")
        if kind == "sql":
            return sql_source(
                "{{ database }}",
                "SELECT g AS n, int4range(1, 5) AS span, '\\x00ff'::bytea AS raw, "
                "{{ day }}::text AS day FROM generate_series(1, 6) AS g",
                id_column="n",
                batch_size=3,
            )
        if kind == "api":
            return id_based_api_source(
                "{{ base }}",
                f"/gaps/{runtime_params.get('run', 'x')}/{{{{ day }}}}-{{id}}?version=3",
                ids=[1, 2],
                method="POST",
                batch_size=1,
                params={"day": "{{ day }}"},
                body=BODIES[runtime_params.get("body", "none")],
            )
        if kind == "api_batch":
            return id_based_api_source(
                "{{ base }}",
                f"/gaps/{runtime_params.get('run', 'x')}/{{{{ day }}}}?version=3",
                method="POST",
                response_key="rows",
                params={"day": "{{ day }}"},
                body=BODIES[runtime_params.get("body", "none")],
            )
        return FaultOwnSource("{{ day }}")  # "own", and "s3" for its step

    def define_transformations(self, records: List[Any], runtime_params: FaultSourceParams) -> Any:
        return [e2e_fault_read_s3] if runtime_params.get("kind") == "s3" else []

    def define_destination(self, records: List[Any], runtime_params: FaultSourceParams) -> Any:
        return _to(runtime_params, "dest", body=[r["data"] for r in records])


# ----- Elasticsearch ------------------------------------------------------------------------------


class FaultElasticParams(RuntimeParams, total=False):
    run: str
    index: str
    field: Annotated[NotRequired[str], Param("The sort field", default="n")]
    mode: Annotated[NotRequired[str], Param("snapshot | range", default="range")]
    more: Annotated[NotRequired[Dict[str, Any]], Param("Added to the query", default={})]
    wait: Annotated[NotRequired[float], Param("Seconds from the plan to the jobs", default=0.0)]
    login: Annotated[NotRequired[Dict[str, Any]], Param("Settings of the client", default={})]


class E2EFaultElastic(AbstractPipeline[FaultElasticParams]):
    name = "e2e_fault_elastic"

    def define_jobs(self, runtime_params: FaultElasticParams) -> Any:
        source = elastic_source(
            "{{ server }}",
            runtime_params.get("index", "x"),
            {
                "query": {"match_all": {}},
                "sort": [{runtime_params.get("field", "n"): "asc"}],
                **runtime_params.get("more", {}),
            },
            size=5,
            docs_per_job=5,
            window_mode=runtime_params.get("mode", "range"),
            **runtime_params.get("login", {}),
        )
        jobs = list(source.split({**runtime_params, "server": ES_URL}))
        time.sleep(runtime_params.get("wait", 0.0))
        return jobs

    def define_transformations(self, records: List[Any], runtime_params: FaultElasticParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: FaultElasticParams) -> Any:
        return _to(runtime_params, "dest", body=[r["data"]["id"] for r in records])


# ----- steps and the runs they start --------------------------------------------------------------

RETRY = RetryConfig(max_attempts=3, min_wait_seconds=0.05, max_wait_seconds=0.1)
_FAILED: Set[str] = set()


def fail_once(runtime_params: FaultParams, what: str) -> None:
    key = f"{runtime_params.get('run')}/{what}"
    if key not in _FAILED:
        _FAILED.add(key)
        raise ConnectionError("the first attempt")


@transformation(retry=RETRY)
def e2e_fault_double(records: List[Any], runtime_params: FaultParams) -> Any:
    """Doubles in place, then its first attempt fails."""
    for record in records:
        record["amount"] *= 2
    fail_once(runtime_params, "batch")
    return records


@transformation(per_record=True, retry=RETRY)
async def e2e_fault_double_each(record: Any, runtime_params: FaultParams) -> Any:
    record["each"] *= 2
    fail_once(runtime_params, f"each/{record['id']}")
    return record


@transformation(per_record=True, retry=RETRY)
def e2e_fault_double_each_in_order(record: Any, runtime_params: FaultParams) -> Any:
    record["in_order"] *= 2
    fail_once(runtime_params, f"in_order/{record['id']}")
    return record


@transformation
def e2e_fault_hold(records: List[Any], runtime_params: FaultParams) -> Any:
    """Puts an open client in each record, which no copy can be made of, and the record itself."""
    client = threading.Lock()
    for record in records:
        record["clients"], record["self"] = [client], record
    return records


@transformation
def e2e_fault_release(records: List[Any], runtime_params: FaultParams) -> Any:
    clients = {id(record["clients"][0]) for record in records}
    whole = all(record["self"] is record for record in records)
    return [
        {"id": r["id"], "amount": r["amount"], "clients": len(clients), "whole": whole}
        for r in records
    ]


@transformation
def e2e_fault_ask(records: List[Any], runtime_params: FaultParams) -> Any:
    """Asks for a child run with the records, then changes them."""
    sent: List[Any] = records
    if runtime_params.get("how") == "nan":
        sent = [*records, {"id": 9, "amount": float("nan")}]
    start_pipeline("e2e_fault_child", records=sent, params={"run": runtime_params.get("run", "x")})
    for record in records:
        record["amount"] = "masked"
    return records


class E2EFaultSteps(PushPipeline[FaultParams]):
    name = "e2e_fault_steps"

    def define_transformations(self, records: List[Any], runtime_params: FaultParams) -> Any:
        if runtime_params.get("how") == "retry":
            return [e2e_fault_double, e2e_fault_double_each, e2e_fault_double_each_in_order]
        if runtime_params.get("how") == "hold":
            return [e2e_fault_hold, e2e_fault_double, e2e_fault_release]
        return [e2e_fault_ask]

    def define_destination(self, records: List[Any], runtime_params: FaultParams) -> Any:
        return _to(runtime_params, "dest", body=records)


class FaultChildParams(RuntimeParams, total=False):
    run: str


class E2EFaultChild(PushPipeline[FaultChildParams]):
    name = "e2e_fault_child"

    def define_transformations(self, records: List[Any], runtime_params: FaultChildParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: FaultChildParams) -> Any:
        return _to(runtime_params, "child", body=records)


class E2EFaultRetried(PushPipeline[FaultParams]):
    name = "e2e_fault_retried"
    records_per_job = 1

    def define_transformations(self, records: List[Any], runtime_params: FaultParams) -> Any:
        note = runtime_params.get("note", "")
        raise RuntimeError(f"record {records[0]['id']} is broken {note}".strip())

    def define_destination(self, records: List[Any], runtime_params: FaultParams) -> Any:
        return []


class E2EFaultParked(PushPipeline[FaultParams]):
    """Asks for a child run with all its records, where the destination is chosen."""

    name = "e2e_fault_parked"
    enable_duplicate_records = False
    dedup_key = "id"
    transform_per_slice = False

    def define_transformations(self, records: List[Any], runtime_params: FaultParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: FaultParams) -> Any:
        run = runtime_params.get("run", "x")
        if runtime_params.get("how") == "child":
            start_pipeline("e2e_fault_child", records=records, params={"run": run})
        return _to(runtime_params, "{id}", method="PUT", per_record=True)
