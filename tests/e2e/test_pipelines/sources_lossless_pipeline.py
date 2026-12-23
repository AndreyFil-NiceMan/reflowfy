"""E2E pipelines for sources that must lose no record (``tests/e2e/test_sources_lossless.py``).

``e2e_lossless`` reads one ``kind`` of source, each arranged so that the run meets, every
time, what used to lose records now and then: documents indexed between the count and the
snapshot, a bucket that appears once the run is planned, a shard that fails, fractional
ids, ids holding URL characters. ``e2e_lossless_s3`` reads, inside a step, an S3 object
whose first download is cut short.
"""

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Iterator, List, Tuple

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    elastic_source,
    id_based_api_source,
    sql_source,
    transformation,
)

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://reflofy-e2e-elasticsearch:9200")
SQL_URL = os.getenv("SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@postgres:5432/reflowfy")
MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]
MATCH_ALL: Dict[str, Any] = {"match_all": {}}
BY_K = {"by": {"composite": {"sources": [{"k": {"terms": {"field": "k"}}}]}}}

#: Every other way to read an index: each document arrives once.
READS: Dict[str, Dict[str, Any]] = {
    "slices": {"query": {"query": MATCH_ALL}, "num_slices": 3},
    "range_counts": {
        "query": {"sort": [{"n": "asc"}]},
        "docs_per_job": 5,
        "window_mode": "range",
    },
    "range_scan": {"query": {"sort": [{"k": "asc"}]}, "docs_per_job": 5, "window_mode": "range"},
    "search_after": {"query": {"sort": [{"n": "asc"}], "search_after": [-1]}},
    "one_page": {"query": {"aggs": BY_K}, "docs_per_job": 50},
}


class LosslessParams(RuntimeParams, total=False):
    run: str
    kind: Annotated[NotRequired[str], Param("Which source to read", default="snapshot")]
    index: Annotated[NotRequired[str], Param("Index of the Elasticsearch kinds", default="x")]
    change: Annotated[
        NotRequired[str], Param("snapshot: add | one | empty, as the PIT opens", default="add")
    ]
    ids: Annotated[NotRequired[List[Any]], Param("api: the ids to ask for", default=[])]


def documents(params: LosslessParams, query: Dict[str, Any], **options: Any) -> Any:
    """The source, with client settings that must survive to the workers."""
    settings: Dict[str, Any] = {"request_timeout": 30, "api_key": ["e2e", "e2e-hidden-key"]}
    return elastic_source(ES_URL, params.get("index", "x"), query, size=7, **settings, **options)


def snapshot(params: LosslessParams) -> Any:
    """Windows whose index changes between the count and the point in time."""
    source = documents(params, {"query": MATCH_ALL, "sort": [{"n": "desc"}]}, docs_per_job=5)
    client = source._get_client()
    open_pit, index = client.open_point_in_time, params.get("index", "x")

    def open_after_a_change(**sent: Any) -> Any:
        change = params.get("change", "add")
        if change == "add":  # sorted first: they push the others back
            for n in range(100, 107):
                client.index(index=index, document={"n": n, "k": f"new{n}"})
            client.indices.refresh(index=index)
        else:
            gone = {"range": {"n": {"gt": 0 if change == "one" else -1}}}
            client.delete_by_query(index=index, query=gone, refresh=True)
        return open_pit(**sent)

    client.open_point_in_time = open_after_a_change
    return source


def composite(params: LosslessParams) -> Iterator[Any]:
    """One job per page of buckets, and a new bucket before any of them is read."""
    source = documents(params, {"aggs": BY_K}, docs_per_job=5)
    jobs = list(source.split(dict(params)))
    source._get_client().index(
        index=params.get("index", "x"), document={"n": 50, "k": "k03x"}, refresh=True
    )
    yield from jobs


class E2ELossless(AbstractPipeline[LosslessParams]):
    name = "e2e_lossless"

    def define_jobs(self, runtime_params: LosslessParams) -> Any:
        kind = runtime_params.get("kind", "snapshot")
        if kind == "snapshot":
            return snapshot(runtime_params)
        if kind == "composite":
            return composite(runtime_params)
        if kind in READS:
            return documents(runtime_params, **READS[kind])
        if kind == "failing_shard":  # the script fails in the index without the field "n"
            query = {"query": {"script": {"script": "doc['n'].value >= 0"}}}
            return documents(runtime_params, query)
        if kind == "elastic_typo":
            return documents(runtime_params, {"query": MATCH_ALL}, request_timout=30)
        if kind == "s3_typo":
            from reflowfy import s3_source  # boto3 is optional

            return s3_source("bucket", request_timout=30)
        if kind == "api":
            path = f"/gaps/{runtime_params.get('run', 'x')}/{{id}}"
            ids: Any = runtime_params.get("ids", [])
            return id_based_api_source(MOCK_BASE, path, ids=ids, method="POST", batch_size=1)
        # sql: ids -4.5 … 4.5, or the same as text
        select = "g - 0.5" if kind == "sql_fractions" else "(g - 0.5)::text"
        return sql_source(
            f"{SQL_URL}?application_name={runtime_params.get('run', 'x')}",
            f"SELECT {select} AS n FROM generate_series(-4, 5) AS g",
            id_column="n",
            batch_size=3,
        )

    def define_transformations(self, records: List[Any], runtime_params: LosslessParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: LosslessParams) -> Any:
        return api_destination(
            url=f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}/dest",
            body=[r["data"] for r in records],
        )


class _S3Once(BaseHTTPRequestHandler):
    """Lists one object and cuts its first download; refuses a request without the token."""

    cuts: int = 1
    calls: List[str] = []

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def do_GET(self) -> None:
        listing = "list-type" in self.path
        type(self).calls.append("list" if listing else "get")
        body = json.dumps([{"n": n} for n in range(500)]).encode()
        if listing:
            body = (
                b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a.json</Key>"
                b"<LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>e</ETag>"
                b"<Size>1</Size></Contents></ListBucketResult>"
            )
        allowed = self.headers.get("x-amz-security-token") == "e2e-token"
        self.send_response(200 if allowed else 403)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not listing and type(self).cuts:
            type(self).cuts -= 1
            body = body[:1000]
        self.wfile.write(body)
        self.close_connection = True


def read_cut_object(params: Any) -> Tuple[int, List[str]]:
    """How many records came out of the object, and the requests it took."""
    from reflowfy import s3_source  # boto3 is optional

    handler = type("S3Once", (_S3Once,), {"cuts": 1, "calls": []})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        source = s3_source(
            "bucket",
            endpoint_url=f"http://127.0.0.1:{server.server_port}",
            aws_access_key_id="e2e",
            aws_secret_access_key="e2e",
            aws_session_token="e2e-token",
            retry=RetryConfig(max_attempts=3, min_wait_seconds=0.05, max_wait_seconds=0.1),
        )
        return len(source.fetch(params)), handler.calls
    finally:
        server.shutdown()
        server.server_close()


@transformation
def e2e_lossless_read_s3(records: List[Any], runtime_params: LosslessParams) -> Any:
    rows, calls = read_cut_object(runtime_params)
    return [{**record, "rows": rows, "calls": calls} for record in records]


class E2ELosslessS3(PushPipeline[LosslessParams]):
    name = "e2e_lossless_s3"

    def define_transformations(self, records: List[Any], runtime_params: LosslessParams) -> Any:
        return [e2e_lossless_read_s3]

    def define_destination(self, records: List[Any], runtime_params: LosslessParams) -> Any:
        url = f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}/dest"
        return api_destination(url=url, body=records)
