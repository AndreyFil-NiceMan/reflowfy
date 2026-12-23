"""Distributed E2E pipelines for sources that must lose no record.

Same conventions as ``dist_pipelines.py``. The manager plans ``dist_lossless`` and the
workers read its jobs; each ``kind`` meets, every time, what used to lose records now and
then. ``dist_lossless_s3`` reads, on the worker, an S3 object whose first download is cut.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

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

SINK = "http://e2e-sink:8080"
SQL = "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
BY_SEQ = {"by": {"composite": {"sources": [{"k": {"terms": {"field": "seq"}}}]}}}


class DistLosslessParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("Sink as the workers see it", default=SINK)]
    es_url: Annotated[NotRequired[str], Param("Elasticsearch for the workers", default="")]
    sql_url: Annotated[NotRequired[str], Param("Postgres for the services", default=SQL)]
    kind: Annotated[NotRequired[str], Param("Which source to read", default="snapshot")]
    index: Annotated[NotRequired[str], Param("Elasticsearch index", default="x")]
    ids: Annotated[NotRequired[List[str]], Param("api: the ids to ask for", default=[])]


def documents(params: DistLosslessParams, query: Dict[str, Any], **options: Any) -> Any:
    settings: Dict[str, Any] = {"request_timeout": 30, "api_key": ["dist", "dist-hidden-key"]}
    url, index = params.get("es_url", ""), params.get("index", "x")
    return elastic_source(url, index, query, size=50, docs_per_job=20, **settings, **options)


def add(source: Any, params: DistLosslessParams, seqs: List[int]) -> None:
    client, index = source._get_client(), params.get("index", "x")
    for seq in seqs:
        client.index(index=index, document={"seq": seq})
    client.indices.refresh(index=index)


class DistLossless(AbstractPipeline[DistLosslessParams]):
    name = "dist_lossless"

    def define_jobs(self, runtime_params: DistLosslessParams) -> Any:
        kind = runtime_params.get("kind", "snapshot")
        if kind == "snapshot":  # documents indexed after the count, before the snapshot
            source = documents(runtime_params, {"sort": [{"seq": "desc"}]})
            client = source._get_client()
            open_pit = client.open_point_in_time

            def open_after_more_documents(**sent: Any) -> Any:
                add(source, runtime_params, list(range(1000, 1030)))
                return open_pit(**sent)

            client.open_point_in_time = open_after_more_documents
            return source
        if kind == "composite":  # a bucket that appears before any job reads its page
            source = documents(runtime_params, {"aggs": BY_SEQ})
            jobs = list(source.split(dict(runtime_params)))
            add(source, runtime_params, [-1])
            return jobs
        if kind == "api":
            ids: Any = runtime_params.get("ids", [])
            base = f"{runtime_params.get('sink_url', SINK)}/api/{runtime_params.get('run', '')}"
            return id_based_api_source(base, "/users/{id}", ids=ids, batch_size=2)
        return sql_source(
            runtime_params.get("sql_url", SQL),
            "SELECT g - 0.5 AS seq FROM generate_series(-49, 50) AS g",
            id_column="seq",
            batch_size=10,
        )

    def define_transformations(self, records: List[Any], runtime_params: DistLosslessParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistLosslessParams) -> Any:
        rows = [r["data"] for r in records]
        found = [r["name"] if "name" in r else r["key"]["k"] if "key" in r else r for r in rows]
        ids = [r["seq"] if isinstance(r, dict) else r for r in found]
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params.get('run', '')}"
        return api_destination(url=url, body={"records": [{"id": i} for i in ids]})


class _S3Once(BaseHTTPRequestHandler):
    """Lists one object and cuts its first download short."""

    calls: List[str] = []

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def do_GET(self) -> None:
        listing = "list-type" in self.path
        body = json.dumps([{"id": n} for n in range(500)]).encode()
        if listing:
            body = (
                b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a.json</Key>"
                b"<LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>e</ETag>"
                b"<Size>1</Size></Contents></ListBucketResult>"
            )
        cut = not listing and "get" not in self.calls
        self.calls.append("list" if listing else "get")
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body[:1000] if cut else body)
        self.close_connection = True


@transformation
def dist_lossless_read_s3(records: List[Any], runtime_params: DistLosslessParams) -> Any:
    from reflowfy import s3_source  # boto3 is optional

    server = ThreadingHTTPServer(("127.0.0.1", 0), type("S3Once", (_S3Once,), {"calls": []}))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        source = s3_source(
            "bucket",
            endpoint_url=f"http://127.0.0.1:{server.server_port}",
            aws_access_key_id="dist",
            aws_secret_access_key="dist",
            retry=RetryConfig(max_attempts=3, min_wait_seconds=0.05, max_wait_seconds=0.1),
        )
        return [row["data"] for row in source.fetch(runtime_params)]
    finally:
        server.shutdown()
        server.server_close()


class DistLosslessS3(PushPipeline[DistLosslessParams]):
    name = "dist_lossless_s3"

    def define_transformations(self, records: List[Any], runtime_params: DistLosslessParams) -> Any:
        return [dist_lossless_read_s3]

    def define_destination(self, records: List[Any], runtime_params: DistLosslessParams) -> Any:
        url = f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params.get('run', '')}"
        return api_destination(url=url, body={"records": records})
