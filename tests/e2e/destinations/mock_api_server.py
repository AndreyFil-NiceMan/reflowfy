"""
Mock API Webhook Server for ApiDestination E2E Tests.

A minimal FastAPI server that receives webhook data, tracks received records,
and captures query params for verification.

Usage:
    python -m tests.e2e.destinations.mock_api_server

    # Or with uvicorn:
    uvicorn tests.e2e.destinations.mock_api_server:app --host 0.0.0.0 --port 8091
"""

import asyncio
import time
import json
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from fastapi import FastAPI, Header, HTTPException, Request
from pydantic import BaseModel
import uvicorn

app = FastAPI(title="Mock API Webhook Server for E2E Tests")


# ============================================================================
# Data Models
# ============================================================================


class BatchPayload(BaseModel):
    records: List[Dict[str, Any]]
    model_config = {"extra": "allow"}


class ReceivedBatch(BaseModel):
    received_at: str
    record_count: int
    query_params: Dict[str, str]
    extra_body_fields: Dict[str, Any]


# ============================================================================
# In-Memory Storage
# ============================================================================

received_records: List[Dict[str, Any]] = []
received_batches: List[ReceivedBatch] = []
VALID_TOKEN = "test-webhook-token"


# ============================================================================
# Helpers
# ============================================================================


def _check_auth(authorization: Optional[str]) -> None:
    if authorization:
        if not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Invalid Authorization format")
        if authorization.removeprefix("Bearer ") != VALID_TOKEN:
            raise HTTPException(status_code=403, detail="Invalid token")


# ============================================================================
# Endpoints
# ============================================================================


@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "service": "mock-api-webhook-server",
        "total_records": len(received_records),
        "total_batches": len(received_batches),
    }


@app.post("/webhook")
async def receive_batch(
    request: Request,
    payload: BatchPayload,
    authorization: Optional[str] = Header(None),
):
    """Receive a single verbatim request from ApiDestination with body={"records": [...], ...}."""
    _check_auth(authorization)

    query_params = dict(request.query_params)
    extra = {k: v for k, v in payload.model_extra.items()} if payload.model_extra else {}

    received_records.extend(payload.records)
    received_batches.append(
        ReceivedBatch(
            received_at=datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
            record_count=len(payload.records),
            query_params=query_params,
            extra_body_fields=extra,
        )
    )

    return {
        "status": "received",
        "record_count": len(payload.records),
        "total_records": len(received_records),
    }


@app.get("/stats")
async def get_stats():
    # Tests attribute batches to their own run by filtering this window on
    # execution_id, so it has to be deep enough to still hold every batch of
    # that run after other tests have sent theirs. At 10 — one full run's worth
    # — a single interleaved batch evicted one of the caller's own, and the
    # filter could not tell "evicted" from "never delivered".
    return {
        "total_records": len(received_records),
        "total_batches": len(received_batches),
        "batches": [b.model_dump() for b in received_batches[-200:]],
    }


@app.get("/records")
async def get_records(limit: int = 100, offset: int = 0):
    end = min(offset + limit, len(received_records))
    return {
        "total": len(received_records),
        "offset": offset,
        "limit": limit,
        "records": received_records[offset:end],
    }


@app.delete("/reset")
async def reset_data():
    """Clear what /webhook received. Not the per-run logs (/items, /gaps): their run keys
    are unique per test, and a reset by one test would wipe another's while the E2E
    suite runs in parallel."""
    global received_records, received_batches
    received_records = []
    received_batches = []
    return {"status": "reset"}


# ============================================================================
# Per-record endpoint (an api_destination in a @destination)
# ============================================================================


class ItemRun:
    """What one run (a test's own key) sent to /items: every request, and the
    requests open at once per job — the cap a test checks ``concurrency`` against."""

    def __init__(self) -> None:
        self.received: List[Dict[str, Any]] = []
        self.in_flight: Counter = Counter()
        self.peak: Counter = Counter()


item_runs: Dict[str, ItemRun] = {}


@app.api_route("/items/{run}/{item_id}", methods=["PUT", "POST"])
async def receive_item(
    run: str,
    item_id: str,
    request: Request,
    delay_ms: int = 0,
    fail_id: str = "",
    job: str = "",
    authorization: Optional[str] = Header(None),
):
    """One record per request. ``delay_ms`` holds the request open so requests of the
    same job overlap; ``fail_id`` answers 503 for that item."""
    _check_auth(authorization)
    state = item_runs.setdefault(run, ItemRun())
    if item_id == fail_id:
        raise HTTPException(status_code=503, detail=f"injected failure for {item_id}")
    state.in_flight[job] += 1
    state.peak[job] = max(state.peak[job], state.in_flight[job])
    try:
        if delay_ms:
            await asyncio.sleep(delay_ms / 1000)
    finally:
        state.in_flight[job] -= 1
    raw = await request.body()
    try:
        body: Any = json.loads(raw) if raw else None
    except ValueError:
        body = raw.decode("utf-8", "replace")
    state.received.append(
        {
            "item_id": item_id,
            "method": request.method,
            "job": job,
            "body": body,
            "at": time.time(),  # when it arrived: record rate tests check the pacing
            # The x-* headers as sent, read as UTF-8 (Starlette reads them as Latin-1).
            "headers": {
                name.decode("latin-1").lower(): value.decode("utf-8", "replace")
                for name, value in request.headers.raw
                if name.lower().startswith(b"x-")
            },
        }
    )
    return {"status": "received", "item_id": item_id}


@app.get("/items/{run}")
async def get_items(run: str):
    state = item_runs.get(run, ItemRun())
    return {"received": state.received, "peak_by_job": dict(state.peak)}


@app.head("/items/{run}/")
async def items_head(run: str):
    """Health check probe: a per-record URL is probed up to its first placeholder."""
    return None


@app.head("/webhook")
async def webhook_head():
    """Health check probe used by ApiDestination."""
    return None


@app.options("/webhook")
async def webhook_options():
    """Options probe fallback used by ApiDestination."""
    return {"methods": ["POST", "HEAD", "OPTIONS"]}


# ============================================================================
# Behaviour endpoint for the framework-gaps E2E tests
# ============================================================================

# (run, name) -> every request received, with its arrival time and answer.
gap_requests: Dict[str, List[Dict[str, Any]]] = {}


@app.api_route("/gaps/{run}/{name}", methods=["POST", "PUT"])
async def gap_endpoint(
    run: str,
    name: str,
    request: Request,
    status: int = 200,
    fail_first: int = 0,
    retry_after: str = "",
    delay: float = 0,
    answer: Optional[str] = None,
):
    """Answer ``status`` (always), or a 503 for the first ``fail_first`` requests and
    200 after; ``retry_after`` adds that header to every non-2xx answer. ``delay`` holds the
    answer back that many seconds, ``answer`` is its body as it is. Every request
    is logged with its time, so a test can count retries and measure their spacing."""
    from fastapi.responses import JSONResponse, Response

    key = f"{run}/{name}"
    log = gap_requests.setdefault(key, [])
    raw = await request.body()
    try:
        body: Any = json.loads(raw) if raw else None
    except ValueError:
        body = raw.decode("utf-8", "replace")
    code = status
    if fail_first and len(log) < fail_first:
        code = 503
    log.append(
        {
            "at": datetime.now(timezone.utc).timestamp(),
            "status": code,
            "body": body,
            "query": dict(request.query_params),
            "tenant": request.headers.get("x-tenant"),
            "auth": request.headers.getlist("authorization"),
        }
    )
    await asyncio.sleep(delay)
    if answer is not None:
        return Response(answer, status_code=code)
    headers = {"Retry-After": retry_after} if retry_after and code >= 300 else None
    content = {"status": code, "rows": [{"asked": body}]}  # rows: for a source that asks here
    return JSONResponse(content, status_code=code, headers=headers)


@app.head("/gaps/{run}/{name}")
async def gap_head(run: str, name: str, head_status: int = 200):
    """Health probe: healthy unless ``head_status`` says otherwise (a 501 for a server that
    does not implement HEAD, a 503 for one that is down), so by default only the send
    itself is under test."""
    from fastapi.responses import Response

    return Response(status_code=head_status)


@app.get("/gaps/{run}/{name}")
async def gap_log(run: str, name: str):
    return {"requests": gap_requests.get(f"{run}/{name}", [])}


# ============================================================================
# OTLP/HTTP trace receiver
# ============================================================================
# The e2e services export their spans here (OTEL_EXPORTER_OTLP_ENDPOINT, set by
# scripts/e2e_lib.sh), as they would to a collector. Kept: each span's trace id (hex,
# as log lines carry it in trace.id), name, service, parent, links, attributes, status and
# events. The newest MAX_SPANS only.

MAX_SPANS = 100_000
received_spans: List[Dict[str, Any]] = []


def _otlp_attributes(attributes: Any) -> Dict[str, Any]:
    """OTLP key/values as a dict (scalars only; the services set no other kind)."""
    return {a.key: getattr(a.value, a.value.WhichOneof("value")) for a in attributes}


@app.post("/v1/traces")
async def receive_traces(request: Request):
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
        ExportTraceServiceRequest,
        ExportTraceServiceResponse,
    )
    from fastapi import Response

    export = ExportTraceServiceRequest()
    export.ParseFromString(await request.body())
    for resource_spans in export.resource_spans:
        service = next(
            (
                a.value.string_value
                for a in resource_spans.resource.attributes
                if a.key == "service.name"
            ),
            "",
        )
        for scope_spans in resource_spans.scope_spans:
            for span in scope_spans.spans:
                received_spans.append(
                    {
                        "trace_id": span.trace_id.hex(),
                        "span_id": span.span_id.hex(),
                        "name": span.name,
                        "service": service,
                        "parent_id": span.parent_span_id.hex(),
                        "links": [f"{x.trace_id.hex()}-{x.span_id.hex()}" for x in span.links],
                        "attributes": _otlp_attributes(span.attributes),
                        "failed": span.status.code == 2,
                        "events": [
                            {"name": e.name, **_otlp_attributes(e.attributes)} for e in span.events
                        ],
                        "start": span.start_time_unix_nano,
                    }
                )
    del received_spans[:-MAX_SPANS]
    return Response(
        content=ExportTraceServiceResponse().SerializeToString(),
        media_type="application/x-protobuf",
    )


@app.get("/v1/traces/received")
async def traces_received(trace_id: Optional[str] = None):
    """The spans received, or only one trace's."""
    spans = [s for s in received_spans if trace_id is None or s["trace_id"] == trace_id]
    return {"spans": spans}


# ============================================================================
# Answers that go wrong, for the send-safety E2E tests
# ============================================================================

# (run, name) -> every request received: item, cookie header, answer, arrival time.
safety_requests: Dict[str, List[Dict[str, Any]]] = {}
TRICKLE_SECONDS = 60.0


@app.api_route("/safety/{run}/{name}/{item_id}", methods=["PUT", "POST"])
async def safety_endpoint(
    run: str,
    name: str,
    item_id: str,
    request: Request,
    answer: str = "ok",
    fail_once: str = "",
):
    """Store the item, then answer 200 as ``answer`` says: ``ok``; ``cut``, a body shorter
    than its Content-Length; ``trickle``, a byte every 0.2 s for a minute. Every answer sets
    a session cookie naming the item. ``fail_once`` (comma-separated ids) answers 503 with
    ``Retry-After: 0`` to the first request for each of those."""
    from fastapi.responses import JSONResponse, StreamingResponse

    log = safety_requests.setdefault(f"{run}/{name}", [])
    raw = await request.body()
    failed = item_id in fail_once.split(",") and all(r["item_id"] != item_id for r in log)
    log.append(
        {
            "at": time.time(),
            "item_id": item_id,
            "status": 503 if failed else 200,
            "cookie": request.headers.get("cookie"),
            "content_type": request.headers.get("content-type"),
            "body": json.loads(raw) if raw else None,
        }
    )
    if failed:
        return JSONResponse({}, status_code=503, headers={"Retry-After": "0"})
    headers = {"Set-Cookie": f"session=item-{item_id}; Path=/"}
    if answer == "ok":
        return JSONResponse({"stored": item_id}, headers=headers)

    async def body():
        yield b"{"
        if answer == "cut":
            raise ConnectionResetError("cut on purpose")  # the server drops the connection
        end = time.time() + TRICKLE_SECONDS
        while time.time() < end:
            yield b" "
            await asyncio.sleep(0.2)

    if answer == "cut":
        headers["Content-Length"] = "1000"
    return StreamingResponse(body(), media_type="application/json", headers=headers)


@app.get("/safety/{run}/{name}")
async def safety_log(run: str, name: str):
    return {"requests": safety_requests.get(f"{run}/{name}", [])}


# ============================================================================
# Main
# ============================================================================

if __name__ == "__main__":
    print("Starting Mock API Webhook Server on port 8091...")
    uvicorn.run(app, host="0.0.0.0", port=8091)
