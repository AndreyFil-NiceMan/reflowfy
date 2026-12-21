"""What the mock HTTP server's OTLP receiver got, for the trace tests (local and
distributed): a job row says whether its trace was kept (``stats.trace_kept``), and the
receiver holds the spans of the kept ones."""

import os
import time
from typing import Any, Dict, List

import httpx

Span = Dict[str, Any]


def _received(trace_id: str) -> List[Span]:
    base = os.getenv("E2E_DIST_MOCK_HTTP_URL") or os.getenv(
        "E2E_MOCK_HTTP_URL", "http://localhost:8091"
    )
    response = httpx.get(f"{base}/v1/traces/received", params={"trace_id": trace_id}, timeout=10)
    assert response.status_code == 200, response.text
    return list(response.json()["spans"])


def wait_for_span(trace_id: str, name: str, timeout: float = 45) -> List[Span]:
    """The spans of one trace, once the one called ``name`` arrived (the exporter sends
    every 5 s). A job's spans are exported together, its root last."""
    deadline = time.time() + timeout
    spans: List[Span] = []
    while time.time() < deadline:
        spans = _received(trace_id)
        if any(s["name"] == name for s in spans):
            return sorted(spans, key=lambda s: s["start"])
        time.sleep(0.5)
    raise AssertionError(f"no {name} span of trace {trace_id} received: {spans}")


def job_traces(jobs: List[Dict[str, Any]]) -> Dict[str, List[Span]]:
    """The spans of each kept job, by job id; asserts that a job not kept exported none.

    The jobs not kept are looked up after the kept ones arrived, so one exported by
    mistake (in the same batches) would be there by then."""
    kept = {
        j["job_id"]: wait_for_span(j["stats"]["trace_id"], "process_job")
        for j in jobs
        if j["stats"]["trace_kept"]
    }
    for j in jobs:
        if not j["stats"]["trace_kept"]:
            assert _received(j["stats"]["trace_id"]) == [], j["stats"]
    return kept


def root(spans: List[Span]) -> Span:
    [span] = [s for s in spans if s["name"] == "process_job"]
    return span


def children(spans: List[Span], parent: Span) -> List[str]:
    return [s["name"] for s in spans if s["parent_id"] == parent["span_id"]]


def attribute(span: Span, key: str) -> Any:
    return span["attributes"].get(f"reflowfy.{key}")
