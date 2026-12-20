"""The history prerequisites over Kafka and the worker pool.

- A job a worker ran logs with the ECS ``trace.id`` / ``span.id`` of the
  ``process_job`` span it exported: the workers ship their logs to the stack's
  Elasticsearch and export their spans to the mock HTTP server's OTLP receiver
  (scripts/e2e-distributed.override.yml).
- ``pipeline_starts.updated_at`` moves when the manager's poller starts a child run
  that a worker's job asked for.
"""

import os
import re
import time
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List

import httpx

from tests.e2e_distributed.helpers import Manager
from tests.e2e_distributed.test_start_pipelines import wait_children

Params = Callable[..., Dict[str, Any]]
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")
MOCK_HTTP_URL = os.getenv("E2E_DIST_MOCK_HTTP_URL", "http://localhost:8091")


def _job_line(job_id: str, timeout: float = 60) -> Dict[str, Any]:
    """The worker's ``job_completed`` line of one job, as shipped to Elasticsearch."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": "job_completed"}},
                {"match_phrase": {"job_id": job_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    hits: List[Any] = []
    while not hits and time.time() < deadline:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(
            f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json={"query": query, "size": 1}, timeout=10
        )
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if not hits:
            time.sleep(1)
    assert hits, f"no job_completed line for job {job_id} at {LOGS_ES_URL}"
    return dict(hits[0]["_source"])


def _job_span(trace_id: str, timeout: float = 45) -> Dict[str, str]:
    deadline = time.time() + timeout
    spans: List[Dict[str, str]] = []
    while time.time() < deadline:
        spans = httpx.get(
            f"{MOCK_HTTP_URL}/v1/traces/received", params={"trace_id": trace_id}, timeout=10
        ).json()["spans"]
        job_spans = [s for s in spans if s["name"] == "process_job"]
        if job_spans:
            assert len(job_spans) == 1, spans
            return job_spans[0]
        time.sleep(1)
    raise AssertionError(f"no process_job span of trace {trace_id} exported: {spans}")


def test_each_job_a_worker_ran_logs_the_ids_of_its_exported_span(
    manager: Manager, params: Params
) -> None:
    execution = manager.run("dist_abstract", params(total=30, per_job=10))
    stats = manager.wait(execution)
    assert stats["state"] == "completed" and stats["total_jobs"] == 3, stats

    trace_ids = set()
    for job in manager.jobs(execution):
        line = _job_line(job["job_id"])
        assert line["service.name"] == "worker", line
        assert re.fullmatch(r"[0-9a-f]{32}", line["trace.id"]), line
        span = _job_span(line["trace.id"])
        assert (span["span_id"], span["service"]) == (line["span.id"], "worker"), span
        trace_ids.add(line["trace.id"])
    assert len(trace_ids) == 3  # a trace of its own per job


def test_a_child_runs_start_request_moves_its_updated_at(manager: Manager, params: Params) -> None:
    parent = manager.run("dist_start_parent", params(total=40, per_job=20, via="destination"))
    assert manager.wait(parent)["state"] == "completed"

    rows = wait_children(manager, parent, runs=2)
    assert {r["status"] for r in rows} == {"started"}, rows
    for row in rows:
        updated = datetime.fromisoformat(row["updated_at"])
        # The database's clock; started_at is the manager's (same host: a second of slack)
        assert updated >= datetime.fromisoformat(row["started_at"]) - timedelta(seconds=1), row
        assert updated >= datetime.fromisoformat(row["created_at"]) - timedelta(seconds=1), row
