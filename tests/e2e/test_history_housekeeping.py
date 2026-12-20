"""E2E: the history prerequisites on the real stack (ui/STATUS.md, batch 3 item 2).

- A job's log lines in Elasticsearch carry ECS ``trace.id`` / ``span.id``, the ids of
  the spans the service exported (to the mock HTTP server's OTLP receiver, as to a
  collector: ``OTEL_EXPORTER_OTLP_ENDPOINT`` from scripts/e2e_lib.sh).
- ``pipeline_starts.updated_at`` moves when the poller starts a child run.
- The retention sweep keeps an execution with failed jobs for
  ``FAILED_EXECUTION_RETENTION_HOURS`` and takes the others, with their children's
  start requests, but keeps one whose child request is still pending (logged). It
  sweeps when the manager starts, so that test restarts it (serial).
"""

import os
import re
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import httpx
import pytest
from sqlalchemy import Connection, create_engine, text
from sqlalchemy.orm import sessionmaker

from tests.e2e.clickhouse_history import wait_for_watermark
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_kafka_down_at_start import ELASTICSEARCH_URL, _log_line
from tests.e2e.test_reflow_manager import DATABASE_URL
from tests.e2e.test_start_pipeline import _children, _run, _wait

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_HTTP_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MANAGER_CONTAINER = os.getenv("E2E_MANAGER_CONTAINER", "reflofy-e2e-reflow-manager")


def _kept_line_since(moment: datetime, timeout: float = 60) -> Dict[str, Any]:
    """The manager's executions_kept_for_child_runs line logged after ``moment``."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": "executions_kept_for_child_runs"}},
                {"range": {"@timestamp": {"gte": moment.isoformat()}}},
            ]
        }
    }
    deadline = time.time() + timeout
    while time.time() < deadline:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(
            f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search",
            json={"query": query, "size": 1},
            timeout=10,
        )
        hits = response.json()["hits"]["hits"] if response.status_code == 200 else []
        if hits:
            return dict(hits[0]["_source"])
        time.sleep(1)
    raise AssertionError("no executions_kept_for_child_runs line after the restart")


@pytest.fixture(scope="module")
def client(check_reflow_manager: Any) -> Any:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


def _spans_of(trace_id: str, timeout: float = 45) -> List[Dict[str, str]]:
    """The spans of one trace the receiver got (the exporter sends every 5 s)."""
    deadline = time.time() + timeout
    spans: List[Dict[str, str]] = []
    while time.time() < deadline:
        response = httpx.get(
            f"{MOCK_HTTP_URL}/v1/traces/received", params={"trace_id": trace_id}, timeout=10
        )
        assert response.status_code == 200, response.text
        spans = response.json()["spans"]
        if any(s["name"] == "process_job" for s in spans):
            return spans
        time.sleep(1)
    raise AssertionError(f"no process_job span of trace {trace_id} exported: {spans}")


def test_a_jobs_log_lines_carry_the_ids_of_the_spans_it_exported(client: httpx.Client) -> None:
    execution = _run(client, "e2e_start_parent")
    assert _wait(client, execution)["state"] == "completed"

    line = _log_line("job_completed", execution)
    trace_id, span_id = line["trace.id"], line["span.id"]
    assert re.fullmatch(r"[0-9a-f]{32}", trace_id), line
    assert re.fullmatch(r"[0-9a-f]{16}", span_id), line
    assert not any(key.startswith("otel") for key in line)  # the old otelTraceID fields

    spans = _spans_of(trace_id)
    job_span = [s for s in spans if s["name"] == "process_job"]
    assert [s["span_id"] for s in job_span] == [span_id]  # the line is the job span's


def _at(value: str) -> datetime:
    return datetime.fromisoformat(value)


def test_a_start_requests_updated_at_moves_when_it_is_started(client: httpx.Client) -> None:
    parent = _run(client, "e2e_start_parent")
    assert _wait(client, parent)["state"] == "completed"

    for run in _children(client, parent):
        assert run["status"] == "started", run
        # Set by the database when the poller changed the row (started_at is the
        # manager's clock, on the same host here: a second of slack).
        assert _at(run["updated_at"]) >= _at(run["started_at"]) - timedelta(seconds=1), run
        assert _at(run["updated_at"]) >= _at(run["created_at"]) - timedelta(seconds=1), run


def _restart_manager(kill: bool = False) -> None:
    """Restart the manager container; ``kill``: no time to stop (``-t 0``), as a crash."""
    stop = ["-t", "0"] if kill else []
    subprocess.run(
        ["docker", "restart", *stop, MANAGER_CONTAINER],
        check=True,
        capture_output=True,
        timeout=120,
    )
    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            if httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(POLL_INTERVAL)
    raise AssertionError("the manager did not come back")


def test_the_retention_sweep_keeps_a_run_with_failed_jobs(client: httpx.Client) -> None:
    from reflowfy.store.models import Execution, Job, PipelineStart

    tag = uuid.uuid4().hex[:8]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    # Defaults: 24 h for a run, 168 h for a run with a failed job.
    runs = {
        f"ret-ok-{tag}": (30, ["completed"]),
        f"ret-failed-{tag}": (30, ["completed", "failed"]),
        f"ret-failed-old-{tag}": (200, ["failed"]),
        f"ret-waiting-{tag}": (30, ["completed"]),  # its child request stays pending
    }
    engine = create_engine(DATABASE_URL)
    session = sessionmaker(bind=engine)()
    holder: Optional[Connection] = None
    try:
        for execution_id, (hours, job_states) in runs.items():
            session.add(
                Execution(
                    execution_id=execution_id,
                    pipeline_name="e2e_retention",
                    state="failed" if "failed" in job_states else "completed",
                    created_at=now - timedelta(hours=hours + 1),
                    completed_at=now - timedelta(hours=hours),
                    plan_complete=True,
                )
            )
            for i, state in enumerate(job_states):
                session.add(
                    Job(
                        job_id=f"{execution_id}-{i}",
                        execution_id=execution_id,
                        job_payload={},
                        state=state,
                    )
                )
        session.add(
            PipelineStart(
                execution_id=f"ret-child-{tag}",
                parent_execution_id=f"ret-ok-{tag}",
                parent_job_id=f"ret-ok-{tag}-0",
                pipeline_name="e2e_start_child",
                params={},
                status="started",
            )
        )
        session.add(
            PipelineStart(
                execution_id=f"ret-pending-{tag}",
                parent_execution_id=f"ret-waiting-{tag}",
                parent_job_id=f"ret-waiting-{tag}-0",
                pipeline_name="e2e_no_such_pipeline",  # the poller fails it once free
                params={},
                status="pending",
            )
        )
        session.commit()
        # Held pending through the sweep: the poller claims FOR UPDATE SKIP LOCKED, so it
        # passes this row by, while the sweep's plain read still sees it pending.
        holder = engine.connect()
        holder.begin()
        holder.execute(
            text("SELECT 1 FROM pipeline_starts WHERE execution_id = :id FOR UPDATE"),
            {"id": f"ret-pending-{tag}"},
        )
        # With analytics on, the sweep keeps a run until the sync is past it (its history
        # copied, test_analytics_history.py). On a fresh stack nothing is yet: wait.
        session.expire_all()
        newest_start = max(
            s.updated_at
            for s in session.query(PipelineStart).filter(
                PipelineStart.execution_id.in_([f"ret-child-{tag}", f"ret-pending-{tag}"])
            )
        )
        wait_for_watermark(DATABASE_URL, "executions", now - timedelta(hours=30))
        wait_for_watermark(DATABASE_URL, "pipeline_starts", newest_start)
        restarted_at = datetime.now(timezone.utc)

        _restart_manager()  # the sweeper sweeps once at start

        deadline = time.time() + 60
        while time.time() < deadline:
            session.expire_all()
            if session.get(Execution, f"ret-ok-{tag}") is None:
                break
            time.sleep(POLL_INTERVAL)
        session.expire_all()
        left = {
            e.execution_id
            for e in session.query(Execution).filter(Execution.execution_id.like(f"ret-%{tag}"))
        }
        assert left == {f"ret-failed-{tag}", f"ret-waiting-{tag}"}
        jobs = {j.job_id for j in session.query(Job).filter(Job.job_id.like(f"ret-%{tag}-%"))}
        assert jobs == {f"ret-failed-{tag}-0", f"ret-failed-{tag}-1", f"ret-waiting-{tag}-0"}
        assert session.get(PipelineStart, f"ret-child-{tag}") is None
        assert session.get(PipelineStart, f"ret-pending-{tag}") is not None
        kept = _kept_line_since(restarted_at)
        assert kept["executions_kept"] >= 1, kept
    finally:
        if holder is not None:
            holder.close()  # rolls back: the delete below would wait for this lock
        session.query(Job).filter(Job.job_id.like(f"ret-%{tag}-%")).delete(
            synchronize_session=False
        )
        session.query(Execution).filter(Execution.execution_id.like(f"ret-%{tag}")).delete(
            synchronize_session=False
        )
        session.query(PipelineStart).filter(
            PipelineStart.execution_id.in_([f"ret-child-{tag}", f"ret-pending-{tag}"])
        ).delete(synchronize_session=False)
        session.commit()
        session.close()
        engine.dispose()
