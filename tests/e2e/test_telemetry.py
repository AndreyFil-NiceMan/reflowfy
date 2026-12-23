"""E2E: spans and metrics through the real collector to ClickHouse, read back by the API.

The collector runs the scaffold's own ``otel-collector.yaml`` as a user that may only
INSERT, and copies every span to the mock HTTP server too (``otel-collector.e2e.yaml``),
so what ``/analytics/jobs/{id}/trace`` answers is compared with what the services sent.

- A failed job's trace: the same spans, the same tree, the failed step marked.
- A job that failed, then succeeded on a retry: both runs' traces, each asked for by id.
- A job left out of the sample says so; one that does not exist is a 404.
- A job Postgres purged: its trace is found through the history.
- ``/analytics/system``: the API's and the manager's CPU and memory, scraped.
- The collector refuses spans sent without its token.
"""

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator, List, Tuple

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.clickhouse_history import query, wait_until_copied
from tests.e2e.received_traces import job_traces, wait_for_span
from tests.e2e.test_start_pipeline import _wait

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
DATABASE_URL = os.getenv(
    "SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
COLLECTOR_URL = "http://localhost:4319/v1/traces"
FAILING, RETRIED = 2, 3
#: In a series of scraped values, a scrape that failed.
FAILED_SCRAPE = -1

Job = Dict[str, Any]


@pytest.fixture(scope="module")
def api(check_reflow_manager: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


@pytest.fixture(scope="module")
def jobs(api: httpx.Client) -> List[Job]:
    """One run of 32 jobs: the 2nd fails, the 3rd fails once and is retried."""
    params = {"run": f"telemetry-{uuid.uuid4().hex[:8]}", "jobs": 32}
    params.update(fail_job=FAILING, retry_job=RETRIED)
    body = {"pipeline_name": "e2e_traces", "runtime_params": params}
    with httpx.Client(base_url=MANAGER_URL, timeout=60.0) as manager:
        response = manager.post("/run", json=body)
        assert response.status_code == 202, response.text
        execution = response.json()["execution_id"]
        assert _wait(manager, execution)["state"] == "failed"
        return list(manager.get(f"/executions/{execution}/jobs", params={"limit": 100}).json())


def _numbered(jobs: List[Job], number: int) -> Job:
    [job] = [j for j in jobs if j["job_payload"]["metadata"]["runtime_params"]["number"] == number]
    return job


def _until(read: Callable[[], Dict[str, Any]], ready: Callable[[Any], bool]) -> Dict[str, Any]:
    """The answer once ``ready``; the services export every 5 s, the collector every 1 s."""
    deadline = time.time() + 45
    answer = read()
    while not ready(answer) and time.time() < deadline:
        time.sleep(0.5)
        answer = read()
    return answer


def _trace(api: httpx.Client, job_id: str, **params: str) -> Dict[str, Any]:
    def read() -> Dict[str, Any]:
        response = api.get(f"/analytics/jobs/{job_id}/trace", params=params)
        assert response.status_code == 200, response.text
        return dict(response.json())

    answer = _until(read, lambda a: a["available"])
    assert answer["available"], answer
    return answer


def test_a_failed_jobs_trace_is_what_its_service_sent(api: httpx.Client, jobs: List[Job]) -> None:
    job = _numbered(jobs, FAILING)
    sent = job_traces([job])[job["job_id"]]
    answer = _trace(api, job["job_id"])
    assert answer["traces"] == [{"trace_id": job["stats"]["trace_id"], "error_type": "ValueError"}]
    assert answer["trace_id"] == job["stats"]["trace_id"] and not answer["truncated"]

    spans = answer["spans"]
    assert {(s["span_id"], s["parent_span_id"] or "", s["name"], s["failed"]) for s in spans} == {
        (s["span_id"], "" if s["name"] == "process_job" else s["parent_id"], s["name"], s["failed"])
        for s in sent
    }
    [top] = [s for s in spans if s["name"] == "process_job"]
    assert top["offset_ms"] == 0 and top["attributes"]["job_id"] == job["job_id"]
    assert all(0 <= s["offset_ms"] <= top["duration_ms"] for s in spans)
    [step] = [s for s in spans if s["name"] == "transform e2e_traces_batch"]
    assert step["failed"] and step["attributes"]["exception.type"] == "ValueError"
    [check] = [s for s in spans if s["name"] == "transform e2e_traces_check"]
    assert [e["name"] for e in check["events"]] == ["retry", "record_failed"]
    assert all(check["offset_ms"] <= e["offset_ms"] for e in check["events"])


def test_a_retried_jobs_failed_run_is_asked_for_by_its_trace(
    api: httpx.Client, jobs: List[Job]
) -> None:
    job = _numbered(jobs, RETRIED)
    assert job["state"] == "completed"
    [failure] = job["stats"]["error_history"]
    answer = _trace(api, job["job_id"], trace_id=failure["trace_id"])
    assert answer["traces"][-1] == {
        "trace_id": failure["trace_id"],
        "error_type": failure["type"],
    }
    assert answer["spans"][0]["failed"] is True

    other = api.get(f"/analytics/jobs/{job['job_id']}/trace", params={"trace_id": "0" * 32})
    assert other.status_code == 422 and "one of the job's traces" in other.text


def test_a_job_without_a_trace_says_why(api: httpx.Client, jobs: List[Job]) -> None:
    # 30 ordinary jobs, each kept with a chance of a half: one is left out (the retried one has its
    # failed run's trace either way)
    job = next(
        j for j in jobs if not j["stats"]["trace_kept"] and not j["stats"].get("error_history")
    )
    answer = api.get(f"/analytics/jobs/{job['job_id']}/trace").json()
    assert answer["available"] is False and "not kept" in answer["reason"]
    assert api.get("/analytics/jobs/no-such-job/trace").status_code == 404


def test_a_purged_jobs_trace_is_found_through_the_history(
    api: httpx.Client, jobs: List[Job]
) -> None:
    job = _numbered(jobs, RETRIED)
    live = _trace(api, job["job_id"], trace_id=job["stats"]["error_history"][0]["trace_id"])
    wait_until_copied([job["job_id"]], "job_outcomes", "job_id")
    engine = create_engine(DATABASE_URL)
    with engine.begin() as connection:  # as the retention sweep deletes it
        connection.execute(text("DELETE FROM jobs WHERE job_id = :id"), {"id": job["job_id"]})
    engine.dispose()
    [attempt] = api.get(f"/analytics/jobs/{job['job_id']}").json()["attempts"]
    assert attempt["trace_id"] == job["stats"]["trace_id"]
    assert attempt["error_history"][0]["trace_id"] == live["trace_id"]
    assert _trace(api, job["job_id"], trace_id=live["trace_id"]) == live


def test_system_shows_each_service_as_scraped(api: httpx.Client) -> None:
    def read() -> Dict[str, Any]:
        since = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
        response = api.get("/analytics/system", params={"from": since})
        assert response.status_code == 200, response.text
        return dict(response.json())

    def scraped(answer: Dict[str, Any]) -> bool:
        with_cpu = {p["service"] for p in answer["processes"] if p["cpu_cores"]}
        return {"api", "reflow-manager"} <= with_cpu and bool(answer["dlq_depth"])

    answer = _until(read, scraped)
    assert scraped(answer), answer
    assert answer["available"] is True and answer["step_seconds"] == 60
    for process in answer["processes"]:
        assert process["memory_bytes"][-1]["value"] > 20_000_000, process
        assert all(0 <= p["value"] < 64 for p in process["cpu_cores"]), process
        assert process["logs_dropped"] == 0, process


@pytest.mark.parametrize(
    ("cpu", "dropped", "grown"),
    [
        # A scrape that failed is stored as a 0 flagged "no value": read as one, the process
        # would have used all its CPU time, and dropped all its log lines, again.
        pytest.param([5000, FAILED_SCRAPE, 5003], [40, FAILED_SCRAPE, 41], (3, 1), id="failed"),
        # A process that restarted counts from 0 again: what it counted since is growth.
        pytest.param([5000, 3, 6], [40, 2, 5], (6, 5), id="restarted"),
    ],
)
def test_a_counters_growth(
    api: httpx.Client, cpu: List[float], dropped: List[float], grown: Tuple[int, int]
) -> None:
    """Three scrapes, 30 s apart, the last two in one minute."""
    service = f"scraped-{uuid.uuid4().hex[:8]}"
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=2)

    def store(table: str, metric: str, values: List[float], service: str = service) -> None:
        rows = ", ".join(
            f"(map('service.instance.id', 'p1'), '{service}', '{metric}', "
            f"'{end - timedelta(seconds=90 - 30 * i):%Y-%m-%d %H:%M:%S}', "
            f"{max(value, 0)}, {int(value == FAILED_SCRAPE)})"
            for i, value in enumerate(values)
        )
        columns = "ResourceAttributes, ServiceName, MetricName, TimeUnix, Value, Flags"
        query(f"INSERT INTO otel.{table} ({columns}) VALUES {rows}")

    store("otel_metrics_sum", "process_cpu_seconds_total", cpu)
    store("otel_metrics_sum", "reflowfy_logs_dropped_total", dropped)
    store("otel_metrics_gauge", "process_resident_memory_bytes", [7, 8, FAILED_SCRAPE])
    # Counters and no memory: something else the collector was pointed at, left out.
    store("otel_metrics_sum", "process_cpu_seconds_total", cpu, service=f"{service}-other")
    since = (end - timedelta(minutes=10)).isoformat()
    answer = api.get("/analytics/system", params={"from": since}).json()
    assert f"{service}-other" not in {p["service"] for p in answer["processes"]}
    [process] = [p for p in answer["processes"] if p["service"] == service]
    assert [p["value"] for p in process["cpu_cores"]] == [grown[0] / 60], process
    assert process["logs_dropped"] == grown[1]
    assert [p["value"] for p in process["memory_bytes"]] == [7, 8]


def test_a_job_run_again_by_hand_keeps_the_first_runs_trace(
    api: httpx.Client, jobs: List[Job]
) -> None:
    """/retry-failed clears the job's row; the trace of the run it clears is in the history."""
    job = _numbered(jobs, FAILING)
    first = job["stats"]["trace_id"]
    with httpx.Client(base_url=MANAGER_URL, timeout=60.0) as manager:
        retried = manager.post(f"/executions/{job['execution_id']}/retry-failed")
        assert retried.status_code == 200, retried.text
        _wait(manager, job["execution_id"])
    answer = _trace(api, job["job_id"])
    ids = [t["trace_id"] for t in answer["traces"]]
    assert answer["trace_id"] == ids[0] != first and ids[-1] == first
    assert _trace(api, job["job_id"], trace_id=first)["spans"][0]["failed"] is True


def test_a_range_past_the_history_kept_is_refused(api: httpx.Client) -> None:
    response = api.get("/analytics/system", params={"from": "2020-01-01T00:00:00"})
    assert response.status_code == 422 and "at most 30 days" in response.text


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}])
def test_the_collector_refuses_spans_without_its_token(headers: Dict[str, str]) -> None:
    protobuf = {"Content-Type": "application/x-protobuf"}
    refused = httpx.post(COLLECTOR_URL, content=b"", headers={**protobuf, **headers}, timeout=10)
    assert refused.status_code == 401, refused.text
    token = {"Authorization": "Bearer e2e-token"}
    taken = httpx.post(COLLECTOR_URL, content=b"", headers={**protobuf, **token}, timeout=10)
    assert taken.status_code == 200, taken.text


def test_a_batch_stored_twice_is_read_once(api: httpx.Client, jobs: List[Job]) -> None:
    """As when the collector's insert fails half way and is sent again."""
    job = _numbered(jobs, FAILING)
    before = _trace(api, job["job_id"])
    trace_id = before["trace_id"]
    query(
        f"INSERT INTO otel.otel_traces SELECT * FROM otel.otel_traces WHERE TraceId = '{trace_id}'"
    )
    stored = query(
        "SELECT count() AS n FROM otel.otel_traces WHERE TraceId = {t:String}", t=trace_id
    )
    assert int(stored[0]["n"]) == 2 * len(before["spans"])
    assert _trace(api, job["job_id"]) == before


def test_the_runs_plan_is_a_trace_of_the_managers(jobs: List[Job]) -> None:
    """The plan span reaches the collector too: the manager sends it with the same token."""
    trace_id = jobs[0]["job_payload"]["metadata"]["traceparent"].split("-")[1]
    assert "plan" in [s["name"] for s in wait_for_span(trace_id, "plan")]
