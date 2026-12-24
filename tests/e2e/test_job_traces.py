"""E2E: a job's trace, from the fetch to each destination, and which jobs keep theirs.

The stack keeps half of the ordinary jobs' traces (``REFLOWFY_TRACE_SAMPLE_RATIO=0.5``,
scripts/e2e_lib.sh), every failed job's and every one of 5 s or more; the services export
to the collector, which copies them to the mock HTTP server's OTLP receiver. A job's row says whether its trace was kept, so the two are compared.
"""

import json
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

import httpx
import pytest

from tests.e2e.received_traces import attribute, children, job_traces, root, wait_for_span
from tests.e2e.test_history_housekeeping import _line_since, _restart_manager
from tests.e2e.test_start_pipeline import _children, _wait

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
JOBS, FAILING, SLOW, DROPPED, WIDE, RETRIED = 20, 7, 3, 11, 13, 17

Run = Tuple[List[Dict[str, Any]], Dict[str, List[Dict[str, Any]]]]


@pytest.fixture(scope="module")
def client(check_reflow_manager: Any) -> Any:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


@pytest.fixture(scope="module")
def run(client: httpx.Client) -> Run:
    """One run of 20 jobs, the 7th failing: its job rows and the traces received."""
    params: Dict[str, Any] = {"run": f"traces-{uuid.uuid4().hex[:8]}", "jobs": JOBS}
    params.update(
        fail_job=FAILING, slow_job=SLOW, drop_job=DROPPED, wide_job=WIDE, retry_job=RETRIED
    )
    response = client.post("/run", json={"pipeline_name": "e2e_traces", "runtime_params": params})
    assert response.status_code == 202, response.text
    execution = response.json()["execution_id"]
    assert _wait(client, execution)["state"] == "failed"  # one job failed
    jobs = client.get(f"/executions/{execution}/jobs", params={"limit": 100}).json()
    assert len(jobs) == JOBS
    return jobs, job_traces(jobs)


def _numbered(run: Run, number: int) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """The job of that number, and its trace (one that is always kept)."""
    jobs, traces = run
    [job] = [j for j in jobs if j["job_payload"]["metadata"]["runtime_params"]["number"] == number]
    assert job["stats"]["trace_kept"] is True, job["stats"]
    return job, traces[job["job_id"]]


def test_some_ordinary_jobs_are_kept_and_the_row_says_which(run: Run) -> None:
    jobs, traces = run
    ordinary = [j for j in jobs if j["state"] == "completed" and _seconds(j) < 5]
    assert len(ordinary) == JOBS - 4
    kept = [j for j in ordinary if j["job_id"] in traces]
    # Half on average; all 16 the same way is one run in 32 000.
    assert 0 < len(kept) < len(ordinary)
    assert len({j["stats"]["trace_id"] for j in jobs}) == JOBS  # a trace of its own each


def _seconds(job: Dict[str, Any]) -> float:
    return float(job["stats"]["duration_seconds"])


def test_the_failed_jobs_trace_is_there_and_names_the_step(run: Run) -> None:
    job, spans = _numbered(run, FAILING)
    assert job["state"] == "failed"
    failed = {s["name"]: s["attributes"].get("exception.type") for s in spans if s["failed"]}
    assert failed == {"transform e2e_traces_batch": "ValueError", "process_job": "ValueError"}
    assert "secret-value" not in json.dumps(spans)


def test_a_dropped_job_reads_as_neither_a_success_nor_a_failure(run: Run) -> None:
    job, spans = _numbered(run, DROPPED)
    assert job["stats"]["skip_reason"] == "secret-value"  # the row has it, the trace does not
    assert "secret-value" not in json.dumps(spans)
    top = root(spans)
    assert (attribute(top, "outcome"), top["failed"]) == ("skipped", False)
    by_name = {s["name"]: s for s in spans}
    assert attribute(by_name["transform e2e_traces_batch"], "stopped_by") == "SkipJob"
    # 29 bad records, each a retry and a failure: 20 events, the rest counted.
    check = by_name["transform e2e_traces_check"]
    assert (len(check["events"]), attribute(check, "events_dropped")) == (20, 38)


def test_past_the_cap_a_job_keeps_its_steps_and_counts_the_rest(run: Run) -> None:
    _, spans = _numbered(run, WIDE)
    names = [s["name"] for s in spans]
    # 27 sends, 20 held (REFLOWFY_TRACE_MAX_BUFFERED_SPANS); destination.send ends last.
    assert names.count("send ApiDestination") == 20
    assert attribute(root(spans), "spans_dropped") == 7
    assert "destination.send" in children(spans, root(spans))
    [route] = [s for s in spans if s["name"] == "route e2e_traces_router"]
    assert [(e["name"], e["error_type"]) for e in route["events"]] == [
        ("record_failed", "KeyError")
    ]
    assert "secret-value" not in json.dumps(spans)


def test_a_retried_jobs_failed_run_can_still_be_found(run: Run) -> None:
    """The row's trace_id is its last run's; the failed one's is in its error_history."""
    jobs, _ = run
    [job] = [j for j in jobs if j["stats"].get("retry_count")]
    assert job["state"] == "completed"
    [failure] = job["stats"]["error_history"]
    assert failure["trace_id"] != job["stats"]["trace_id"]
    spans = wait_for_span(failure["trace_id"], "process_job")
    [top] = [s for s in spans if s["name"] == "process_job"]
    assert (top["failed"], attribute(top, "job_id")) == (True, job["job_id"])


def test_a_job_stopped_by_a_cancel_did_not_fail(client: httpx.Client) -> None:
    """Paced at 600 records/min and cancelled after 5 s: kept because it was slow."""
    params = {"run": f"traces-{uuid.uuid4().hex[:8]}", "count": 200, "batch_size": 200}
    body = {"pipeline_name": "e2e_record_rate_test", "runtime_params": params}
    execution = client.post("/run", json=body).json()["execution_id"]
    deadline = time.time() + 60
    while time.time() < deadline:
        if client.get(f"/executions/{execution}/stats").json().get("jobs_running"):
            break
        time.sleep(0.2)
    time.sleep(6)
    assert client.post(f"/executions/{execution}/cancel").status_code == 200
    deadline = time.time() + 60
    while time.time() < deadline:
        [job] = client.get(f"/executions/{execution}/jobs").json()
        if (job["stats"] or {}).get("trace_id"):
            break
        time.sleep(0.2)
    assert (job["state"], job["stats"]["trace_kept"]) == ("cancelled", True), job["stats"]
    spans = job_traces([job])[job["job_id"]]
    assert attribute(root(spans), "outcome") == "record_rate_stopped"
    assert [s["name"] for s in spans if s["failed"]] == []


def test_a_kept_job_shows_every_step(run: Run) -> None:
    job, spans = _numbered(run, SLOW)
    top = root(spans)
    assert children(spans, top) == [
        "source.fetch",
        "record_type.validate",
        "transform e2e_traces_check",
        "transform e2e_traces_declined",
        "transform e2e_traces_batch",
        "route fan_out",
        "dedup",
        "destination.health_check",
        "destination.send",
    ]
    # The row says the same of every job, kept or not.
    assert [s["step"] for s in job["stats"]["timeline"]] == children(spans, top)
    by_name = {s["name"]: s for s in spans}
    assert (attribute(top, "outcome"), attribute(top, "job_id")) == ("completed", job["job_id"])

    check = by_name["transform e2e_traces_check"]
    assert [attribute(check, k) for k in ("records_in", "records_out", "records_skipped")] == [
        5,
        3,
        2,
    ]
    assert [e["name"] for e in check["events"]] == ["retry", "record_failed"]
    assert attribute(by_name["transform e2e_traces_declined"], "mode") == "skipped"

    sends = [s for s in spans if s["parent_id"] == by_name["destination.send"]["span_id"]]
    assert sorted(s["name"] for s in sends) == [
        "send ApiDestination",
        "send ApiDestination",
        "send KafkaDestination",
        "send PipelineDestination",
    ]
    assert {attribute(s, "topic") for s in sends} == {None, "e2e-traces"}
    assert {attribute(s, "target_pipeline") for s in sends} == {None, "e2e_start_child"}
    # The optional destination failed after its retry; the job completed.
    [down] = [s for s in sends if s["failed"]]
    assert attribute(down, "optional") is True
    assert "retry" in [e["name"] for e in down["events"]]
    assert attribute(down, "host") == "reflofy-e2e-mock-http"
    assert top["failed"] is False and "secret-value" not in json.dumps(spans)


def test_every_row_times_its_steps_whether_or_not_its_trace_was_kept(run: Run) -> None:
    jobs, _ = run
    unkept = [j for j in jobs if not j["stats"]["trace_kept"]]
    assert unkept
    for job in unkept:
        steps = {s["step"]: s for s in job["stats"]["timeline"]}
        assert steps["source.fetch"]["records_out"] == 5
        assert (steps["dedup"]["records_in"], steps["dedup"]["records_out"]) == (3, 3)
        assert not any(s.get("failed") for s in steps.values())
        last = job["stats"]["timeline"][-1]
        assert last["step"] == "destination.send" and last["duration_ms"] > 0
        assert last["start_ms"] + last["duration_ms"] <= _seconds(job) * 1000 + 50


def test_the_row_names_the_step_a_job_failed_in(run: Run, client: httpx.Client) -> None:
    job, _ = _numbered(run, FAILING)
    assert _failed_steps(job) == ["transform e2e_traces_batch"]
    modes = {s["step"]: s.get("mode") for s in job["stats"]["timeline"]}
    assert modes["transform e2e_traces_declined"] == "skipped"  # it did not run

    params = {"run": f"traces-{uuid.uuid4().hex[:8]}", "jobs": 2, "sick_job": 1, "lost_job": 2}
    body = {"pipeline_name": "e2e_traces", "runtime_params": params}
    execution = client.post("/run", json=body).json()["execution_id"]
    assert _wait(client, execution)["state"] == "failed"
    jobs = client.get(f"/executions/{execution}/jobs").json()
    by_number = {j["job_payload"]["metadata"]["runtime_params"]["number"]: j for j in jobs}
    assert _failed_steps(by_number[1]) == ["destination.health_check"]
    sick = by_number[1]["stats"]
    assert (sick["records_output"], sick["error_type"]) == (0, "DestinationUnhealthy")  # not sent
    # The retry's error is the last of the history, which is how the console counts attempts.
    assert [e["type"] for e in sick["error_history"]] == ["DestinationUnhealthy"] * 2
    # define_destination raised: no step, and the error names the hook.
    assert _failed_steps(by_number[2]) == []
    assert "define_destination" in by_number[2]["error_message"]


def _failed_steps(job: Dict[str, Any]) -> List[str]:
    return [s["step"] for s in job["stats"]["timeline"] if s.get("failed")]


def test_every_job_links_to_the_runs_plan(run: Run, client: httpx.Client) -> None:
    jobs, traces = run
    carrier = {j["job_payload"]["metadata"]["traceparent"] for j in jobs}
    [traceparent] = carrier
    _, trace_id, span_id, _ = traceparent.split("-")
    assert {tuple(root(spans)["links"]) for spans in traces.values()} == {
        (f"{trace_id}-{span_id}",)
    }
    [plan] = [s for s in wait_for_span(trace_id, "plan") if s["name"] == "plan"]
    assert (plan["span_id"], attribute(plan, "jobs_planned")) == (span_id, JOBS)


def test_a_plan_cut_short_by_a_cancel_says_so(client: httpx.Client) -> None:
    params = {"run": f"traces-{uuid.uuid4().hex[:8]}", "jobs": 60, "plan_seconds": 0.5}
    body = {"pipeline_name": "e2e_traces", "runtime_params": params}
    execution = client.post("/run", json=body).json()["execution_id"]
    deadline = time.time() + 60
    while time.time() < deadline:
        if client.get(f"/executions/{execution}/stats").json()["state"] == "running":
            break
        time.sleep(0.2)
    assert client.post(f"/executions/{execution}/cancel").status_code == 200
    plan = _plan_of(execution)
    assert (attribute(plan, "aborted"), plan["failed"]) == (True, False)
    assert attribute(plan, "jobs_planned") is None


def _plan_of(execution_id: str) -> Dict[str, Any]:
    base = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
    deadline = time.time() + 60
    while time.time() < deadline:
        for span in httpx.get(f"{base}/v1/traces/received", timeout=30).json()["spans"]:
            if span["name"] == "plan" and attribute(span, "execution_id") == execution_id:
                return dict(span)
        time.sleep(1)
    raise AssertionError(f"no plan span of {execution_id}")


def test_a_child_runs_plan_links_to_the_job_that_asked(run: Run, client: httpx.Client) -> None:
    job, _ = _numbered(run, SLOW)
    [child] = _children(client, job["execution_id"])
    assert _wait(client, child["execution_id"])["state"] == "completed"
    jobs = client.get(f"/executions/{child['execution_id']}/jobs", params={"limit": 100}).json()
    trace_id = jobs[0]["job_payload"]["metadata"]["traceparent"].split("-")[1]
    [plan] = [s for s in wait_for_span(trace_id, "plan") if s["name"] == "plan"]
    [link] = plan["links"]
    asked = job["stats"]["trace_id"]
    [process_job] = [s for s in wait_for_span(asked, "process_job") if s["name"] == "process_job"]
    assert link == f"{asked}-{process_job['span_id']}"


def test_the_probes_make_no_spans(client: httpx.Client) -> None:
    """The compose health checks alone would fill the collector."""
    for _ in range(150):  # one request in ten is sampled
        assert client.get("/health").status_code == 200
        assert client.get("/metrics").status_code == 200
        assert client.get("/schedules").status_code == 200
    time.sleep(6)  # one export round
    base = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
    names = {s["name"] for s in httpx.get(f"{base}/v1/traces/received", timeout=30).json()["spans"]}
    assert any(n.startswith("GET /schedules") for n in names), names
    assert not {n for n in names if n.startswith(("GET /health", "GET /metrics"))}, names


def test_the_manager_says_what_it_keeps_and_flushes_when_it_stops(client: httpx.Client) -> None:
    since = datetime.now(timezone.utc)
    _restart_manager()
    line = _line_since("tracing_enabled", since)
    assert (line["sample_ratio"], line["slow_job_seconds"]) == (0.5, 5)
    assert _line_since("tracing_flushed", since)["service.name"] == "reflow-manager"
