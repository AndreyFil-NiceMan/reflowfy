"""The round-3/4 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round3_fixes_pipelines.py``.

1. ``start_pipeline(records=<dict | str>)`` fails the worker's job naming the mistake, and
   starts nothing (00dff3c); a ``/run`` the manager refuses answers 422 through the API's
   run route with the manager's reason and no ``execution_id``;
2. a fully deduplicated run reads as all jobs completed in the API's
   ``/executions/{id}/status``; a record without its ``dedup_key`` field fails its job
   saying so (1d1afc4);
3. a credential in a URL's query inside a job's error, as the worker stored it, is
   masked in ``/executions/{id}/errors`` (e1f492b);
4. a request httpx refuses to send fails once on the worker, naming the type only
   (0dd3e77);
5. ``elastic_source``: a misspelt ``window_mode`` fails the run (e015bb5); a missing index
   fails planning with a ``SourceError`` (29826dd) — with ``E2E_DIST_ES_INTERNAL_URL``
   pointing at the stack's Elasticsearch, or with none reachable (a connection error is
   wrapped the same way);
6. the API's run route refuses an undeclared query parameter, a JSON body to a
   query-only pipeline and a misspelt body field (ef3b5a3);
7. ``POST /dlq/jobs/{id}/dispatch`` answers ``execution_ids == [execution_id]`` and the
   workers run it (e198b83);
8. ``id_based_api_source`` on a worker skips a 404 id and logs ``ids_not_found``
   (b87af9b), read from the logs the stack ships to Elasticsearch
   (``E2E_DIST_LOGS_ES_URL``, index ``reflowfy-logs-*``);
9. the Kafka job message lists ``builtins.TimeoutError`` once in
   ``metadata.job_retry.retry_on`` (b2b948a);
10. this round's pipelines (declared as 0f7a9de / 5330244 / 9b44853 require) load on the
    API with no problem reported.
"""

import os
import subprocess
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once, job_states

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")
# The workers' output (the stack's workers log to stdout, not Elasticsearch): every
# reflofy-e2e-worker* container's by default.
WORKER_LOGS_CMD = os.getenv(
    "E2E_DIST_WORKER_LOGS_CMD",
    "for c in $(docker ps --format '{{.Names}}' | grep reflofy-e2e-worker); "
    'do docker logs --since 10m "$c" 2>&1; done',
)
TERMINAL = ("completed", "failed", "cancelled")
R3_PIPELINES = (
    "dist_r3_start_child",
    "dist_r3_start_bad_records",
    "dist_r3_dedup",
    "dist_r3_leaky",
    "dist_r3_bad_request",
    "dist_r3_elastic",
    "dist_r3_query_only",
    "dist_r3_ids_not_found",
    "dist_r3_job_retry_defaults",
)

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


def _executions_of(manager: Manager, pipeline: str) -> List[str]:
    response = manager.http.get("/executions", params={"pipeline": pipeline, "limit": 500})
    assert response.status_code == 200, response.text
    return [str(r["execution_id"]) for r in response.json()]


def _started_by_this_test(
    manager: Manager, pipeline: str, before: List[str], run: str, parent: str = ""
) -> List[str]:
    """Executions of ``pipeline`` created since ``before`` that belong to this test: its
    ``run`` param, or ``parent`` as their parent. Other tests run the same pipelines at
    the same time (``-n 12 --dist load``), so a plain before/after count races them."""
    mine = []
    for execution in set(_executions_of(manager, pipeline)) - set(before):
        stats = manager.stats(execution)
        if (stats.get("runtime_params") or {}).get("run") == run or (
            parent and stats.get("parent_execution_id") == parent
        ):
            mine.append(execution)
    return mine


def _errors(manager: Manager, execution: str) -> httpx.Response:
    response = manager.http.get(f"/executions/{execution}/errors")
    assert response.status_code == 200, response.text
    return response


def _log_line(event: str, execution_id: str, timeout: float = 40) -> Dict[str, Any]:
    """The first ``event`` log line of the execution shipped to Elasticsearch."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout  # the log handler ships in batches
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(
            f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json={"query": query, "size": 1}, timeout=10
        )
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {LOGS_ES_URL}"
    return dict(hits[0]["_source"])


# --------------------------------------------------------------------------------
# 1. start_pipeline(records=<dict | str>); a run the manager refuses
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,expected",
    [
        (
            "dict",
            "start_pipeline('dist_r3_start_child'): records must be a list of records, "
            "got dict (wrap one record in a list: records=[record])",
        ),
        (
            "str",
            "start_pipeline('dist_r3_start_child'): records must be a list of records, got str",
        ),
    ],
)
def test_start_pipeline_records_that_are_not_a_list_fail_the_job(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    children_before = _executions_of(manager, "dist_r3_start_child")

    execution = manager.run("dist_r3_start_bad_records", params(scenario=scenario))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    (job,) = manager.jobs(execution)
    assert expected in (job["error_message"] or ""), job
    assert job["attempts"] == 1, job
    assert sink.ids(channel) == []
    time.sleep(3)  # the start poller runs every 2 s: a child would show by now
    started = _started_by_this_test(
        manager, "dist_r3_start_child", children_before, channel, parent=execution
    )
    assert started == []


def test_a_run_the_manager_refuses_answers_its_reason_with_no_execution_id(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    before = _executions_of(manager, "dist_r3_start_child")

    response = api.post(
        _run_path(api, "dist_r3_start_child"), params=params(), json={"records": []}
    )

    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert "execution_id" not in detail, detail  # no execution exists under it
    assert "Parameter 'records' must not be empty" in detail["error"], detail
    assert "ReflowManager HTTP error" not in detail["error"], detail
    assert _started_by_this_test(manager, "dist_r3_start_child", before, channel) == []
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. deduplicated jobs in the API's status; a missing dedup_key field
# --------------------------------------------------------------------------------


def test_a_fully_deduplicated_run_reads_as_all_jobs_completed(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    first = manager.wait(manager.run("dist_r3_dedup", params()), states=TERMINAL, timeout=120)
    assert first["state"] == "completed", first
    assert_exactly_once(sink, channel, [1, 2, 3])

    execution = manager.run("dist_r3_dedup", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert job_states(manager, execution) == {"deduplicated": 2}
    assert stats["deduplicated_jobs"] == 2, stats
    status = api.get(f"/executions/{execution}/status")
    assert status.status_code == 200, status.text
    body = status.json()
    # It read 0 completed jobs and a 0% success rate.
    assert (body["total_jobs"], body["completed_jobs"], body["failed_jobs"]) == (2, 2, 0), body
    assert body["success_rate"] == 1.0, body
    assert_exactly_once(sink, channel, [1, 2, 3])  # nothing sent again


def test_a_record_without_its_dedup_key_field_fails_naming_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r3_dedup", params(scenario="missing_key"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    (job,) = manager.jobs(execution)
    expected = "dedup_key 'order_id': a record has no field 'order_id'"
    assert expected in (job["error_message"] or ""), job
    assert sink.ids(channel) == []  # checked before the send


# --------------------------------------------------------------------------------
# 3. a credential in a URL's query inside a job's error
# --------------------------------------------------------------------------------


def test_a_url_in_a_workers_error_message_has_its_credential_masked(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    secret = f"R3LEAK{uuid.uuid4().hex[:10]}"

    execution = manager.run("dist_r3_leaky", params(scenario="step", leak_value=secret))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    response = _errors(manager, execution)
    (error,) = response.json()
    assert "404 Not Found" in error["error_message"], error
    assert "?api_key=***" in error["error_message"], error
    assert secret not in response.text
    assert sink.ids(channel) == []


def test_a_url_in_a_workers_stored_traceback_has_its_credential_masked(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    secret = f"R3LEAK{uuid.uuid4().hex[:10]}"
    sink.rules(channel, fail_next=1, fail_status=404)

    execution = manager.run("dist_r3_leaky", params(scenario="destination", leak_value=secret))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    response = _errors(manager, execution)
    (error,) = response.json()
    assert "HTTP 404 Not Found" in error["error_message"], error
    # httpx's HTTPStatusError, in the chain, quotes the request URL.
    assert "?api_key=***" in (error["error_traceback"] or ""), error
    assert secret not in response.text
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. a request httpx refuses to send
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,expected",
    [
        ("token_newline", "Invalid request: LocalProtocolError"),
        ("header_newline", "Invalid request: LocalProtocolError"),
        ("bad_scheme", "Invalid request: UnsupportedProtocol"),
    ],
)
def test_a_request_httpx_refuses_fails_once_naming_only_the_type(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    hidden = f"R3HIDDEN{uuid.uuid4().hex[:10]}"

    execution = manager.run("dist_r3_bad_request", params(scenario=scenario, hidden=hidden))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    (job,) = manager.jobs(execution)
    message = job["error_message"] or ""
    assert expected in message, job
    assert hidden not in message, job  # httpx quotes the header value
    # Three attempts allowed; a permanent error is sent once.
    assert not (job.get("stats") or {}).get("step_retries"), job
    assert job["attempts"] == 1, job
    (error,) = _errors(manager, execution).json()
    assert hidden not in (error["error_message"] or ""), error
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 5. elastic_source: window_mode, a missing index
# --------------------------------------------------------------------------------


def test_a_misspelt_window_mode_fails_the_run(
    manager: Manager, sink: Sink, channel: str, es_params: Params
) -> None:
    execution = manager.run("dist_r3_elastic", es_params(window_mode="rnage"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats  # it used to run as a snapshot
    expected = "elastic_source: window_mode must be 'snapshot' or 'range', got 'rnage'"
    assert expected in (stats.get("error_message") or ""), stats
    assert manager.jobs(execution) == []
    assert sink.ids(channel) == []


def test_a_missing_index_fails_planning_with_a_source_error(
    manager: Manager, sink: Sink, channel: str, es_params: Params
) -> None:
    index = f"dist-r3-no-such-index-{uuid.uuid4().hex[:8]}"

    execution = manager.run("dist_r3_elastic", es_params(index=index))
    stats = manager.wait(execution, states=TERMINAL, timeout=180)

    assert stats["state"] == "failed", stats
    message = stats.get("error_message") or ""
    assert "Source 'elasticsearch' error: Failed to plan jobs:" in message, stats
    assert manager.jobs(execution) == []
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 6. the API's run route refuses what the pipeline does not declare
# --------------------------------------------------------------------------------


def test_declared_query_parameters_run_on_the_workers(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    response = api.post(_run_path(api, "dist_r3_query_only"), params=params(flavour="spicy"))

    assert response.status_code == 200, response.text
    stats = manager.wait(str(response.json()["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1])
    assert [b["meta"]["flavour"] for b in sink.batches(channel)] == ["spicy"]


def test_an_undeclared_query_parameter_is_422_naming_it(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    before = _executions_of(manager, "dist_r3_query_only")

    response = api.post(_run_path(api, "dist_r3_query_only"), params=params(flavor="spicy"))

    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert detail["error"] == "unknown query parameter(s) ['flavor']", detail
    assert {"flavour", "run", "sink_url"} <= set(detail["declared_parameters"]), detail
    time.sleep(2)
    assert _started_by_this_test(manager, "dist_r3_query_only", before, channel) == []
    assert sink.ids(channel) == []


def test_a_json_body_to_a_query_only_pipeline_is_422(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    before = _executions_of(manager, "dist_r3_query_only")

    response = api.post(
        _run_path(api, "dist_r3_query_only"), params=params(), json={"flavour": "spicy"}
    )

    assert response.status_code == 422, response.text
    assert response.json()["detail"]["error"] == (
        "this pipeline takes no request body; pass its parameters in the query string "
        "(?flavour=...)"
    )
    time.sleep(2)
    assert _started_by_this_test(manager, "dist_r3_query_only", before, channel) == []
    assert sink.ids(channel) == []


def test_a_misspelt_body_field_is_422(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    before = _executions_of(manager, "dist_r3_start_child")

    response = api.post(
        _run_path(api, "dist_r3_start_child"),
        params=params(),
        json={"records": [{"id": 1}], "recods": [{"id": 2}]},
    )

    assert response.status_code == 422, response.text
    assert "recods" in response.text
    time.sleep(2)
    assert _started_by_this_test(manager, "dist_r3_start_child", before, channel) == []
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 7. DLQ: dispatching one job lists its execution
# --------------------------------------------------------------------------------


def test_dispatching_one_dlq_job_lists_its_execution(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    created = manager.post(
        "/dlq/schedule",
        json={
            "job_payload": params(),
            "pipeline_name": "dist_r3_query_only",
            "delay_minutes": 120,  # never due: only the dispatch below starts it
        },
    )
    assert created.status_code == 201, created.text
    job_id = created.json()["id"]
    try:
        response = manager.post(f"/dlq/jobs/{job_id}/dispatch")

        assert response.status_code == 200, response.text
        body = response.json()
        assert body["dispatched_count"] == 1, body
        assert body["execution_ids"] == [body["execution_id"]], body  # it answered []
        stats = manager.wait(str(body["execution_id"]), states=TERMINAL, timeout=120)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, channel, [1])
    finally:
        manager.http.delete(f"/dlq/jobs/{job_id}")  # 400 once dispatched


# --------------------------------------------------------------------------------
# 8. id_based_api_source: ids not found
# --------------------------------------------------------------------------------


def test_an_id_that_answers_404_is_skipped_and_logged_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    sink.api_rules(channel, missing_ids=[3])

    execution = manager.run("dist_r3_ids_not_found", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2])
    (job,) = manager.jobs(execution)
    assert job["stats"]["records_input"] == 2, job  # one record fewer than ids asked
    line = _worker_log_line("ids_not_found", execution)
    assert "1 of 3 id(s) not found (HTTP 404), skipped" in line, line


def _worker_log_line(event: str, execution_id: str, timeout: float = 30) -> str:
    """The first worker output line of ``event`` for the execution."""
    deadline = time.time() + timeout
    while True:
        output = subprocess.run(
            WORKER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
        ).stdout
        for line in output.splitlines():
            if f"event={event}" in line and f"execution_id={execution_id}" in line:
                return line
        assert time.time() < deadline, f"no {event} line for {execution_id} in the workers' output"
        time.sleep(1)


# --------------------------------------------------------------------------------
# 9. job_retry's retry_on on the wire
# --------------------------------------------------------------------------------


def test_the_kafka_job_message_lists_timeout_error_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r3_job_retry_defaults", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1])
    (job,) = manager.jobs(execution)
    job_retry = job["job_payload"]["metadata"]["job_retry"]
    retry_on = list(job_retry["retry_on"])
    # asyncio.TimeoutError is TimeoutError since 3.11: it was listed twice.
    assert retry_on.count("builtins.TimeoutError") == 1, retry_on
    assert len(retry_on) == len(set(retry_on)), retry_on
    never = list(job_retry["never_retry"])
    assert len(never) == len(set(never)), never


# --------------------------------------------------------------------------------
# 10. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R3_PIPELINES) <= names, sorted(set(R3_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round3_fixes" in line or "dist_r3" in line]
    assert problems == [], problems
