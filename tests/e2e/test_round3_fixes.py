"""E2E: the round-3/4 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round3_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. ``start_pipeline(records=<dict | str>)`` fails the job that asked, naming the mistake
   (00dff3c); a ``/run`` the manager refuses answers 422 through the API's run route with
   the manager's reason and no ``execution_id``;
2. the API's ``/executions/{id}/status`` counts deduplicated jobs as completed, and a
   record without its ``dedup_key`` field fails its job saying so (1d1afc4);
3. a credential in a URL's query inside a job's error is masked in
   ``/executions/{id}/errors`` (e1f492b);
4. a request httpx refuses to send (a newline in the token or a header, an ``ftp://``
   URL) fails once, naming the error type only (0dd3e77);
5. ``elastic_source``: a misspelt ``window_mode`` (e015bb5) and a missing index
   (29826dd, a ``SourceError`` "Failed to plan jobs") fail the run at planning;
6. the API's run route refuses an undeclared query parameter, a JSON body to a
   query-only pipeline and a misspelt body field, and nothing runs (ef3b5a3);
7. ``POST /dlq/jobs/{id}/dispatch`` answers ``execution_ids == [execution_id]`` (e198b83);
8. ``id_based_api_source`` skipping a 404 id logs ``ids_not_found`` (b87af9b);
9. the job message lists ``builtins.TimeoutError`` once in ``metadata.job_retry.retry_on``
   (b2b948a);
10. the pipelines of this round, declared as 0f7a9de / 5330244 / 9b44853 require, load
    with no problem reported.

8 reads the services' logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round2_fixes.py`` does.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
R3_PIPELINES = (
    "e2e_r3_start_child",
    "e2e_r3_start_bad_records",
    "e2e_r3_dedup",
    "e2e_r3_leaky",
    "e2e_r3_bad_request",
    "e2e_r3_elastic",
    "e2e_r3_query_only",
    "e2e_r3_ids_not_found",
    "e2e_r3_job_retry_defaults",
)


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        assert http.get("/health").status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any], **extra: Any) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params, **extra})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _errors(manager: httpx.Client, execution_id: str) -> httpx.Response:
    response = manager.get(f"/executions/{execution_id}/errors")
    assert response.status_code == 200, response.text
    return response


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


def _executions_of(manager: httpx.Client, pipeline: str) -> List[str]:
    rows = manager.get("/executions", params={"pipeline": pipeline, "limit": 500})
    assert rows.status_code == 200, rows.text
    return [str(r["execution_id"]) for r in rows.json()]


def _log_line(event: str, execution_id: str, timeout: float = 40) -> Dict[str, Any]:
    """The first log line with ``event.action == event`` for the execution, as shipped to
    the stack's Elasticsearch (the handler ships in batches, so it is polled)."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {ELASTICSEARCH_URL}"
    return dict(hits[0]["_source"])


# ---------------------------------------------------------------------------
# 1. start_pipeline(records=<dict | str>); a run the manager refuses
# ---------------------------------------------------------------------------


class TestStartPipelineRecords:
    @pytest.mark.parametrize(
        "scenario,expected",
        [
            (
                "dict",
                "start_pipeline('e2e_r3_start_child'): records must be a list of records, "
                "got dict (wrap one record in a list: records=[record])",
            ),
            (
                "str",
                "start_pipeline('e2e_r3_start_child'): records must be a list of records, got str",
            ),
        ],
    )
    def test_records_that_are_not_a_list_fail_the_job_that_asked(
        self, manager: httpx.Client, scenario: str, expected: str
    ) -> None:
        run = _run_key("startbad")
        children_before = _executions_of(manager, "e2e_r3_start_child")

        execution_id = _start(
            manager, "e2e_r3_start_bad_records", {"run": run, "scenario": scenario}
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        assert job["state"] == "failed", job
        assert expected in (job["error_message"] or ""), job
        assert job["attempts"] == 1, job  # a PipelineStartError is a ValueError: not retried
        assert _gaps(run, "out") == []  # the job never reached its destination
        assert _gaps(run, "child") == []
        assert _executions_of(manager, "e2e_r3_start_child") == children_before


class TestApiRunRefusedByTheManager:
    def test_the_managers_reason_comes_back_with_no_execution_id(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("refused")
        before = _executions_of(manager, "e2e_r3_start_child")

        # The API's body model takes an empty list; the manager refuses it.
        response = api.post(
            _run_path(api, "e2e_r3_start_child"), params={"run": run}, json={"records": []}
        )

        assert response.status_code == 422, response.text
        detail = response.json()["detail"]
        assert "execution_id" not in detail, detail  # no execution exists under it
        assert "Parameter 'records' must not be empty" in detail["error"], detail
        assert "ReflowManager HTTP error" not in detail["error"], detail
        assert "reflow-manager" not in detail["error"], detail  # not the internal address
        assert _executions_of(manager, "e2e_r3_start_child") == before
        assert _gaps(run, "child") == []


# ---------------------------------------------------------------------------
# 2. deduplicated jobs in the API's status; a missing dedup_key field
# ---------------------------------------------------------------------------


class TestDedupStatus:
    def test_a_fully_deduplicated_run_reads_as_all_jobs_completed(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("dedup")

        first = _wait(manager, _start(manager, "e2e_r3_dedup", {"run": run}))
        assert first["state"] == "completed", first
        assert sorted(r["body"]["order_id"] for r in _gaps(run, "dedup")) == [1, 2, 3]

        execution_id = _start(manager, "e2e_r3_dedup", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert sorted(j["state"] for j in _jobs(manager, execution_id)) == [
            "deduplicated",
            "deduplicated",
        ]
        assert stats["deduplicated_jobs"] == 2, stats  # counted from the jobs
        status = api.get(f"/executions/{execution_id}/status")
        assert status.status_code == 200, status.text
        body = status.json()
        # It read 0 completed jobs and a 0% success rate.
        assert (body["total_jobs"], body["completed_jobs"]) == (2, 2), body
        assert body["success_rate"] == 1.0, body
        assert body["failed_jobs"] == 0, body
        assert len(_gaps(run, "dedup")) == 3  # nothing sent again

    def test_a_record_without_its_dedup_key_field_fails_naming_it(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("dedupkey")

        execution_id = _start(manager, "e2e_r3_dedup", {"run": run, "scenario": "missing_key"})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        message = job["error_message"] or ""
        assert "dedup_key 'order_id': a record has no field 'order_id'" in message, job
        assert "no running event loop" not in (job.get("error_traceback") or ""), job
        assert _gaps(run, "dedup") == []  # checked before the send


# ---------------------------------------------------------------------------
# 3. a credential in a URL's query inside an error
# ---------------------------------------------------------------------------


class TestQueryCredentialsInErrors:
    def test_a_url_in_the_job_error_message_has_its_credential_masked(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("leakstep")
        secret = f"R3LEAK{uuid.uuid4().hex[:10]}"

        execution_id = _start(
            manager, "e2e_r3_leaky", {"run": run, "scenario": "step", "leak_value": secret}
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        assert len(_gaps(run, "leak")) == 1  # the step really called the URL
        response = _errors(manager, execution_id)
        (error,) = response.json()
        assert "404 Not Found" in error["error_message"], error
        assert "?status=404&api_key=***" in error["error_message"], error
        assert secret not in response.text

    def test_a_url_in_the_stored_traceback_has_its_credential_masked(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("leakdest")
        secret = f"R3LEAK{uuid.uuid4().hex[:10]}"

        execution_id = _start(
            manager, "e2e_r3_leaky", {"run": run, "scenario": "destination", "leak_value": secret}
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        assert len(_gaps(run, "leak")) == 1  # a 404 is not retried
        response = _errors(manager, execution_id)
        (error,) = response.json()
        assert "HTTP 404 Not Found" in error["error_message"], error
        # httpx's HTTPStatusError, in the chain, quotes the request URL.
        assert "?status=404&api_key=***" in (error["error_traceback"] or ""), error
        assert secret not in response.text


# ---------------------------------------------------------------------------
# 4. a request httpx refuses to send
# ---------------------------------------------------------------------------


class TestRequestsHttpxRefuses:
    @pytest.mark.parametrize(
        "scenario,expected",
        [
            ("token_newline", "Invalid request: LocalProtocolError"),
            ("header_newline", "Invalid request: LocalProtocolError"),
            ("bad_scheme", "Invalid request: UnsupportedProtocol"),
        ],
    )
    def test_it_fails_once_naming_only_the_error_type(
        self, manager: httpx.Client, scenario: str, expected: str
    ) -> None:
        run = _run_key("badreq")
        hidden = f"R3HIDDEN{uuid.uuid4().hex[:10]}"

        execution_id = _start(
            manager, "e2e_r3_bad_request", {"run": run, "scenario": scenario, "hidden": hidden}
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        message = job["error_message"] or ""
        assert expected in message, job
        assert hidden not in message, job  # httpx quotes the header value
        # The destination retries three times; a permanent error is sent once.
        assert not (job.get("stats") or {}).get("step_retries"), job
        assert job["attempts"] == 1, job
        (error,) = _errors(manager, execution_id).json()
        assert hidden not in (error["error_message"] or ""), error
        assert _gaps(run, "bad") == []


# ---------------------------------------------------------------------------
# 5. elastic_source: window_mode, a missing index
# ---------------------------------------------------------------------------


class TestElasticPlanningErrors:
    @pytest.mark.parametrize("scenario", ["literal", "template"])
    def test_a_misspelt_window_mode_fails_the_run(
        self, manager: httpx.Client, scenario: str
    ) -> None:
        run = _run_key("esmode")

        execution_id = _start(
            manager, "e2e_r3_elastic", {"run": run, "scenario": scenario, "window_mode": "rnage"}
        )
        stats = _wait(manager, execution_id)

        # It used to run as a snapshot.
        assert stats["state"] == "failed", stats
        expected = "elastic_source: window_mode must be 'snapshot' or 'range', got 'rnage'"
        assert expected in (stats.get("error_message") or ""), stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "es") == []

    def test_a_missing_index_fails_planning_with_a_source_error(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("esmissing")
        index = f"e2e-r3-no-such-index-{uuid.uuid4().hex[:8]}"

        execution_id = _start(manager, "e2e_r3_elastic", {"run": run, "index": index})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert "Source 'elasticsearch' error: Failed to plan jobs:" in message, stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "es") == []


# ---------------------------------------------------------------------------
# 6. the API's run route refuses what the pipeline does not declare
# ---------------------------------------------------------------------------


class TestApiRunRouteRefusesUndeclared:
    def test_declared_query_parameters_run(self, manager: httpx.Client, api: httpx.Client) -> None:
        run = _run_key("query")

        response = api.post(
            _run_path(api, "e2e_r3_query_only"), params={"run": run, "flavour": "spicy"}
        )

        assert response.status_code == 200, response.text
        stats = _wait(manager, str(response.json()["execution_id"]))
        assert stats["state"] == "completed", stats
        assert [r["body"]["flavour"] for r in _gaps(run, "q")] == ["spicy"]

    def test_an_undeclared_query_parameter_is_422_naming_it(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("typo")
        before = _executions_of(manager, "e2e_r3_query_only")

        response = api.post(
            _run_path(api, "e2e_r3_query_only"), params={"run": run, "flavor": "spicy"}
        )

        assert response.status_code == 422, response.text
        detail = response.json()["detail"]
        assert detail["error"] == "unknown query parameter(s) ['flavor']", detail
        assert {"flavour", "run"} <= set(detail["declared_parameters"]), detail
        time.sleep(2)
        assert _executions_of(manager, "e2e_r3_query_only") == before
        assert _gaps(run, "q") == []

    def test_a_json_body_to_a_query_only_pipeline_is_422(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("body")
        before = _executions_of(manager, "e2e_r3_query_only")

        response = api.post(
            _run_path(api, "e2e_r3_query_only"), params={"run": run}, json={"flavour": "spicy"}
        )

        assert response.status_code == 422, response.text
        detail = response.json()["detail"]
        assert detail["error"] == (
            "this pipeline takes no request body; pass its parameters in the query string "
            "(?flavour=...)"
        ), detail
        time.sleep(2)
        assert _executions_of(manager, "e2e_r3_query_only") == before
        assert _gaps(run, "q") == []

    def test_a_misspelt_body_field_is_422(self, manager: httpx.Client, api: httpx.Client) -> None:
        run = _run_key("bodytypo")
        before = _executions_of(manager, "e2e_r3_start_child")

        response = api.post(
            _run_path(api, "e2e_r3_start_child"),
            params={"run": run},
            json={"records": [{"id": 1}], "recods": [{"id": 2}]},
        )

        assert response.status_code == 422, response.text
        assert "recods" in response.text
        time.sleep(2)
        assert _executions_of(manager, "e2e_r3_start_child") == before
        assert _gaps(run, "child") == []


# ---------------------------------------------------------------------------
# 7. DLQ: dispatching one job lists its execution
# ---------------------------------------------------------------------------


def test_dispatching_one_dlq_job_lists_its_execution(manager: httpx.Client) -> None:
    run = _run_key("dlq")
    created = manager.post(
        "/dlq/schedule",
        json={
            "job_payload": {"run": run},
            "pipeline_name": "e2e_r3_query_only",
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
        stats = _wait(manager, str(body["execution_id"]))
        assert stats["state"] == "completed", stats
        assert len(_gaps(run, "q")) == 1
    finally:
        manager.delete(f"/dlq/jobs/{job_id}")  # 400 once dispatched


# ---------------------------------------------------------------------------
# 8. id_based_api_source: ids not found
# ---------------------------------------------------------------------------


def test_an_id_that_answers_404_is_skipped_and_logged(manager: httpx.Client) -> None:
    run = _run_key("ids")

    execution_id = _start(manager, "e2e_r3_ids_not_found", {"run": run})
    stats = _wait(manager, execution_id)

    assert stats["state"] == "completed", stats
    assert sorted(r["body"]["data"]["id"] for r in _gaps(run, "ids")) == [1, 2]
    (job,) = _jobs(manager, execution_id)
    assert job["stats"]["records_input"] == 2, job  # one record fewer than ids asked
    line = _log_line("ids_not_found", execution_id)
    assert (line["ids_not_found"], line["ids_requested"]) == (1, 3), line
    assert "100000" not in line["message"], line  # a count, never the ids


# ---------------------------------------------------------------------------
# 9. job_retry's retry_on on the wire
# ---------------------------------------------------------------------------


def test_the_job_message_lists_timeout_error_once(manager: httpx.Client) -> None:
    run = _run_key("jobretry")

    execution_id = _start(manager, "e2e_r3_job_retry_defaults", {"run": run})
    stats = _wait(manager, execution_id)

    assert stats["state"] == "completed", stats
    (job,) = _jobs(manager, execution_id)
    job_retry = job["job_payload"]["metadata"]["job_retry"]
    retry_on = list(job_retry["retry_on"])
    # asyncio.TimeoutError is TimeoutError since 3.11: it was listed twice.
    assert retry_on.count("builtins.TimeoutError") == 1, retry_on
    assert len(retry_on) == len(set(retry_on)), retry_on
    never = list(job_retry["never_retry"])
    assert len(never) == len(set(never)), never
    assert len(_gaps(run, "jr")) == 1


# ---------------------------------------------------------------------------
# 10. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R3_PIPELINES) <= names, sorted(set(R3_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round3_fixes" in line or "e2e_r3" in line]
    assert problems == [], problems
