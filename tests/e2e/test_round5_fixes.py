"""E2E: the round-5 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round5_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. the manager's ``/run`` of a PushPipeline that declares a parameter does not warn that
   ``records`` is undeclared (a5acc16); a misspelt parameter still is;
2. a record without its ``dedup_key`` field fails its job, the field quoted once, not in
   ``KeyError``'s extra double quotes (b57e79e);
3. ``GET /executions/{id}/jobs`` masks a URL password inside ``error_traceback``; a header
   value with a newline, on an ``api_destination`` or an ``id_based_api_source``, fails
   the job and the stored traceback does not hold the value (2ec48fc);
4. a batch transformation that returns None fails its job naming the step and the
   forgotten ``return records`` (1ca6034);
5. ``define_transformations`` that drops or replaces a step that already ran fails the job
   naming that step and ``define_transformations of pipeline '<name>'`` (aa873c7);
6. an ``api_destination`` whose URL answers HEAD with 501 is healthy and its records arrive
   (8bbc349); one answering 503 fails the job, and the ``health_check_failed`` log carries
   the status and the probe (815b989). The mock's ``/gaps`` HEAD answers ``?head_status=``;
7. this round's pipelines load with no problem reported.

6 reads the services' logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round3_fixes.py`` does.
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
R5_PIPELINES = (
    "e2e_r5_push",
    "e2e_r5_dedup",
    "e2e_r5_traceback",
    "e2e_r5_header_newline",
    "e2e_r5_forgets_return",
    "e2e_r5_shrink",
    "e2e_r5_health",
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


def _post_run(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return dict(resp.json())


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    return str(_post_run(manager, pipeline, params)["execution_id"])


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        response = manager.get(f"/executions/{execution_id}/stats")
        assert response.status_code == 200, response.text
        stats = dict(response.json())
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _jobs_response(manager: httpx.Client, execution_id: str) -> httpx.Response:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return response


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    return list(_jobs_response(manager, execution_id).json())


def _errors(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/errors")
    assert response.status_code == 200, response.text
    return list(response.json())


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _failed_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a one-job pipeline that must fail; its job row."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == "failed", stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == "failed", job
    return job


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
# 1. a push run is not told its records are undeclared
# ---------------------------------------------------------------------------


class TestPushRunWarnings:
    def test_a_push_run_with_a_declared_parameter_has_no_warning(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("push")

        accepted = _post_run(
            manager,
            "e2e_r5_push",
            {"run": run, "tag": "W", "records": [{"id": 1}, {"id": 2}, {"id": 3}]},
        )

        # It answered "parameters not declared by the pipeline (ignored): ['records']".
        assert "warnings" not in accepted, accepted
        stats = _wait(manager, str(accepted["execution_id"]))
        assert stats["state"] == "completed", stats
        bodies = sorted((r["body"]["id"], r["body"]["tag"]) for r in _gaps(run, "push"))
        assert bodies == [(1, "W"), (2, "W"), (3, "W")]

    def test_a_misspelt_parameter_is_still_named_and_records_are_not(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("pushtypo")

        accepted = _post_run(
            manager, "e2e_r5_push", {"run": run, "tga": "W", "records": [{"id": 1}]}
        )

        assert accepted.get("warnings") == [
            "parameters not declared by the pipeline (ignored): ['tga']"
        ], accepted
        stats = _wait(manager, str(accepted["execution_id"]))
        assert stats["state"] == "completed", stats
        assert [r["body"]["tag"] for r in _gaps(run, "push")] == ["none"]  # the default


# ---------------------------------------------------------------------------
# 2. a missing dedup_key field, quoted once
# ---------------------------------------------------------------------------


class TestDedupKeyMissing:
    def test_the_error_names_the_field_without_extra_quotes(self, manager: httpx.Client) -> None:
        run = _run_key("dedupkey")

        job = _failed_job(manager, "e2e_r5_dedup", {"run": run})

        # str(KeyError(msg)) quoted the whole message: "\"dedup_key 'sku': ...\"".
        assert job["error_message"] == "dedup_key 'sku': a record has no field 'sku'", job
        assert job["attempts"] == 1, job  # a KeyError: not retried
        assert _gaps(run, "dedup") == []  # checked before the send


# ---------------------------------------------------------------------------
# 3. credentials and header values in stored tracebacks
# ---------------------------------------------------------------------------


class TestTracebacks:
    def test_the_jobs_route_masks_a_url_password_in_the_traceback(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("tbmask")
        password = "R5PW" + run.replace("-", "")

        execution_id = _start(manager, "e2e_r5_traceback", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        response = _jobs_response(manager, execution_id)
        (job,) = response.json()
        traceback = job["error_traceback"] or ""
        # /errors masked it; /jobs returned the traceback as stored.
        assert "postgresql://reflow:***@db:5432/app" in traceback, job
        assert "postgresql://reflow:***@db:5432/app" in (job["error_message"] or ""), job
        assert password not in response.text
        assert _gaps(run, "tb") == []

    @pytest.mark.parametrize(
        "scenario,expected",
        [
            ("destination", "Invalid request: LocalProtocolError"),
            ("source", "LocalProtocolError"),
        ],
    )
    def test_a_header_value_with_a_newline_is_not_in_the_stored_traceback(
        self, manager: httpx.Client, scenario: str, expected: str
    ) -> None:
        run = _run_key("hdr")
        hidden = f"R5HIDDEN{uuid.uuid4().hex[:10]}"

        job = _failed_job(
            manager, "e2e_r5_header_newline", {"run": run, "scenario": scenario, "hidden": hidden}
        )

        message = job["error_message"] or ""
        traceback = job["error_traceback"] or ""
        assert expected in message, job
        assert hidden not in message, job
        assert traceback, job  # a traceback is stored...
        # ...without httpx's error chained in it, which quoted the header value.
        assert hidden not in traceback, traceback
        (error,) = _errors(manager, str(job["execution_id"]))
        assert hidden not in (error["error_traceback"] or ""), error
        assert job["attempts"] == 1, job
        assert _gaps(run, "hdr") == []


# ---------------------------------------------------------------------------
# 4. a batch step that returns None
# ---------------------------------------------------------------------------


class TestBatchStepReturnsNone:
    def test_the_job_fails_naming_the_step(self, manager: httpx.Client) -> None:
        run = _run_key("none")

        job = _failed_job(manager, "e2e_r5_forgets_return", {"run": run})

        message = job["error_message"] or ""
        assert "Transformation 'e2e_r5_forgets_return' failed:" in message, job
        assert (
            "returned NoneType; a batch transformation returns a list of records "
            "(did it forget `return records`?)"
        ) in message, job
        # It failed later with "object of type 'NoneType' has no len()".
        assert "has no len()" not in message, job
        assert _gaps(run, "none") == []


# ---------------------------------------------------------------------------
# 5. define_transformations drops or replaces a step that ran
# ---------------------------------------------------------------------------


class TestAppendOnlyViolation:
    @pytest.mark.parametrize(
        "scenario,expected",
        [
            (
                "shrink",
                "Transformation 'e2e_r5_first' failed: define_transformations of pipeline "
                "'e2e_r5_shrink' returned 0 step(s) after 1 had run; the list may only grow",
            ),
            (
                "replace",
                "Transformation 'e2e_r5_first' failed: define_transformations of pipeline "
                "'e2e_r5_shrink' changed step 1 from 'e2e_r5_first' to 'e2e_r5_second' "
                "after it had run",
            ),
        ],
    )
    def test_the_error_names_the_step_and_the_pipelines_hook(
        self, manager: httpx.Client, scenario: str, expected: str
    ) -> None:
        run = _run_key("shrink")

        job = _failed_job(manager, "e2e_r5_shrink", {"run": run, "scenario": scenario})

        message = job["error_message"] or ""
        assert expected in message, job
        # It named the pipeline as if it were the transformation.
        assert "Transformation 'e2e_r5_shrink'" not in message, job
        assert _gaps(run, "shrink") == []


# ---------------------------------------------------------------------------
# 6. the destination's health probe: 501 is healthy, 503 is not
# ---------------------------------------------------------------------------


class TestApiHealthProbe:
    def test_a_501_to_head_is_healthy_and_the_records_arrive(self, manager: httpx.Client) -> None:
        run = _run_key("h501")

        execution_id = _start(manager, "e2e_r5_health", {"run": run, "head_status": 501})
        stats = _wait(manager, execution_id)

        # It failed every job with "Destination health check failed".
        assert stats["state"] == "completed", stats
        assert sorted(r["body"]["id"] for r in _gaps(run, "health")) == [1, 2]

    def test_a_503_to_head_fails_the_job_and_logs_the_status(self, manager: httpx.Client) -> None:
        run = _run_key("h503")

        execution_id = _start(manager, "e2e_r5_health", {"run": run, "head_status": 503})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        # The job's error says what the probe saw, not only that it failed.
        assert job["error_message"].startswith("Destination health check failed: "), job
        assert "answered HTTP 503" in job["error_message"], job
        assert _gaps(run, "health") == []  # nothing sent
        line = _log_line("health_check_failed", execution_id)
        assert (line["status_code"], line["probe"]) == (503, "HEAD"), line
        assert "answered HTTP 503" in line["message"], line


# ---------------------------------------------------------------------------
# 7. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R5_PIPELINES) <= names, sorted(set(R5_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round5_fixes" in line or "e2e_r5" in line]
    assert problems == [], problems
