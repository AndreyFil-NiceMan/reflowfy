"""E2E checks for behaviours the coverage map claimed with no e2e test of their own.

1. ``PATCH /executions/{id}/state`` (force-fail, cancel) answers with the job counters
   read from the jobs table: a running execution's own counters are 0 until a
   checkpoint (``e2e_r2_counters``, one-record jobs at one a second);
2. a run that ends with a job neither finished nor pending says so on the row:
   ``Only X of M jobs finished; see /executions/<id>/stats``. A job is ended
   ``cancelled`` while the run goes on (as a worker's ``record_rate_stopped`` does), here
   by writing it in the stack's Postgres while the run is paused;
3. both services' OpenAPI documents mark ``/health`` and ``/metrics`` as needing no token;
4. the API's ``GET /pipelines`` lists a project file that failed to import with the
   password of a URL in its error hidden. The stack's project is healthy (its listing has
   no problem, ``test_core_fixes.py``), so this runs the API's own app on a project
   holding a broken file in a subprocess (measured by the e2e gate like the CLI runs);
5. a mixed ``Literal["auto", 1, 2]`` parameter (``e2e_r32e_mixed``): ``?level=2`` through
   the API reaches the run as the int choice, an int sent to the manager's ``/run`` is
   accepted, ``"auto"`` stays text, and a value that is no choice is a 422.
"""

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

REPO = Path(__file__).resolve().parents[2]
# The stack's Postgres (the manager's database) as the tests reach it.
DATABASE_URL = (
    os.getenv("E2E_DATABASE_URL")
    or os.getenv("SQL_CONNECTION_URL")
    or "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
COUNTERS = "e2e_r2_counters"
MIXED = "e2e_r32e_mixed"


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
    return f"r32e-{name}-{uuid.uuid4().hex[:8]}"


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


def _wait_completed(manager: httpx.Client, execution_id: str, at_least: int) -> Dict[str, Any]:
    deadline = time.time() + 60
    stats = _stats(manager, execution_id)
    while stats["jobs_completed"] < at_least and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        stats = _stats(manager, execution_id)
    assert stats["state"] == "running" and stats["jobs_completed"] >= at_least, stats
    return stats


def _job_states(manager: httpx.Client, execution_id: str) -> List[str]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return [j["state"] for j in response.json()]


def _settled(manager: httpx.Client, execution_id: str, timeout: float = 60) -> Dict[str, Any]:
    """Stats once no job is dispatched or running (a pause lets those finish)."""
    time.sleep(2)  # the loop checks the state about once a second
    deadline = time.time() + timeout
    states: List[str] = []
    while time.time() < deadline:
        states = _job_states(manager, execution_id)
        if "dispatched" not in states and "running" not in states:
            return _stats(manager, execution_id)
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"jobs still in flight after {timeout}s: {states}")


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


# ---------------------------------------------------------------------------
# 1. PATCH /executions/{id}/state answers with live counts
# ---------------------------------------------------------------------------


class TestStateRouteLiveCounts:
    def test_a_force_fail_answers_with_the_jobs_completed_so_far(
        self, manager: httpx.Client
    ) -> None:
        execution_id = _start(manager, COUNTERS, {"run": _run_key("ff")}, rate_limit=60)
        try:
            before = _wait_completed(manager, execution_id, at_least=2)

            response = manager.patch(
                f"/executions/{execution_id}/state",
                json={"state": "failed", "error_message": "r32e force-fail"},
            )

            assert response.status_code == 200, response.text
            body = response.json()
            assert (body["state"], body["error_message"]) == ("failed", "r32e force-fail")
            # The row's own counter is written at drive-loop checkpoints only (0 while
            # running): the answer counts the jobs table.
            assert body["jobs_completed"] >= before["jobs_completed"] >= 2, (body, before)
            assert body["jobs_dispatched"] >= body["jobs_completed"], body
        finally:
            manager.post(f"/executions/{execution_id}/cancel")  # 409 once finished

    def test_a_cancel_through_the_state_route_answers_with_the_jobs_completed_so_far(
        self, manager: httpx.Client
    ) -> None:
        execution_id = _start(manager, COUNTERS, {"run": _run_key("cx")}, rate_limit=60)
        try:
            before = _wait_completed(manager, execution_id, at_least=2)

            response = manager.patch(
                f"/executions/{execution_id}/state", json={"state": "cancelled"}
            )

            assert response.status_code == 200, response.text
            body = response.json()
            assert body["state"] == "cancelled"
            assert body["jobs_completed"] >= before["jobs_completed"] >= 2, (body, before)
        finally:
            manager.post(f"/executions/{execution_id}/cancel")


# ---------------------------------------------------------------------------
# 2. "Only X of M jobs finished"
# ---------------------------------------------------------------------------


def _cancel_one_pending_job(execution_id: str) -> str:
    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as connection:
            job_id = connection.execute(
                text(
                    "UPDATE jobs SET state = 'cancelled' WHERE job_id = ("
                    " SELECT job_id FROM jobs WHERE execution_id = :id AND state = 'pending'"
                    " ORDER BY job_id LIMIT 1) AND state = 'pending' RETURNING job_id"
                ),
                {"id": execution_id},
            ).scalar()
    finally:
        engine.dispose()
    assert job_id, f"no pending job of {execution_id} to end"
    return str(job_id)


def test_a_run_that_ends_with_a_job_neither_finished_nor_pending_says_only_x_of_m_finished(
    manager: httpx.Client,
) -> None:
    execution_id = _start(manager, COUNTERS, {"run": _run_key("only"), "jobs": 8}, rate_limit=60)
    try:
        _wait_completed(manager, execution_id, at_least=1)
        paused = manager.post(f"/executions/{execution_id}/pause")
        assert paused.status_code == 200, paused.text
        settled = _settled(manager, execution_id)
        assert settled["state"] == "paused", settled
        assert "pending" in _job_states(manager, execution_id)

        cancelled_job = _cancel_one_pending_job(execution_id)

        resumed = manager.post(f"/executions/{execution_id}/resume")
        assert resumed.status_code == 200, resumed.text
        manager.patch(f"/executions/{execution_id}/rate-limit", json={"rate_limit": 0})
        stats = _wait(manager, execution_id)
    finally:
        manager.post(f"/executions/{execution_id}/cancel")  # 409 once finished

    assert stats["state"] == "failed", stats
    assert (stats["total_jobs"], stats["jobs_completed"], stats["jobs_failed"]) == (8, 7, 0)
    assert stats["error_message"] == (
        f"Only 7 of 8 jobs finished; see /executions/{execution_id}/stats"
    ), stats
    jobs = manager.get(f"/executions/{execution_id}/jobs").json()
    assert [j["job_id"] for j in jobs if j["state"] == "cancelled"] == [cancelled_job]


# ---------------------------------------------------------------------------
# 3. /health and /metrics need no token in the OpenAPI documents
# ---------------------------------------------------------------------------


def test_health_and_metrics_need_no_token_in_both_served_openapi_documents(
    manager: httpx.Client, api: httpx.Client
) -> None:
    for client, guarded in ((manager, "/executions"), (api, "/pipelines")):
        schema = client.get("/openapi.json").json()
        assert schema["security"] == [{"bearerAuth": []}]
        for path in ("/health", "/metrics"):
            operations = schema["paths"][path]
            assert operations and all(op["security"] == [] for op in operations.values()), (
                path,
                operations,
            )
        # Any other route keeps the global bearer requirement.
        assert "security" not in schema["paths"][guarded]["get"], schema["paths"][guarded]
        # And the service serves them without one, as the document says.
        assert client.get("/health").status_code == 200
        assert client.get("/metrics").status_code == 200


# ---------------------------------------------------------------------------
# 4. the API's listed problems hide URL passwords
# ---------------------------------------------------------------------------

#: The API's app (its real lifespan: logging, discovery, routes) on the project in the
#: working directory; prints the problems of its GET /pipelines.
LIST_PROBLEMS = """
import json
from fastapi.testclient import TestClient
from reflowfy.api.app import create_app

with TestClient(create_app()) as client:
    response = client.get("/pipelines")
print("RESULT " + json.dumps({"status": response.status_code, "body": response.json()}))
"""

#: A fake credential; never a real one.
FAKE_PASSWORD = "notreal-r32e-pw"

BROKEN_FILE = f"""
raise RuntimeError("could not connect to postgresql://r32e:{FAKE_PASSWORD}@db:5432/x")
"""


def test_the_api_lists_a_file_that_failed_to_import_with_its_url_password_hidden(
    tmp_path: Path,
) -> None:
    package = tmp_path / "r32e_project_pipelines"
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "broken.py").write_text(BROKEN_FILE)
    env = {k: v for k, v in os.environ.items() if k not in ("REFLOWFY_API_TOKEN",)}
    env.update(
        PIPELINE_MODULE=package.name,
        PYTHONPATH=os.pathsep.join([str(REPO), str(tmp_path)]),
        LOG_DESTINATION="stdout",
        LOG_JSON="true",
    )
    # The e2e gate measures subprocesses it is told about (as tests/cli/conftest.py does).
    if os.environ.get("E2E_CLI_COVERAGE_RCFILE"):
        env["COVERAGE_PROCESS_START"] = os.environ["E2E_CLI_COVERAGE_RCFILE"]

    done = subprocess.run(
        [sys.executable, "-c", LIST_PROBLEMS],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )

    lines = [line for line in done.stdout.splitlines() if line.startswith("RESULT ")]
    assert done.returncode == 0 and lines, done.stdout + done.stderr
    result = json.loads(lines[-1][len("RESULT ") :])
    assert result["status"] == 200, result
    problems = result["body"]["problems"]
    broken = [line for line in problems if "broken" in line]
    assert len(broken) == 1, problems
    assert "RuntimeError" in broken[0], broken
    assert "postgresql://r32e:***@db:5432/x" in broken[0], broken
    assert FAKE_PASSWORD not in json.dumps(result["body"])


# ---------------------------------------------------------------------------
# 5. a mixed Literal choice
# ---------------------------------------------------------------------------


class TestMixedChoice:
    def test_an_int_choice_typed_as_text_in_the_query_string_reaches_the_run_as_the_int(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        response = api.post(_run_path(api, MIXED), params={"level": "2"})

        # "2" is not the choice 2 to pydantic: every int choice Swagger offered was a 422.
        assert response.status_code == 200, response.text
        stats = _wait(manager, str(response.json()["execution_id"]))
        assert stats["state"] == "completed", stats
        assert stats["runtime_params"]["level"] == 2, stats["runtime_params"]
        assert isinstance(stats["runtime_params"]["level"], int)

    def test_the_text_choice_of_a_mixed_literal_stays_text(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        response = api.post(_run_path(api, MIXED), params={"level": "auto"})

        assert response.status_code == 200, response.text
        stats = _wait(manager, str(response.json()["execution_id"]))
        assert stats["state"] == "completed", stats
        assert stats["runtime_params"]["level"] == "auto", stats["runtime_params"]

    def test_the_manager_takes_an_int_choice_of_a_parameter_typed_str(
        self, manager: httpx.Client
    ) -> None:
        # A mixed Literal is typed str: the manager refused 1 as "must be str, got int".
        execution_id = _start(manager, MIXED, {"level": 1})

        stats = _wait(manager, execution_id)
        assert stats["state"] == "completed", stats
        assert stats["runtime_params"]["level"] == 1, stats["runtime_params"]

    def test_a_value_that_is_no_choice_is_a_422(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        through_api = api.post(_run_path(api, MIXED), params={"level": "3"})
        assert through_api.status_code == 422, through_api.text

        to_manager = manager.post(
            "/run", json={"pipeline_name": MIXED, "runtime_params": {"level": 3}}
        )
        assert to_manager.status_code == 422, to_manager.text
