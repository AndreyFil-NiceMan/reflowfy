"""E2E: the services' HTTP surface on the running stack.

- the access log (uvicorn's, in the containers' output) hides a credential passed as a
  query parameter, on the API and on the manager;
- a request body with a misspelt field is a 422, and nothing happens;
- a failed run says why on the execution (``error_message``);
- a run through the API without ``?mode`` uses the manager's ``EXECUTION_MODE`` and says
  which, instead of forcing ``distributed`` (which failed on the local stack);
- ``GET /executions`` on the manager and through the API, ``problems`` on the API's
  ``GET /pipelines``, and the bearer scheme in both OpenAPI documents.

Pipelines: ``e2e_cov_b_required`` (cov_b_manager_pipelines.py, one job to the console)
and ``error_pipeline_test`` (every job fails).

The access-log tests read the containers' output with ``docker logs``
(``E2E_API_CONTAINER`` / ``E2E_MANAGER_CONTAINER``; the stack's names by default).
"""

import os
import shutil
import subprocess
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

API_CONTAINER = os.getenv("E2E_API_CONTAINER", "reflofy-e2e-api")
MANAGER_CONTAINER = os.getenv("E2E_MANAGER_CONTAINER", "reflofy-e2e-reflow-manager")
PIPELINE = "e2e_cov_b_required"
FAILING = "error_pipeline_test"
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as http:
        yield http


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        response = http.get("/health")
        assert response.status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


def _wait(manager: httpx.Client, execution_id: str, timeout: float = 120) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        response = manager.get(f"/executions/{execution_id}/stats")
        if response.status_code == 200:
            stats = dict(response.json())
            if stats["state"] in TERMINAL:
                return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not end within {timeout}s: {stats}")


def _run(manager: httpx.Client, pipeline: str, params: Dict[str, Any], **extra: Any) -> Any:
    response = manager.post(
        "/run", json={"pipeline_name": pipeline, "runtime_params": params, **extra}
    )
    assert response.status_code == 202, response.text
    return response.json()


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


# ----- the access log -----------------------------------------------------------------


def _logs_with(container: str, marker: str, timeout: float = 15) -> str:
    """The container's output once a line holding ``marker`` is in it."""
    assert shutil.which("docker"), "docker is needed to read the services' access log"
    deadline = time.time() + timeout
    output = ""
    while time.time() < deadline:
        result = subprocess.run(
            ["docker", "logs", "--since", "10m", container],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, f"docker logs {container}: {result.stderr}"
        output = result.stdout + result.stderr
        if marker in output:
            return output
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"no access line with {marker!r} in {container}'s output")


def test_a_token_in_the_query_stays_out_of_the_api_access_log(api: httpx.Client) -> None:
    probe = uuid.uuid4().hex
    secret = f"supersecret{uuid.uuid4().hex}"

    response = api.get(
        "/pipelines",
        params={"probe": probe, "token": secret, "dsn": f"postgresql://app:{secret}@db/x"},
    )

    assert response.status_code == 200, response.text
    logs = _logs_with(API_CONTAINER, f"probe={probe}&token=***")
    assert secret not in logs
    assert f"probe={probe}&token=***&dsn=postgresql://app:***@db/x" in logs


def test_a_token_in_the_query_stays_out_of_the_manager_access_log(
    manager: httpx.Client,
) -> None:
    probe = uuid.uuid4().hex
    secret = f"supersecret{uuid.uuid4().hex}"

    response = manager.get("/executions", params={"probe": probe, "api_key": secret, "limit": 1})

    assert response.status_code == 200, response.text
    logs = _logs_with(MANAGER_CONTAINER, f"probe={probe}&api_key=***")
    assert secret not in logs


# ----- request bodies refuse unknown fields ---------------------------------------------


def test_a_run_with_a_misspelt_field_is_a_422_and_starts_nothing(manager: httpx.Client) -> None:
    execution_id = f"e2e-typo-{uuid.uuid4().hex[:8]}"
    response = manager.post(
        "/run",
        json={
            "pipeline_name": PIPELINE,
            "runtime_params": {"needed": "x"},
            "execution_id": execution_id,
            "rate_limt": 10,  # rate_limit, misspelt: it used to run unlimited
        },
    )

    assert response.status_code == 422, response.text
    assert response.json()["detail"][0]["loc"] == ["body", "rate_limt"]
    assert manager.get(f"/executions/{execution_id}/stats").status_code == 404

    # A rate must be a JSON number: lax parsing read `true` as a rate of 1 and "60" as 60.
    for rate in ({"rate_limit": True}, {"record_rate_limit": "60"}):
        execution_id = f"e2e-strict-{uuid.uuid4().hex[:8]}"
        body = {"pipeline_name": PIPELINE, "runtime_params": {"needed": "x"}}
        response = manager.post("/run", json={**body, "execution_id": execution_id, **rate})
        assert response.status_code == 422, response.text
        assert response.json()["detail"][0]["loc"] == ["body", *rate]
        assert manager.get(f"/executions/{execution_id}/stats").status_code == 404


def test_a_dlq_job_with_a_misspelt_field_is_a_422(manager: httpx.Client) -> None:
    marker = f"typo-{uuid.uuid4().hex}"
    response = manager.post(
        "/dlq/schedule",
        json={
            "pipeline_name": PIPELINE,
            "job_payload": {"needed": marker},
            "scheduled_at": "2030-01-01T00:00:00",  # not a field: the delay is delay_minutes
        },
    )

    assert response.status_code == 422, response.text
    (error,) = response.json()["detail"]
    assert (error["type"], error["loc"]) == ("extra_forbidden", ["body", "scheduled_at"])
    listing = manager.get("/dlq/jobs", params={"pipeline_name": PIPELINE, "limit": 1000})
    assert marker not in listing.text  # nothing was scheduled


def test_misspelt_rate_and_pause_fields_are_422_on_both_services(
    manager: httpx.Client, api: httpx.Client
) -> None:
    accepted = _run(manager, PIPELINE, {"needed": "x"}, rate_limit=600)
    execution_id = accepted["execution_id"]

    for client in (manager, api):
        response = client.patch(
            f"/executions/{execution_id}/rate-limit", json={"record_rate_limt": 60}
        )
        assert response.status_code == 422, response.text
        assert response.json()["detail"][0]["loc"] == ["body", "record_rate_limt"]
        # Not a JSON number: `true` used to change the rate to 1, "60" to 60.
        for rate in ({"rate_limit": True}, {"record_rate_limit": "60"}):
            strict = client.patch(f"/executions/{execution_id}/rate-limit", json=rate)
            assert strict.status_code == 422, strict.text
        paused = client.post("/schedules/e2e_scheduled_pause_test/pause", json={"reasn": "x"})
        assert paused.status_code == 422, paused.text
        assert paused.json()["detail"][0]["type"] == "extra_forbidden"
    override = manager.patch(
        f"/executions/{execution_id}/state", json={"state": "failed", "eror_message": "x"}
    )
    assert override.status_code == 422, override.text

    stats = _wait(manager, execution_id)
    assert stats["state"] == "completed"  # nothing above changed the run
    assert (stats["rate_limit"], stats["record_rate_limit"]) == (600, None)


# ----- a failed run says why --------------------------------------------------------------


def test_a_failed_run_says_why_on_the_execution(manager: httpx.Client) -> None:
    execution_id = _run(manager, FAILING, {})["execution_id"]

    stats = _wait(manager, execution_id)

    assert stats["state"] == "failed", stats
    assert stats["jobs_failed"] >= 1
    assert stats["error_message"] == (
        f"{stats['jobs_failed']} of {stats['total_jobs']} jobs failed; "
        f"see /executions/{execution_id}/errors"
    )
    errors = manager.get(f"/executions/{execution_id}/errors").json()
    assert len(errors) == stats["jobs_failed"]  # where the message points
    assert all("Intentional failure" in e["error_message"] for e in errors)


# ----- the run mode -----------------------------------------------------------------------


def test_a_run_through_the_api_without_mode_uses_the_managers(
    manager: httpx.Client, api: httpx.Client
) -> None:
    # What this manager runs when a request names no mode (its EXECUTION_MODE).
    managers_mode = _run(manager, PIPELINE, {"needed": "probe"})["mode"]
    assert managers_mode in ("local", "distributed")

    response = api.post(_run_path(api, PIPELINE), params={"needed": "no-mode"})

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["mode"] == managers_mode  # the API used to answer (and force) distributed
    assert _wait(manager, body["execution_id"])["state"] == "completed"


def test_an_explicit_local_mode_through_the_api_still_runs_locally(
    manager: httpx.Client, api: httpx.Client
) -> None:
    response = api.post(_run_path(api, PIPELINE), params={"needed": "local", "mode": "local"})

    assert response.status_code == 200, response.text
    assert response.json()["mode"] == "local"
    assert _wait(manager, response.json()["execution_id"])["state"] == "completed"


# ----- listing executions and discovering the API ----------------------------------------


def _listed(client: httpx.Client, **params: Any) -> List[Dict[str, Any]]:
    response = client.get("/executions", params={"limit": 500, **params})
    assert response.status_code == 200, response.text
    return list(response.json())


def test_executions_are_listed_newest_first_with_filters(
    manager: httpx.Client, api: httpx.Client
) -> None:
    first = _run(manager, PIPELINE, {"needed": "first"})["execution_id"]
    time.sleep(0.05)  # distinct created_at
    second = _run(manager, PIPELINE, {"needed": "second"})["execution_id"]
    _wait(manager, first)
    _wait(manager, second)

    for client in (manager, api):
        rows = _listed(client, pipeline=PIPELINE)
        ids = [row["execution_id"] for row in rows]
        assert ids.index(second) < ids.index(first)  # newest first
        assert {row["pipeline_name"] for row in rows} == {PIPELINE}
        assert all("runtime_params" not in row for row in rows)
        mine = next(row for row in rows if row["execution_id"] == first)
        assert mine["state"] == "completed"

        completed = _listed(client, pipeline=PIPELINE, state="completed")
        assert first in [row["execution_id"] for row in completed]
        assert {row["state"] for row in completed} == {"completed"}
        page = _listed(client, pipeline=PIPELINE, limit=1)
        assert len(page) == 1

        unknown = client.get("/executions", params={"state": "done"})
        assert unknown.status_code == 422, unknown.text  # the API passes the manager's on
        assert "Unknown state 'done'" in unknown.json()["detail"]


def test_the_api_lists_problems_and_both_services_declare_the_bearer_scheme(
    manager: httpx.Client, api: httpx.Client
) -> None:
    body = api.get("/pipelines").json()
    assert PIPELINE in {p["name"] for p in body["pipelines"]}
    assert isinstance(body["problems"], list)
    assert all(isinstance(line, str) for line in body["problems"])

    for client in (manager, api):
        schema = client.get("/openapi.json").json()
        scheme = schema["components"]["securitySchemes"]["bearerAuth"]
        assert (scheme["type"], scheme["scheme"]) == ("http", "bearer")
        assert schema["security"] == [{"bearerAuth": []}]


# ----- the API's run route: the body, and the rate-limit change it forwards ---------------


def test_a_run_with_no_body_gets_the_list_defaults_through_the_api(
    manager: httpx.Client, api: httpx.Client
) -> None:
    response = api.post(_run_path(api, "e2e_surface_list_default"))

    assert response.status_code == 200, response.text
    stats = _wait(manager, response.json()["execution_id"])
    assert stats["state"] == "completed", stats
    # A list default (Param(default=["a"])) was dropped when no body was sent.
    assert stats["runtime_params"]["tags"] == ["a"], stats


def test_a_body_for_a_pipeline_that_takes_none(manager: httpx.Client, api: httpx.Client) -> None:
    path = _run_path(api, PIPELINE)
    headers = {"Content-Type": "application/json"}

    not_json = api.post(path, params={"needed": "x"}, content=b"needed=x", headers=headers)
    # FastAPI reads a body only for a route that declares one, so this one used to be dropped.
    assert not_json.status_code == 422, not_json.text
    assert "takes no request body" in not_json.json()["detail"]["error"], not_json.text

    # JSON null (or {}) says nothing: the run goes ahead on the query string.
    empty = api.post(path, params={"needed": "null-body"}, content=b"null", headers=headers)
    assert empty.status_code == 200, empty.text
    assert _wait(manager, empty.json()["execution_id"])["state"] == "completed"


def test_the_api_forwards_a_rate_change_and_passes_the_managers_answer_on(
    manager: httpx.Client, api: httpx.Client
) -> None:
    unknown = api.patch(f"/executions/{uuid.uuid4()}/rate-limit", json={"rate_limit": 60})
    assert unknown.status_code == 404, unknown.text

    execution_id = _run(manager, PIPELINE, {"needed": "rate"})["execution_id"]
    assert _wait(manager, execution_id)["state"] == "completed"
    ended = api.patch(f"/executions/{execution_id}/rate-limit", json={"rate_limit": 60})
    assert ended.status_code == 409, ended.text  # the manager's: the run has ended


def test_a_longer_list_of_executions_takes_no_more_queries(manager: httpx.Client) -> None:
    """The route's own code on this stack's database: every listed row used to be read
    again on its own after the jobs were counted."""
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import Session

    from reflowfy.reflow_manager import app as manager_app
    from reflowfy.reflow_manager.factory import make_manager
    from tests.e2e.test_reflow_manager import DATABASE_URL

    ids = [_run(manager, PIPELINE, {"needed": str(n)})["execution_id"] for n in range(3)]
    stats = {execution_id: _wait(manager, execution_id) for execution_id in ids}

    statements: List[str] = []
    taken: Dict[int, int] = {}
    engine = create_engine(DATABASE_URL)
    event.listen(
        engine, "before_cursor_execute", lambda c, cur, sql, p, ctx, many: statements.append(sql)
    )
    try:
        for limit in (1, 3):
            with Session(engine) as db:
                statements.clear()
                rows = manager_app.list_executions(
                    pipeline=PIPELINE,
                    state=None,
                    triggered_by=None,
                    since=None,
                    until=None,
                    limit=limit,
                    offset=0,
                    before=None,
                    manager=make_manager(db),
                )
                assert len(rows) == limit
                taken[limit] = len(statements)
    finally:
        engine.dispose()
    assert taken[3] == taken[1], statements

    # And over HTTP, each row has its own run's counts.
    listed = {row["execution_id"]: row for row in _listed(manager, pipeline=PIPELINE)}
    for execution_id in ids:
        assert listed[execution_id]["jobs_completed"] == stats[execution_id]["jobs_completed"] > 0
