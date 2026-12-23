"""Distributed E2E: the services' HTTP surface with runs going over Kafka to real workers.

- the manager's access log hides a credential passed as a query parameter
  (``E2E_DIST_MANAGER_LOGS_CMD`` prints the manager's output; the local stack's
  ``docker logs`` by default);
- a misspelt field in a request body is a 422 and starts or schedules nothing;
- a run with a failed job ends ``failed`` saying why (``error_message``);
- a run through the public API (``E2E_DIST_API_URL``) without ``?mode`` runs in the
  manager's mode (``distributed`` here) and says so; it used to force ``distributed``
  whatever the manager ran;
- ``GET /executions`` on the manager and through the API, and the bearer scheme in both
  OpenAPI documents.

Pipeline: ``dist_abstract`` (pipelines/dist_pipelines.py).
"""

import os
import subprocess
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

PIPELINE = "dist_abstract"
API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
MANAGER_LOGS_CMD = os.getenv(
    "E2E_DIST_MANAGER_LOGS_CMD", "docker logs --since 10m reflofy-e2e-reflow-manager"
)
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)

Params = Callable[..., Dict[str, Any]]


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            # The stack has a manager (the suite got this far), so a missing API is a
            # misconfigured run, not a reason to pass.
            pytest.fail(f"no API at {API_URL} ({exc}); set E2E_DIST_API_URL")
        yield http


def _manager_output() -> str:
    result = subprocess.run(
        MANAGER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, f"{MANAGER_LOGS_CMD!r} failed: {result.stderr}"
    return result.stdout + result.stderr


def test_a_token_in_the_query_stays_out_of_the_managers_access_log(manager: Manager) -> None:
    probe = uuid.uuid4().hex
    secret = f"supersecret{uuid.uuid4().hex}"

    response = manager.http.get(
        "/executions",
        params={"probe": probe, "token": secret, "pipeline": PIPELINE, "limit": 1},
    )
    assert response.status_code == 200, response.text

    marker = f"probe={probe}&token=***"
    deadline = time.time() + 20
    output = _manager_output()
    while marker not in output and time.time() < deadline:
        time.sleep(0.5)
        output = _manager_output()
    assert marker in output, "the request's access line is not in the manager's output"
    assert secret not in output


def test_a_misspelt_run_field_is_a_422_and_nothing_reaches_the_workers(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution_id = f"dist-typo-{uuid.uuid4().hex[:8]}"
    response = manager.try_run(
        PIPELINE, params(total=10, per_job=5), execution_id=execution_id, rate_limt=10
    )

    assert response.status_code == 422, response.text
    assert response.json()["detail"][0]["loc"] == ["body", "rate_limt"]
    assert manager.http.get(f"/executions/{execution_id}/stats").status_code == 404

    # A rate must be a JSON number: lax parsing read `true` as a rate of 1 and "60" as 60.
    for rate in ({"rate_limit": True}, {"record_rate_limit": "60"}):
        strict_id = f"dist-strict-{uuid.uuid4().hex[:8]}"
        refused = manager.try_run(
            PIPELINE, params(total=10, per_job=5), execution_id=strict_id, **rate
        )
        assert refused.status_code == 422, refused.text
        assert manager.http.get(f"/executions/{strict_id}/stats").status_code == 404
    time.sleep(3)
    assert sink.ids(channel) == []


def test_misspelt_dlq_and_rate_fields_are_422(
    manager: Manager, api: httpx.Client, params: Params, channel: str
) -> None:
    dlq = manager.post(
        "/dlq/schedule",
        json={
            "pipeline_name": PIPELINE,
            "job_payload": params(total=10, per_job=5),
            "scheduled_at": "2030-01-01T00:00:00",  # not a field: the delay is delay_minutes
        },
    )
    assert dlq.status_code == 422, dlq.text
    assert dlq.json()["detail"][0]["loc"] == ["body", "scheduled_at"]
    listing = manager.http.get("/dlq/jobs", params={"pipeline_name": PIPELINE, "limit": 1000})
    assert channel not in listing.text  # nothing was scheduled

    execution_id = manager.run(PIPELINE, params(total=20, per_job=10), rate_limit=600)
    for client in (manager.http, api):
        response = client.patch(
            f"/executions/{execution_id}/rate-limit", json={"record_rate_limt": 60}
        )
        assert response.status_code == 422, response.text
        # Not a JSON number: `true` used to change the rate to 1, "60" to 60.
        for rate in ({"rate_limit": True}, {"record_rate_limit": "60"}):
            strict = client.patch(f"/executions/{execution_id}/rate-limit", json=rate)
            assert strict.status_code == 422, strict.text
    stats = manager.wait(execution_id)
    assert stats["state"] == "completed"
    assert stats["record_rate_limit"] is None  # the misspelt change did nothing
    assert stats["rate_limit"] == 600  # nor did `true`


def test_a_run_with_a_failed_job_says_why(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution_id = manager.run(PIPELINE, params(total=300, per_job=100, fail_jobs="1"))

    stats = manager.wait(execution_id)

    assert (stats["state"], stats["jobs_completed"], stats["jobs_failed"]) == ("failed", 2, 1)
    assert stats["error_message"] == (f"1 of 3 jobs failed; see /executions/{execution_id}/errors")
    assert "injected failure in job 1" in str(manager.errors(execution_id))
    assert_exactly_once(sink, channel, [i for i in range(1, 301) if not 101 <= i <= 200])


def test_a_run_through_the_api_without_mode_runs_in_the_managers_mode(
    manager: Manager, api: httpx.Client, sink: Sink, channel: str, params: Params
) -> None:
    accepted = manager.try_run(PIPELINE, params(total=10, per_job=10))
    assert accepted.status_code == 202, accepted.text
    assert accepted.json()["mode"] == "distributed"  # this deployment's EXECUTION_MODE
    manager.wait(accepted.json()["execution_id"])
    sink.reset(channel)

    response = api.post(f"/pipelines/{PIPELINE}/run", params=params(total=200, per_job=50))

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["mode"] == "distributed"
    stats = manager.wait(body["execution_id"])
    assert (stats["state"], stats["jobs_completed"]) == ("completed", 4), stats
    assert_exactly_once(sink, channel, range(1, 201))


def _listed(client: httpx.Client, **query: Any) -> List[Dict[str, Any]]:
    response = client.get("/executions", params={"limit": 500, **query})
    assert response.status_code == 200, response.text
    return list(response.json())


def test_executions_are_listed_newest_first_on_both_services(
    manager: Manager, api: httpx.Client, params: Params
) -> None:
    first = manager.run(PIPELINE, params(total=20, per_job=10))
    time.sleep(0.05)
    second = manager.run(PIPELINE, params(total=20, per_job=10, fail_jobs="0"))
    assert manager.wait(first)["state"] == "completed"
    assert manager.wait(second)["state"] == "failed"

    for client in (manager.http, api):
        ids = [row["execution_id"] for row in _listed(client, pipeline=PIPELINE)]
        assert ids.index(second) < ids.index(first)

        failed = _listed(client, pipeline=PIPELINE, state="failed")
        assert second in [row["execution_id"] for row in failed]
        assert first not in [row["execution_id"] for row in failed]
        row = next(r for r in failed if r["execution_id"] == second)
        assert "runtime_params" not in row
        assert row["error_message"] == f"1 of 2 jobs failed; see /executions/{second}/errors"

        assert len(_listed(client, pipeline=PIPELINE, limit=1)) == 1
        unknown = client.get("/executions", params={"state": "finished"})
        assert unknown.status_code == 422, unknown.text

        schema = client.get("/openapi.json").json()
        assert schema["components"]["securitySchemes"]["bearerAuth"]["scheme"] == "bearer"
        assert schema["security"] == [{"bearerAuth": []}]


def test_a_longer_list_of_executions_takes_no_more_queries(
    manager: Manager, params: Params
) -> None:
    """The route's own code on this stack's database: every listed row used to be read
    again on its own after the jobs were counted."""
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import Session

    from reflowfy.reflow_manager import app as manager_app
    from reflowfy.reflow_manager.factory import make_manager

    ids = [manager.run(PIPELINE, params(total=10 * n, per_job=10)) for n in (1, 2, 3)]
    for execution_id in ids:
        assert manager.wait(execution_id)["state"] == "completed"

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
    listed = {row["execution_id"]: row for row in _listed(manager.http, pipeline=PIPELINE)}
    assert [listed[execution_id]["jobs_completed"] for execution_id in ids] == [1, 2, 3]
