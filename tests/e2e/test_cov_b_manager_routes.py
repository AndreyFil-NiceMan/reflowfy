"""E2E: the manager's edge paths — refusals, transitions, hooks that raise, the DLQ's
retry/archive path, redaction of stored rows and resuming executions the manager did
not plan itself.

Pipelines: ``tests/e2e/test_pipelines/cov_b_manager_pipelines.py``. Some tests write
execution rows straight into the manager's database (``E2E_DATABASE_URL``) to reach
states a healthy run never passes through: a paused execution whose pipeline is gone,
one whose planner died, one whose jobs all finished while it was paused.
"""

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List, Optional

import httpx
import pytest

from tests.e2e.conftest import REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

# The manager's own database (the runners export SQL_CONNECTION_URL pointing at it).
DATABASE_URL = (
    os.getenv("E2E_DATABASE_URL")
    or os.getenv("SQL_CONNECTION_URL")
    or "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
HOOKS = "e2e_cov_b_hooks"
REQUIRED = "e2e_cov_b_required"
# The same pipeline under another name: a pipeline dispatch takes every pending DLQ job of
# its pipeline, so the test that does one owns this name alone.
REQUIRED_BATCH = "e2e_cov_b_required_batch"
GONE = "e2e_cov_b_gone"  # never registered
FAR = 100_000  # minutes: a DLQ job the poller never reaches


@pytest.fixture
def client(check_reflow_manager: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as http:
        yield http


def _run(client: httpx.Client, pipeline: str, params: Dict[str, Any], **extra: Any) -> str:
    response = client.post(
        "/run", json={"pipeline_name": pipeline, "runtime_params": params, **extra}
    )
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _stats(client: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = client.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait_state(
    client: httpx.Client, execution_id: str, states: tuple[str, ...], timeout: float = 120
) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(client, execution_id)
        if stats["state"] in states:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} not in {states} after {timeout}s: {stats}")


def _wait_hooks(client: httpx.Client, execution_id: str, timeout: float = 60) -> Dict[str, Any]:
    """Stats once the execution's end-of-run hook has returned."""
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(client, execution_id)
        if stats["hooks"]["finished_at"]:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"hooks of {execution_id} not finished after {timeout}s: {stats}")


def _wait_jobs_started(client: httpx.Client, execution_id: str, timeout: float = 60) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        jobs = client.get(f"/executions/{execution_id}/jobs").json()
        if any(job["state"] != "pending" for job in jobs):
            return
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"no job of {execution_id} left pending after {timeout}s")


# ----------------------------------------------------------------------------
# /run and pipeline lookups
# ----------------------------------------------------------------------------


class TestRunRefusals:
    def test_an_unknown_pipeline_is_a_404(self, client: httpx.Client):
        response = client.post("/run", json={"pipeline_name": GONE, "runtime_params": {}})
        assert response.status_code == 404, response.text
        assert GONE in response.json()["detail"]

    def test_a_missing_required_parameter_is_a_422(self, client: httpx.Client):
        response = client.post("/run", json={"pipeline_name": REQUIRED, "runtime_params": {}})
        assert response.status_code == 422, response.text
        assert "needed" in response.json()["detail"]

    def test_a_reused_execution_id_is_a_409(self, client: httpx.Client):
        execution_id = f"cov-b-dup-{uuid.uuid4().hex[:8]}"
        _run(client, HOOKS, {"total": 1}, execution_id=execution_id)
        again = client.post(
            "/run",
            json={"pipeline_name": HOOKS, "runtime_params": {}, "execution_id": execution_id},
        )
        assert again.status_code == 409, again.text
        assert "already exists" in again.json()["detail"]
        _wait_hooks(client, execution_id)

    def test_an_undeclared_parameter_is_run_and_warned_about(self, client: httpx.Client):
        response = client.post(
            "/run", json={"pipeline_name": HOOKS, "runtime_params": {"total": 1, "totl": 5}}
        )
        assert response.status_code == 202, response.text
        body = response.json()
        assert body["warnings"] and "totl" in body["warnings"][0]
        _wait_hooks(client, body["execution_id"])

    def test_pipeline_metadata_and_its_404(self, client: httpx.Client):
        found = client.get(f"/pipelines/{HOOKS}")
        assert found.status_code == 200, found.text
        assert found.json()["name"] == HOOKS
        missing = client.get(f"/pipelines/{GONE}")
        assert missing.status_code == 404
        assert any(p["name"] == HOOKS for p in client.get("/pipelines").json())


# ----------------------------------------------------------------------------
# Execution routes: unknown ids, refused transitions
# ----------------------------------------------------------------------------


class TestUnknownExecution:
    @pytest.mark.parametrize(
        "method, path",
        [
            ("post", "/executions/{id}/cancel"),
            ("post", "/executions/{id}/pause"),
            ("post", "/executions/{id}/retry-failed"),
            ("get", "/executions/{id}/jobs"),
            ("get", "/executions/{id}/errors"),
            ("get", "/executions/{id}/stats"),
        ],
    )
    def test_is_a_404(self, client: httpx.Client, method: str, path: str):
        response = client.request(method.upper(), path.format(id=f"cov-b-none-{uuid.uuid4()}"))
        assert response.status_code == 404, response.text

    def test_resume_is_a_404(self, client: httpx.Client):
        # As /pause answers: it was one 400 "not found or not paused" for both.
        response = client.post(f"/executions/cov-b-none-{uuid.uuid4()}/resume")
        assert response.status_code == 404, response.text

    def test_force_failing_it_is_a_404(self, client: httpx.Client):
        response = client.patch(
            f"/executions/cov-b-none-{uuid.uuid4()}/state", json={"state": "failed"}
        )
        assert response.status_code == 404, response.text

    @pytest.mark.parametrize("state, says", [("exploded", "Unknown state"), ("completed", "only")])
    def test_a_state_that_cannot_be_set_is_a_422(self, client: httpx.Client, state: str, says: str):
        response = client.patch("/executions/cov-b-any/state", json={"state": state})
        assert response.status_code == 422, response.text
        assert says in response.json()["detail"]


class TestFinishedExecution:
    """A completed run refuses every transition, and its complete hook's error is kept
    beside a state it did not change."""

    @pytest.fixture(scope="class")
    def completed(self, check_reflow_manager: None) -> str:
        with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as http:
            execution_id = _run(http, HOOKS, {"total": 3, "per_job": 1})
            _wait_state(http, execution_id, ("completed", "failed"))
            _wait_hooks(http, execution_id)
            return execution_id

    def test_the_complete_hook_error_is_recorded_and_the_state_kept(
        self, client: httpx.Client, completed: str
    ):
        stats = _stats(client, completed)
        assert stats["state"] == "completed"
        assert stats["hooks"]["error"] == (
            "on_execution_complete raised RuntimeError: cov_b complete hook: 3 jobs, 3 records"
        )
        assert stats["hooks"]["fired_at"]

    @pytest.mark.parametrize(
        "method, path, body",
        [
            ("post", "/executions/{id}/pause", None),
            ("post", "/executions/{id}/cancel", None),
            ("patch", "/executions/{id}/state", {"state": "failed", "error_message": "no"}),
            ("patch", "/executions/{id}/state", {"state": "cancelled"}),
        ],
    )
    def test_a_transition_is_a_409(
        self, client: httpx.Client, completed: str, method: str, path: str, body: Any
    ):
        response = client.request(method.upper(), path.format(id=completed), json=body)
        assert response.status_code == 409, response.text
        assert _stats(client, completed)["state"] == "completed"

    def test_resume_is_a_400(self, client: httpx.Client, completed: str):
        assert client.post(f"/executions/{completed}/resume").status_code == 409

    def test_retry_failed_requeues_nothing(self, client: httpx.Client, completed: str):
        response = client.post(f"/executions/{completed}/retry-failed")
        assert response.status_code == 200, response.text
        assert response.json() == {"execution_id": completed, "requeued": 0}
        assert client.get(f"/executions/{completed}/errors").json() == []
        assert _stats(client, completed)["state"] == "completed"

    def test_jobs_page_by_state(self, client: httpx.Client, completed: str):
        page = client.get(
            f"/executions/{completed}/jobs", params={"state": "completed", "limit": 2, "offset": 1}
        )
        assert page.status_code == 200, page.text
        assert len(page.json()) == 2
        assert client.get(f"/executions/{completed}/jobs", params={"state": "failed"}).json() == []


class TestFailedExecution:
    def test_the_failed_hook_sees_the_errors_and_retry_filters_by_text(self, client: httpx.Client):
        execution_id = _run(client, HOOKS, {"total": 2, "per_job": 1, "fail": True})
        stats = _wait_state(client, execution_id, ("failed",))
        stats = _wait_hooks(client, execution_id)
        assert stats["state"] == "failed"
        error = stats["hooks"]["error"]
        assert error.startswith(
            "on_execution_failed raised ValueError: cov_b failed hook: 2 failed"
        )
        assert "cov_b asked to fail" in error

        errors = client.get(f"/executions/{execution_id}/errors").json()
        assert len(errors) == 2
        assert all("cov_b asked to fail" in e["error_message"] for e in errors)

        nothing = client.post(
            f"/executions/{execution_id}/retry-failed", params={"error_contains": "no such text"}
        )
        assert nothing.json()["requeued"] == 0
        assert _stats(client, execution_id)["state"] == "failed"


class TestStoppingARun:
    def test_pause_resume_then_cancel_through_patch(self, client: httpx.Client):
        execution_id = _run(client, HOOKS, {"total": 30, "per_job": 1, "slow_s": 0.5})
        _wait_jobs_started(client, execution_id)

        paused = client.post(f"/executions/{execution_id}/pause")
        assert paused.status_code == 200, paused.text
        assert paused.json()["execution"]["state"] == "paused"
        again = client.post(f"/executions/{execution_id}/pause")
        assert again.status_code == 409, again.text
        refused = client.post(f"/executions/{execution_id}/retry-failed")
        assert refused.status_code == 409, refused.text
        assert "resume it first" in refused.json()["detail"]

        resumed = client.post(f"/executions/{execution_id}/resume")
        assert resumed.status_code == 200, resumed.text
        assert resumed.json()["execution"]["state"] == "running"

        cancelled = client.patch(f"/executions/{execution_id}/state", json={"state": "cancelled"})
        assert cancelled.status_code == 200, cancelled.text
        assert cancelled.json()["state"] == "cancelled"
        assert client.post(f"/executions/{execution_id}/cancel").status_code == 409

        stats = _wait_hooks(client, execution_id)
        assert stats["state"] == "cancelled"
        assert stats["hooks"]["error"].startswith(
            "on_execution_cancelled raised SystemExit: cov_b cancelled hook:"
        )

    def test_force_failing_a_running_execution_keeps_the_message(self, client: httpx.Client):
        execution_id = _run(client, HOOKS, {"total": 30, "per_job": 1, "slow_s": 0.5})
        _wait_jobs_started(client, execution_id)
        response = client.patch(
            f"/executions/{execution_id}/state",
            json={"state": "failed", "error_message": "cov_b operator stopped it"},
        )
        assert response.status_code == 200, response.text
        assert response.json()["state"] == "failed"
        stats = _wait_hooks(client, execution_id)
        assert stats["state"] == "failed"
        assert stats["error_message"] == "cov_b operator stopped it"
        assert stats["hooks"]["error"].startswith("on_execution_failed raised ValueError")


# ----------------------------------------------------------------------------
# DLQ: a job whose params cannot run is retried, then archived
# ----------------------------------------------------------------------------


def _cancel_pending(client: httpx.Client, pipeline: str) -> None:
    for job in client.get(
        "/dlq/jobs", params={"pipeline_name": pipeline, "status_filter": "pending"}
    ).json()["jobs"]:
        client.delete(f"/dlq/jobs/{job['id']}")


@pytest.fixture
def dlq(client: httpx.Client, db: Any) -> Iterator[Any]:
    """``schedule(payload, delay=FAR, pipeline=REQUIRED)``; what it scheduled is
    cancelled afterwards if still pending (only this test's own jobs: tests of this file
    may run side by side).

    A payload without ``needed`` cannot start. /dlq/schedule refuses it (422), so it is
    written straight into the table: a job queued before its pipeline's parameters
    changed, which is what the retry and archive path is for."""
    created: List[int] = []

    def schedule(
        payload: Dict[str, Any], delay: int = FAR, pipeline: str = REQUIRED
    ) -> Dict[str, Any]:
        if "needed" not in payload:
            refused = client.post(
                "/dlq/schedule",
                json={"pipeline_name": pipeline, "job_payload": payload, "delay_minutes": delay},
            )
            assert refused.status_code == 422, refused.text
            assert "needed" in refused.json()["detail"]
            from reflowfy.store.models import DLQJob

            now = datetime.now(timezone.utc).replace(tzinfo=None)
            row = DLQJob(
                job_payload=payload,
                pipeline_name=pipeline,
                scheduled_at=now + timedelta(minutes=delay),
                delay_minutes=delay,
                status="pending",
                retry_count=0,
                max_retries=5,
            )
            db.add(row)
            db.commit()
            created.append(row.id)
            return {"id": row.id, "max_retries": row.max_retries}
        response = client.post(
            "/dlq/schedule",
            json={"pipeline_name": pipeline, "job_payload": payload, "delay_minutes": delay},
        )
        assert response.status_code == 201, response.text
        created.append(response.json()["id"])
        return dict(response.json())

    yield schedule
    for job_id in created:
        client.delete(f"/dlq/jobs/{job_id}")


class TestDLQRetryAndArchive:
    def test_a_manual_dispatch_that_cannot_start_is_retried_then_archived(
        self, client: httpx.Client, dlq: Any
    ):
        job = dlq({"other": 1})
        job_id = job["id"]
        max_retries = job["max_retries"]

        for attempt in range(1, max_retries + 1):
            response = client.post(f"/dlq/jobs/{job_id}/dispatch")
            assert response.status_code == 400, response.text
            assert "needed" in response.json()["detail"]
            if attempt < max_retries:
                row = client.get(f"/dlq/jobs/{job_id}").json()
                assert row["status"] == "pending"
                assert row["retry_count"] == attempt
                assert "needed" in row["error_message"]

        assert client.get(f"/dlq/jobs/{job_id}").status_code == 404
        assert client.post(f"/dlq/jobs/{job_id}/dispatch").status_code == 404

        archived = client.get(f"/archive/jobs/{job_id}")
        assert archived.status_code == 200, archived.text
        assert archived.json()["retry_count"] == max_retries
        listing = client.get("/archive/jobs", params={"pipeline_name": REQUIRED, "limit": 1000})
        assert job_id in [j["id"] for j in listing.json()["jobs"]]
        assert client.get("/archive/jobs/999999999").status_code == 404

        stats = client.get("/stats/dlq", params={"pipeline_name": REQUIRED}).json()
        assert stats["total_archived"] >= 1

    def test_the_lists_count_pushed_records_when_asked_to(self, client: httpx.Client, dlq: Any):
        records = [{"id": n} for n in range(30)]
        queued = dlq({"needed": "listed", "records": records})
        given_up = dlq({"records": records})
        for _ in range(given_up["max_retries"]):
            assert client.post(f"/dlq/jobs/{given_up['id']}/dispatch").status_code == 400

        for path, job_id in (("/dlq/jobs", queued["id"]), ("/archive/jobs", given_up["id"])):

            def listed(**params: Any) -> Any:
                query = {"pipeline_name": REQUIRED, "limit": 500, **params}
                jobs = client.get(path, params=query).json()["jobs"]
                return next(j["job_payload"]["records"] for j in jobs if j["id"] == job_id)

            assert listed() == records
            assert listed(compact=True) == {"count": 30}
            assert client.get(f"{path}/{job_id}").json()["job_payload"]["records"] == records

    def test_dispatching_a_job_twice_is_a_400(self, client: httpx.Client, dlq: Any):
        job_id = dlq({"needed": "twice"})["id"]
        first = client.post(f"/dlq/jobs/{job_id}/dispatch")
        assert first.status_code == 200, first.text
        _wait_state(client, first.json()["execution_id"], ("completed",))
        second = client.post(f"/dlq/jobs/{job_id}/dispatch")
        assert second.status_code == 400, second.text
        assert "not pending" in second.json()["detail"]
        assert client.delete(f"/dlq/jobs/{job_id}").status_code == 400

    def test_a_pipeline_dispatch_runs_the_good_params_and_retries_the_bad(
        self, client: httpx.Client, dlq: Any
    ):
        _cancel_pending(client, REQUIRED_BATCH)
        bad = dlq({}, pipeline=REQUIRED_BATCH)["id"]
        good = dlq({"needed": "good"}, pipeline=REQUIRED_BATCH)["id"]

        response = client.post(f"/dlq/pipelines/{REQUIRED_BATCH}/dispatch")
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["dispatched_count"] == 1
        assert len(body["execution_ids"]) == 1
        _wait_state(client, body["execution_id"], ("completed",))
        assert client.get(f"/dlq/jobs/{good}").json()["status"] == "completed"
        bad_row = client.get(f"/dlq/jobs/{bad}").json()
        assert (bad_row["status"], bad_row["retry_count"]) == ("pending", 1)

        stats = client.get("/stats/dlq", params={"pipeline_name": REQUIRED_BATCH}).json()
        assert stats["total_dlq_jobs"] >= 2

        # Only the bad one is left: nothing runs, and the answer says why.
        failed = client.post(f"/dlq/pipelines/{REQUIRED_BATCH}/dispatch")
        assert failed.status_code == 400, failed.text
        assert "needed" in failed.json()["detail"]
        assert client.get(f"/dlq/jobs/{bad}").json()["retry_count"] == 2

    def test_the_poller_reschedules_a_due_job_that_cannot_start(
        self, client: httpx.Client, dlq: Any
    ):
        job_id = dlq({}, delay=0)["id"]
        deadline = time.time() + 60
        row: Dict[str, Any] = {}
        while time.time() < deadline:
            row = client.get(f"/dlq/jobs/{job_id}").json()
            if row["retry_count"] >= 1:
                break
            time.sleep(POLL_INTERVAL)
        assert row["retry_count"] == 1, row
        assert row["status"] == "pending"
        assert "needed" in row["error_message"]
        due = datetime.fromisoformat(row["scheduled_at"])
        assert due > datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=3)


# ----------------------------------------------------------------------------
# Rows written straight into the database
# ----------------------------------------------------------------------------


@pytest.fixture
def db() -> Iterator[Any]:
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(DATABASE_URL)
    try:
        with Session(engine) as session:
            yield session
    except Exception as exc:  # pragma: no cover - only without the stack
        pytest.fail(f"manager database {DATABASE_URL} unusable: {exc}")
    finally:
        engine.dispose()


def _insert_execution(
    db: Any,
    pipeline: str,
    state: str,
    *,
    plan_complete: bool = True,
    age: timedelta = timedelta(0),
    runtime_params: Optional[Dict[str, Any]] = None,
    error_message: Optional[str] = None,
    jobs: Optional[List[Dict[str, Any]]] = None,
) -> str:
    from reflowfy.store.models import Execution, Job

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    execution_id = f"cov-b-{uuid.uuid4().hex[:12]}"
    finished = state in ("completed", "failed", "cancelled")
    db.add(
        Execution(
            execution_id=execution_id,
            pipeline_name=pipeline,
            state=state,
            total_jobs=len(jobs or []),
            created_at=now - age,
            updated_at=now - age,
            completed_at=now if finished else None,
            runtime_params=runtime_params or {},
            plan_complete=plan_complete,
            error_message=error_message,
            # Hooks of a row made up here are not the point: mark them done.
            hooks_fired_at=now if finished else None,
            hooks_finished_at=now if finished else None,
        )
    )
    db.flush()
    for spec in jobs or []:
        db.add(
            Job(
                job_id=str(uuid.uuid4()),
                execution_id=execution_id,
                job_payload=spec.get("payload", {"schema_version": 2}),
                batch_number=1,
                state=spec["state"],
                error_message=spec.get("error"),
                completed_at=now,
            )
        )
    db.commit()
    return execution_id


class TestResumingWhatTheManagerDidNotPlan:
    def test_a_paused_execution_whose_pipeline_is_gone_fails_on_resume(
        self, client: httpx.Client, db: Any
    ):
        execution_id = _insert_execution(db, GONE, "paused")
        response = client.post(f"/executions/{execution_id}/resume")
        assert response.status_code == 200, response.text
        stats = _wait_state(client, execution_id, ("failed",), timeout=60)
        assert "not found in registry during recovery" in stats["error_message"]

    def test_a_paused_execution_whose_planner_died_fails_on_resume(
        self, client: httpx.Client, db: Any
    ):
        execution_id = _insert_execution(
            db, HOOKS, "paused", plan_complete=False, age=timedelta(hours=1)
        )
        assert client.post(f"/executions/{execution_id}/resume").status_code == 200
        stats = _wait_state(client, execution_id, ("failed",), timeout=60)
        assert "stopped while planning" in stats["error_message"]

    @pytest.mark.parametrize(
        "jobs, final",
        [
            ([], "completed"),
            ([{"state": "completed"}, {"state": "failed", "error": "boom"}], "failed"),
        ],
    )
    def test_a_paused_execution_with_nothing_left_settles_on_resume(
        self, client: httpx.Client, db: Any, jobs: List[Dict[str, Any]], final: str
    ):
        execution_id = _insert_execution(db, HOOKS, "paused", jobs=jobs)
        assert client.post(f"/executions/{execution_id}/resume").status_code == 200
        stats = _wait_state(client, execution_id, (final,), timeout=60)
        assert stats["jobs_completed"] == sum(1 for j in jobs if j["state"] == "completed")


class TestStoredRowsAreRedacted:
    def test_an_error_is_stored_without_the_password_it_quotes(self, db: Any):
        """In PostgreSQL itself: a child run whose pipeline cannot be found is refused by the
        poller, and the refusal quotes the name it was given."""
        from sqlalchemy import text

        from reflowfy.store.models import PipelineStart

        child = f"cov-b-{uuid.uuid4().hex[:12]}"
        db.add(
            PipelineStart(
                execution_id=child,
                parent_execution_id="cov-b-none",
                parent_job_id="cov-b-none",
                pipeline_name="postgresql://bob:s3cr3tpw@db.internal/x",
                params={},
            )
        )
        db.commit()

        stored = text("SELECT status, error FROM pipeline_starts WHERE execution_id = :id")
        deadline = time.monotonic() + 60
        while True:
            status, error = db.execute(stored, {"id": child}).one()
            db.rollback()
            if status != "pending" or time.monotonic() > deadline:
                break
            time.sleep(POLL_INTERVAL)
        assert status == "failed"
        assert "postgresql://bob:***@db.internal/x" in error
        assert "s3cr3tpw" not in error

    def test_credentials_in_params_payloads_and_errors_are_hidden(
        self, client: httpx.Client, db: Any
    ):
        url = "postgresql://bob:s3cr3tpw@db.internal:5432/x"
        execution_id = _insert_execution(
            db,
            HOOKS,
            "failed",
            runtime_params={
                "password": "hunter2pw",
                "api_keys": ["live-key-1", "live-key-2"],
                "dsn": url,
                "keep": "visible-value",
            },
            error_message=f"could not connect to {url}",
            jobs=[
                {
                    "state": "failed",
                    "error": f"connect {url} refused",
                    "payload": {
                        "schema_version": 2,
                        "source": {
                            "type": "SqlSource",
                            "config": {"connection_url": url, "query": "select 1"},
                        },
                        "metadata": {"runtime_params": {"api_key": "key-abc-123", "n": 1}},
                    },
                }
            ],
        )
        responses = [
            client.get(f"/executions/{execution_id}/stats"),
            client.get(f"/executions/{execution_id}/jobs"),
            client.get(f"/executions/{execution_id}/errors"),
            client.get("/stats/failures", params={"pipeline_name": HOOKS}),
        ]
        for response in responses:
            assert response.status_code == 200, response.text
            for secret in ("s3cr3tpw", "hunter2pw", "key-abc-123", "live-key"):
                assert secret not in response.text, (response.url, secret)
        assert "visible-value" in responses[0].text
        assert "db.internal" in responses[2].text  # masked, not dropped
