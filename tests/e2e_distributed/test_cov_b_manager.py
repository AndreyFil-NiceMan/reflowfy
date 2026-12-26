"""Distributed E2E: the manager's edge paths over Kafka and real workers.

- end-of-run hooks that raise (complete, failed, cancelled): the error is kept on the
  execution, its state is not changed, and the records still arrived exactly once;
- the public API (``E2E_DIST_API_URL``): a run route, ``/executions/{id}/status``, and a
  run the manager refuses (relayed as a 422, not a 502);
- the DLQ: ``/dlq/schedule`` refuses params the pipeline would refuse (422); a job queued
  before its params stopped being valid (written straight into the database) is retried,
  then archived, and a pipeline dispatch runs the good params and retries the bad ones;
- resuming execution rows written straight into the database (``E2E_DIST_DATABASE_URL``):
  a pipeline that is gone, a planner that died.

Pipelines: ``pipelines/dist_cov_b_pipelines.py``.
"""

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once, job_states

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")
HOOKS = "dist_cov_b_hooks"
REQUIRED = "dist_cov_b_required"
FAR = 100_000  # minutes: a DLQ job the poller never reaches

Params = Callable[..., Dict[str, Any]]


def _wait_hooks(manager: Manager, execution_id: str, timeout: float = 60) -> Dict[str, Any]:
    """Stats once the execution's end-of-run hook has returned."""
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.stats(execution_id)
        if stats["hooks"]["finished_at"]:
            return stats
        time.sleep(0.5)
    raise AssertionError(f"hooks of {execution_id} not finished after {timeout}s: {stats}")


class TestHooksThatRaise:
    def test_a_complete_hook_error_is_kept_and_the_run_still_delivered(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution_id = manager.run(HOOKS, params(total=6, per_job=2))
        assert manager.wait(execution_id)["state"] == "completed"
        stats = _wait_hooks(manager, execution_id)

        assert stats["state"] == "completed"
        assert stats["hooks"]["error"] == (
            "on_execution_complete raised RuntimeError: dist_cov_b complete hook: 3 jobs, 6 records"
        )
        assert_exactly_once(sink, channel, range(1, 7))

    def test_a_failed_hook_error_is_kept(self, manager: Manager, channel: str, params: Params):
        execution_id = manager.run(HOOKS, params(total=4, per_job=2, fail=True))
        assert manager.wait(execution_id)["state"] == "failed"
        stats = _wait_hooks(manager, execution_id)
        assert stats["hooks"]["error"] == (
            "on_execution_failed raised ValueError: dist_cov_b failed hook: 2 failed"
        )
        errors = manager.errors(execution_id)
        assert len(errors) == 2 and all("asked to fail" in e["error_message"] for e in errors)

    def test_cancelling_a_running_execution_fires_its_cancel_hook_once(
        self, manager: Manager, channel: str, params: Params
    ):
        execution_id = manager.run(HOOKS, params(total=60, per_job=1, slow_s=1.0), rate_limit=60)
        deadline = time.time() + 60
        while sum(n for s, n in job_states(manager, execution_id).items() if s != "pending") < 1:
            assert time.time() < deadline, "no job was sent"
            time.sleep(0.2)

        response = manager.post(f"/executions/{execution_id}/cancel")
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["execution"]["state"] == "cancelled"
        assert body["cancelled_jobs"] >= 1
        assert manager.post(f"/executions/{execution_id}/cancel").status_code == 409

        stats = _wait_hooks(manager, execution_id)
        assert stats["state"] == "cancelled"
        assert stats["hooks"]["error"] == (
            "on_execution_cancelled raised SystemExit: dist_cov_b cancelled hook"
        )
        assert stats["jobs_cancelled"] >= 1


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.skip(f"no API at {API_URL} ({exc}); set E2E_DIST_API_URL")
        yield http


class TestPublicAPI:
    def test_a_run_through_the_api_is_reported_by_its_status_route(
        self, api: httpx.Client, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        query = {**params(total=4, per_job=2), "mode": "distributed"}
        response = api.post(f"/pipelines/{HOOKS}/run", params=query)
        assert response.status_code == 200, response.text
        execution_id = response.json()["execution_id"]

        deadline = time.time() + 120
        status: Dict[str, Any] = {}
        while time.time() < deadline:
            status = api.get(f"/executions/{execution_id}/status").json()
            if status["state"] == "completed":
                break
            time.sleep(0.5)
        assert status["state"] == "completed", status
        assert (status["total_jobs"], status["completed_jobs"]) == (2, 2)
        assert status["success_rate"] == 1.0
        assert_exactly_once(sink, channel, range(1, 5))

    def test_an_unknown_execution_status_is_a_404(self, api: httpx.Client):
        response = api.get(f"/executions/dist-cov-b-none-{uuid.uuid4()}/status")
        assert response.status_code == 404, response.text

    def test_a_run_the_manager_refuses_is_a_422_and_starts_nothing(
        self, api: httpx.Client, sink: Sink, channel: str, params: Params
    ):
        response = api.post(f"/pipelines/{HOOKS}/run", params={**params(), "rate_limit": -1})
        assert response.status_code == 422, response.text
        detail = response.json()["detail"]
        # The manager's own validation errors, relayed; it created no execution, so the
        # API names none (it used to name the id it had picked, whose /status was a 404).
        assert "rate_limit" in detail["error"] and "greater_than_equal" in detail["error"]
        assert "execution_id" not in detail, detail
        time.sleep(2)
        assert sink.ids(channel) == []

    def test_schedules_of_an_unknown_pipeline_are_a_404_through_the_api(
        self, api: httpx.Client, manager: Manager
    ):
        name = f"dist_cov_b_unscheduled_{uuid.uuid4().hex[:6]}"
        assert api.get(f"/schedules/{name}").status_code == 404
        assert api.post(f"/schedules/{name}/pause", json={"reason": "x"}).status_code == 404
        assert api.post(f"/schedules/{name}/nightly/resume").status_code == 404
        assert manager.http.get(f"/schedules/{name}/stats").status_code == 404
        too_long = api.post(f"/schedules/{name}/pause", json={"reason": "x" * 501})
        assert too_long.status_code == 422


def _cancel_pending(manager: Manager, pipeline: str) -> None:
    for job in manager.http.get(
        "/dlq/jobs", params={"pipeline_name": pipeline, "status_filter": "pending"}
    ).json()["jobs"]:
        manager.http.delete(f"/dlq/jobs/{job['id']}")


def _schedule(manager: Manager, pipeline: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    response = manager.post(
        "/dlq/schedule",
        json={"pipeline_name": pipeline, "job_payload": payload, "delay_minutes": FAR},
    )
    assert response.status_code == 201, response.text
    return dict(response.json())


def _queue_directly(db: Any, pipeline: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """A DLQ job whose params the pipeline now refuses: ``/dlq/schedule`` checks them, so
    the row is written as one queued before the pipeline changed would be."""
    from reflowfy.store.models import DLQJob

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    job = DLQJob(
        pipeline_name=pipeline,
        job_payload=payload,
        scheduled_at=now + timedelta(minutes=FAR),
        delay_minutes=FAR,
    )
    db.add(job)
    db.commit()
    return {"id": job.id, "max_retries": job.max_retries}


class TestDLQ:
    """Each test owns one pipeline's DLQ jobs (a pipeline dispatch takes all of them)."""

    def test_params_the_pipeline_refuses_are_not_scheduled(self, manager: Manager):
        _cancel_pending(manager, REQUIRED)
        response = manager.post(
            "/dlq/schedule",
            json={"pipeline_name": REQUIRED, "job_payload": {}, "delay_minutes": FAR},
        )
        assert response.status_code == 422, response.text
        assert "needed" in response.text
        pending = manager.http.get(
            "/dlq/jobs", params={"pipeline_name": REQUIRED, "status_filter": "pending"}
        ).json()["jobs"]
        assert pending == []

    def test_a_job_that_cannot_start_is_retried_then_archived(self, manager: Manager, db: Any):
        # dist_cov_b_hooks requires `run`: only this test queues DLQ jobs for it.
        _cancel_pending(manager, HOOKS)
        job = _queue_directly(db, HOOKS, {"total": 1})
        job_id, max_retries = job["id"], job["max_retries"]

        for attempt in range(1, max_retries + 1):
            response = manager.post(f"/dlq/jobs/{job_id}/dispatch")
            assert response.status_code == 400, response.text
            if attempt < max_retries:
                row = manager.http.get(f"/dlq/jobs/{job_id}").json()
                assert (row["status"], row["retry_count"]) == ("pending", attempt)

        assert manager.http.get(f"/dlq/jobs/{job_id}").status_code == 404
        archived = manager.http.get(f"/archive/jobs/{job_id}")
        assert archived.status_code == 200, archived.text
        assert "run" in archived.json()["error_message"]
        stats = manager.http.get("/stats/dlq", params={"pipeline_name": HOOKS}).json()
        assert stats["total_archived"] >= 1
        (row,) = [p for p in stats["pipelines"] if p["pipeline_name"] == HOOKS]
        assert row["archived"] >= 1

    def test_a_pipeline_dispatch_runs_the_good_params_over_kafka_and_retries_the_bad(
        self, manager: Manager, sink: Sink, channel: str, params: Params, db: Any
    ):
        _cancel_pending(manager, REQUIRED)
        dlq = manager
        bad = _queue_directly(db, REQUIRED, {})["id"]
        good = _schedule(dlq, REQUIRED, {**params(), "needed": "dlq-good"})["id"]

        response = dlq.post(f"/dlq/pipelines/{REQUIRED}/dispatch")
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["dispatched_count"] == 1
        assert dlq.wait(body["execution_id"])["state"] == "completed"
        assert_exactly_once(sink, channel, ["dlq-good"])
        assert dlq.http.get(f"/dlq/jobs/{good}").json()["status"] == "completed"
        bad_row = dlq.http.get(f"/dlq/jobs/{bad}").json()
        assert (bad_row["status"], bad_row["retry_count"]) == ("pending", 1)

        stats = dlq.http.get("/stats/dlq", params={"pipeline_name": REQUIRED}).json()
        (row,) = [p for p in stats["pipelines"] if p["pipeline_name"] == REQUIRED]
        assert row["pending"] >= 1 and row["oldest_pending_at"]

        failed = dlq.post(f"/dlq/pipelines/{REQUIRED}/dispatch")
        assert failed.status_code == 400, failed.text
        assert dlq.http.get(f"/dlq/jobs/{bad}").json()["retry_count"] == 2
        _cancel_pending(manager, REQUIRED)


@pytest.fixture
def db() -> Iterator[Any]:
    if not DATABASE_URL:
        pytest.skip("set E2E_DIST_DATABASE_URL to write execution rows")
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(DATABASE_URL)
    with Session(engine) as session:
        yield session
    engine.dispose()


def _paused_execution(db: Any, pipeline: str, *, plan_complete: bool, age: timedelta) -> str:
    from reflowfy.store.models import Execution

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    execution_id = f"dist-cov-b-{uuid.uuid4().hex[:12]}"
    db.add(
        Execution(
            execution_id=execution_id,
            pipeline_name=pipeline,
            state="paused",
            created_at=now - age,
            updated_at=now - age,
            runtime_params={"run": "dist-cov-b-never"},
            plan_complete=plan_complete,
        )
    )
    db.commit()
    return execution_id


class TestResumingRowsTheManagerDidNotPlan:
    def test_a_paused_execution_whose_pipeline_is_gone_fails_on_resume(
        self, manager: Manager, db: Any
    ):
        execution_id = _paused_execution(
            db, "dist_cov_b_gone", plan_complete=True, age=timedelta(0)
        )
        assert manager.post(f"/executions/{execution_id}/resume").status_code == 200
        stats = manager.wait(execution_id, states=("failed",), timeout=60)
        assert "not found in registry during recovery" in stats["error_message"]

    def test_a_paused_execution_whose_planner_died_fails_on_resume(self, manager: Manager, db: Any):
        execution_id = _paused_execution(db, HOOKS, plan_complete=False, age=timedelta(hours=1))
        assert manager.post(f"/executions/{execution_id}/resume").status_code == 200
        stats = manager.wait(execution_id, states=("failed",), timeout=60)
        assert "stopped while planning" in stats["error_message"]
        assert stats["total_jobs"] == 0
