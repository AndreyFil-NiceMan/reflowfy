"""Why a run was started, and the limits a scheduled (DLQ) run starts with, over the real
HTTP API: ``run_reason`` on a pipeline's run route, ``reason`` on the manager's ``/run``,
and ``rate_limit`` / ``record_rate_limit`` / ``reason`` on ``/dlq/schedule``.

``e2e_record_rate_test`` has a record limit of its own (600) and no job limit, so a run that
lost what its DLQ job asked for shows it. No other test queues DLQ jobs for it.
"""

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from reflowfy.api.routes import create_pipeline_routes
from reflowfy.core.abstract_pipeline import PipelineParameter
from reflowfy.store.models import DLQJob
from tests.e2e.conftest import API_URL, SQL_CONNECTION_URL
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.received_traces import wait_for_span

MOCK_API_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091").removesuffix("/webhook")
PIPELINE = "e2e_record_rate_test"
FAR = 600  # minutes: never due while a test runs
LIMITS = {"rate_limit": 3000.0, "record_rate_limit": 6000.0}
CONTROLS = ("rate_limit", "record_rate_limit", "reason")


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


@pytest.fixture
def run_key() -> str:
    return f"run-controls-{uuid.uuid4().hex[:10]}"


@pytest.fixture
def schedule(api: httpx.Client) -> Iterator[Any]:
    """POST /dlq/schedule through the API; what is still pending afterwards is cancelled."""
    created: List[int] = []

    def post(params: Dict[str, Any], delay: int = FAR, **controls: Any) -> Dict[str, Any]:
        response = api.post(
            "/dlq/schedule",
            json={
                "pipeline_name": PIPELINE,
                "job_payload": params,
                "delay_minutes": delay,
                **controls,
            },
        )
        assert response.status_code == 201, response.text
        created.append(response.json()["id"])
        return dict(response.json())

    yield post
    for job_id in created:
        api.delete(f"/dlq/jobs/{job_id}")


def _controls(row: Dict[str, Any]) -> Dict[str, Any]:
    return {name: row[name] for name in CONTROLS}


def _received(run_key: str) -> List[int]:
    items = httpx.get(f"{MOCK_API_URL}/items/{run_key}", timeout=10.0).json()["received"]
    return sorted(int(item["item_id"]) for item in items)


class TestReason:
    def test_the_run_route_keeps_the_reason_on_the_execution(
        self, api: httpx.Client, run_key: str, wait_for_pipeline_completion: Any
    ):
        response = api.post(
            f"/pipelines/{PIPELINE}/run",
            params={
                "run": run_key,
                "count": 4,
                "run_reason": "  re-read https://ann:s3cret@files.example/may for the audit ",
            },
        )
        assert response.status_code == 200, response.text
        execution = response.json()["execution_id"]

        shown = "re-read https://ann:***@files.example/may for the audit"
        assert api.get(f"/executions/{execution}/stats").json()["reason"] == shown
        listed = api.get("/executions", params={"pipeline": PIPELINE, "limit": 200}).json()
        assert [e["reason"] for e in listed if e["execution_id"] == execution] == [shown]
        # The route's own parameter, not one of the pipeline's.
        ended = wait_for_pipeline_completion(execution)
        assert ended["state"] == "completed", ended
        assert "run_reason" not in ended["runtime_params"]
        assert ended["reason"] == shown

    def test_the_reason_is_not_in_the_requests_span(self, api: httpx.Client, run_key: str):
        """The stack exports the API's request spans, whose URL holds the query string."""
        secret = f"because-{run_key}"
        query = {"run": run_key, "count": 1, "dest": "console", "run_reason": secret}
        trace_id = uuid.uuid4().hex
        sampled = {"traceparent": f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"}
        answer = api.post(f"/pipelines/{PIPELINE}/run", params=query, headers=sampled)
        assert answer.status_code == 200, answer.text

        spans = str(wait_for_span(trace_id, f"POST /pipelines/{PIPELINE}/run"))

        assert "run_reason=***" in spans and secret not in spans

    def test_a_blank_reason_is_none_and_one_too_long_is_refused(
        self, api: httpx.Client, reflow_client: httpx.Client, run_key: str
    ):
        query = {"run": run_key, "count": 1}
        blank = api.post(f"/pipelines/{PIPELINE}/run", params={**query, "run_reason": "   "})
        assert blank.status_code == 200, blank.text
        stats = api.get(f"/executions/{blank.json()['execution_id']}/stats").json()
        assert stats["reason"] is None

        long = api.post(f"/pipelines/{PIPELINE}/run", params={**query, "run_reason": "x" * 501})
        assert long.status_code == 422, long.text
        # Refused by the manager, whose answer quotes the request: the API passes on why only.
        given = {**query, "run_reason": "for the audit", "rate_limit": -7654}
        by_manager = api.post(f"/pipelines/{PIPELINE}/run", params=given)
        assert by_manager.status_code == 422 and "rate_limit" in by_manager.text, by_manager.text
        assert "7654" not in by_manager.text
        refused = f"{run_key}-refused"
        body = {"pipeline_name": PIPELINE, "runtime_params": query, "execution_id": refused}
        assert reflow_client.post("/run", json={**body, "reason": "x" * 501}).status_code == 422
        assert api.get(f"/executions/{refused}/stats").status_code == 404

    def test_a_pipeline_that_declares_run_reason_gets_no_route(self):
        pipeline = SimpleNamespace(
            name="run_controls_clash",
            get_all_parameters=lambda: [PipelineParameter(name="run_reason", param_type=str)],
        )
        with pytest.raises(ValueError, match="run_reason.*collide"):
            create_pipeline_routes(FastAPI(), pipeline, None)


class TestDLQRunControls:
    def test_jobs_with_the_same_limits_share_a_run_that_carries_them(
        self,
        api: httpx.Client,
        schedule: Any,
        run_key: str,
        wait_for_pipeline_completion: Any,
    ):
        params = {"run": run_key, "count": 6}
        first = schedule(params, **LIMITS, reason=" the outage ")
        assert _controls(first) == {**LIMITS, "reason": "the outage"}
        assert _controls(api.get(f"/dlq/jobs/{first['id']}").json()) == _controls(first)
        second = schedule(params, **LIMITS, reason="asked by finance")
        other = schedule(params, rate_limit=0)

        dispatched = api.post(f"/dlq/pipelines/{PIPELINE}/dispatch")
        assert dispatched.status_code == 200, dispatched.text
        assert dispatched.json()["dispatched_count"] == 3, dispatched.text

        runs = [
            api.get(f"/dlq/jobs/{job['id']}").json()["execution_id"]
            for job in (first, second, other)
        ]
        assert runs[0] == runs[1] != runs[2]
        # Read once it ended: planning, which resolves the rates, wrote over the job rate.
        merged = wait_for_pipeline_completion(runs[0])
        assert (merged["state"], merged["triggered_by"]) == ("completed", "dlq"), merged
        assert _controls(merged) == {**LIMITS, "reason": "the outage; asked by finance"}
        own = wait_for_pipeline_completion(runs[2])
        # 0: no job limit. Not said: the pipeline's own record limit.
        assert _controls(own) == {"rate_limit": None, "record_rate_limit": 600.0, "reason": None}
        # One delivery per execution, not per DLQ job.
        assert _received(run_key) == sorted([*range(1, 7)] * 2)

    def test_long_reasons_of_one_run_are_cut_to_fit(self, api: httpx.Client, schedule: Any):
        params = {"run": "cut", "count": 1, "dest": "console"}
        for letter in "ab":
            schedule(params, reason=letter * 300)

        body = api.post(f"/dlq/pipelines/{PIPELINE}/dispatch").json()

        assert len(body["execution_ids"]) == 1, body
        reason = api.get(f"/executions/{body['execution_id']}/stats").json()["reason"]
        assert reason == "a" * 300 + "; " + "b" * 197 + "…"

    def test_a_due_job_starts_its_run_with_its_limits(
        self,
        api: httpx.Client,
        schedule: Any,
        run_key: str,
        wait_for_pipeline_completion: Any,
    ):
        job = schedule({"run": run_key, "count": 3}, delay=0, **LIMITS, reason="nightly redo")

        deadline = time.time() + 60  # the DLQ scheduler polls every 5 s in E2E
        while job["status"] == "pending" and time.time() < deadline:
            time.sleep(POLL_INTERVAL)
            job = api.get(f"/dlq/jobs/{job['id']}").json()

        assert job["status"] == "completed", job
        stats = wait_for_pipeline_completion(job["execution_id"])
        assert _controls(stats) == {**LIMITS, "reason": "nightly redo"}
        assert _received(run_key) == [1, 2, 3]

    @pytest.mark.parametrize(
        "bad", [{"rate_limit": -1}, {"record_rate_limit": -1}, {"reason": "x" * 501}]
    )
    def test_a_bad_limit_or_reason_is_a_422(self, api: httpx.Client, bad: Dict[str, Any]):
        body = {"pipeline_name": PIPELINE, "job_payload": {"run": "refused"}, **bad}
        assert api.post("/dlq/schedule", json=body).status_code == 422

    def test_the_archive_keeps_what_the_job_asked_for(self, api: httpx.Client):
        """Its pipeline is gone, so the row is written directly (the API refuses it)."""
        controls = {**LIMITS, "reason": "the outage"}
        engine = create_engine(SQL_CONNECTION_URL)
        try:
            with Session(engine) as db:
                job = DLQJob(
                    pipeline_name=f"e2e_gone_{uuid.uuid4().hex[:6]}",
                    job_payload={},
                    scheduled_at=datetime.now(timezone.utc).replace(tzinfo=None)
                    + timedelta(minutes=FAR),
                    delay_minutes=FAR,
                    max_retries=1,
                    **controls,
                )
                db.add(job)
                db.commit()
                job_id = job.id
        finally:
            engine.dispose()

        assert api.post(f"/dlq/jobs/{job_id}/dispatch").status_code == 400

        assert _controls(api.get(f"/archive/jobs/{job_id}").json()) == controls
