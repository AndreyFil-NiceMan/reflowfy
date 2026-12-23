"""The limits and reason of a scheduled (DLQ) run, and the reason of an API run, on runs
whose jobs go through Kafka to the workers.

``dist_record_rate`` has a record limit of its own (1200 a minute) and no job limit, so a run
that lost what its DLQ job asked for shows it. No other test queues DLQ jobs for it.
"""

import os
from typing import Any, Callable, Dict

import httpx

from tests.e2e_distributed.helpers import API_URL, Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_record_rate"
TOKEN = os.getenv("REFLOWFY_API_TOKEN", "").strip()
HEADERS = {"Authorization": f"Bearer {TOKEN}"} if TOKEN else {}


def test_a_dlq_jobs_limits_reach_the_workers_and_each_record_arrives_once(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    limits = {"rate_limit": 600.0, "record_rate_limit": 2400.0}
    body = {
        "pipeline_name": PIPELINE,
        "job_payload": params(total=60, per_job=20),
        "delay_minutes": 600,
        **limits,
    }
    for reason in ("the outage", "asked by finance"):
        scheduled = manager.post("/dlq/schedule", json={**body, "reason": reason})
        assert scheduled.status_code == 201, scheduled.text

    dispatched = manager.post(f"/dlq/pipelines/{PIPELINE}/dispatch")

    assert dispatched.status_code == 200, dispatched.text
    (execution,) = dispatched.json()["execution_ids"]  # same params and limits: one run
    stats = manager.wait(execution)
    assert stats["state"] == "completed", stats
    assert {name: stats[name] for name in limits} == limits
    assert stats["reason"] == "the outage; asked by finance"
    assert_exactly_once(sink, channel, range(1, 61))
    # The workers sent at the DLQ job's rate, not the pipeline's 1200.
    assert {job["stats"]["record_rate_limit"] for job in manager.jobs(execution)} == {2400.0}


def test_the_reason_of_an_api_run_is_kept_while_the_workers_run_it(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    with httpx.Client(base_url=API_URL, timeout=60.0, headers=HEADERS) as api:
        response = api.post(
            f"/pipelines/{PIPELINE}/run",
            params={**params(total=20, per_job=10), "run_reason": " audit of May "},
        )
        assert response.status_code == 200, response.text
        execution = response.json()["execution_id"]
        assert manager.wait(execution)["state"] == "completed"
        assert api.get(f"/executions/{execution}/stats").json()["reason"] == "audit of May"
    assert_exactly_once(sink, channel, range(1, 21))
