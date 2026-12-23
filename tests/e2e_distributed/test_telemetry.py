"""Workers' spans and metrics, through the collector to ClickHouse, over Kafka.

- The trace the API answers for a job is the one its worker sent, whichever worker ran it.
- Every worker the collector scrapes is a process of its own on ``/analytics/system``.
"""

from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Set

import httpx

from tests.e2e.received_traces import job_traces
from tests.e2e_distributed.helpers import Manager
from tests.e2e_distributed.test_analytics_api import _eventually, _get, api

__all__ = ["api"]  # the fixture

Params = Callable[..., Dict[str, Any]]


def test_the_trace_of_a_job_is_the_one_its_worker_sent(
    manager: Manager, params: Params, api: httpx.Client
) -> None:
    execution = manager.run("dist_abstract", params(total=200, per_job=10, fail_jobs="3"))
    assert manager.wait(execution)["state"] == "failed"
    jobs = [j for j in manager.jobs(execution) if j["stats"]["trace_kept"]]
    sent = job_traces(jobs)
    assert any(j["state"] == "failed" for j in jobs)
    for job in jobs:
        answer = _eventually(
            lambda: _get(api, f"/analytics/jobs/{job['job_id']}/trace"), lambda a: a["available"]
        )
        assert answer["available"], answer
        assert {s["service"] for s in answer["spans"]} == {"worker"}
        assert {s["span_id"] for s in answer["spans"]} == {
            s["span_id"] for s in sent[job["job_id"]]
        }
        [top] = [s for s in answer["spans"] if s["name"] == "process_job"]
        assert top["failed"] is (job["state"] == "failed")


def test_every_scraped_worker_is_a_process_of_its_own(api: httpx.Client) -> None:
    since = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()

    def workers(answer: Dict[str, Any]) -> Set[str]:
        return {
            p["instance"]
            for p in answer["processes"]
            if p["service"] == "worker" and p["cpu_cores"] and p["memory_bytes"]
        }

    answer = _eventually(
        lambda: _get(api, "/analytics/system", **{"from": since}), lambda a: len(workers(a)) >= 2
    )
    assert workers(answer) == {"worker:9100", "worker-2:9100"}
    seen = datetime.fromisoformat(answer["processes"][0]["last_seen_at"])
    assert datetime.now(timezone.utc) - seen < timedelta(minutes=2)
