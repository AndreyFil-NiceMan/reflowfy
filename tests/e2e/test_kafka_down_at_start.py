"""Kafka down when a distributed run starts: the dispatch loop backs off and keeps the run.

The local stack has a real broker (``reflofy-e2e-kafka``) and no worker, so a run asked for
with ``mode=distributed`` is planned and dispatched to Kafka and never consumed. With the
broker stopped the run used to fail at once with every job pending; now it stays running,
the loop logs ``dispatch_queue_unavailable`` and retries, and once the broker is back the
jobs are sent (``dispatched``). The run is then cancelled. Stops a service: ``serial``
(``tests/e2e/conftest.py``), so nothing runs beside it.
"""

import os
import subprocess
import time
from typing import Any, Dict, List

import httpx

from tests.e2e.conftest import ELASTICSEARCH_URL, REFLOW_MANAGER_URL

KAFKA = os.getenv("E2E_KAFKA_CONTAINER", "reflofy-e2e-kafka")


def _docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=120)


def _log_line(event: str, execution_id: str, timeout: float = 60) -> Dict[str, Any]:
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    hits: List[Any] = []
    while not hits and time.time() < deadline:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(
            f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search",
            json={"query": query, "size": 1},
            timeout=10,
        )
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if not hits:
            time.sleep(1)
    assert hits, f"no {event} log for {execution_id}"
    return dict(hits[0]["_source"])


def _job_states(manager: httpx.Client, execution_id: str) -> List[str]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return [j["state"] for j in response.json()]


def test_a_distributed_run_started_while_kafka_is_down_is_kept_and_sent_once_it_is_back() -> None:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60) as manager:
        _docker("stop", KAFKA)
        execution_id = ""
        try:
            response = manager.post(
                "/run",
                json={
                    "pipeline_name": "e2e_r2_counters",
                    "runtime_params": {"run": "kafka-down", "jobs": 3},
                    "mode": "distributed",
                },
            )
            assert response.status_code == 202, response.text
            execution_id = str(response.json()["execution_id"])

            line = _log_line("dispatch_queue_unavailable", execution_id)
            assert "dispatch retrying in" in line["message"], line
            time.sleep(5)
            stats = manager.get(f"/executions/{execution_id}/stats").json()
            assert stats["state"] == "running", stats  # it used to be failed by now
            assert set(_job_states(manager, execution_id)) == {"pending"}

            _docker("start", KAFKA)
            deadline = time.time() + 120
            states = _job_states(manager, execution_id)
            while "pending" in states and time.time() < deadline:
                time.sleep(2)
                states = _job_states(manager, execution_id)
            # No worker consumes them here: sent is as far as they go.
            assert states == ["dispatched"] * 3, states
        finally:
            _docker("start", KAFKA)
            if execution_id:
                manager.post(f"/executions/{execution_id}/cancel")
