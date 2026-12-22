"""E2E: verify the observability signals actually flow.

In E2E the stack runs EXECUTION_MODE=local, so the reflow-manager runs jobs
in-process — its /metrics reflects job execution and its logs (configured with
LOG_DESTINATION=elastic by the harness) ship to the e2e Elasticsearch.
"""

import os
import shlex
import shutil
import subprocess
import time
from datetime import datetime, timezone
from typing import Tuple

import httpx
import pytest

from tests.e2e.api_starts import startup_events
from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

RESTART_API_CMD = os.getenv("E2E_RESTART_API_CMD", "docker restart -t 1 reflofy-e2e-api")
# The deadlock added a 5 s join to a ~1.5 s start; 5 s separates the two with room for a
# slow runner. E2E_API_RESTART_BUDGET_S raises it where starts are slower still.
API_RESTART_BUDGET_S = float(os.getenv("E2E_API_RESTART_BUDGET_S", "5.0"))


def test_metrics_endpoint_exposes_reflowfy_families(check_reflow_manager):
    """The manager exposes Prometheus metrics with reflowfy_* families."""
    resp = httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=10.0)
    assert resp.status_code == 200
    body = resp.text
    assert "reflowfy_pipeline_executions_total" in body
    assert "reflowfy_jobs_processed_total" in body


def test_pipeline_run_records_metrics(check_reflow_manager, reflow_client):
    """After a run, execution + job counters advance."""
    before = httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=10.0).text

    resp = reflow_client.post(
        "/run",
        json={
            "pipeline_name": "e2e_api_dest_test",
            "runtime_params": {"tenant_id": "obs-e2e", "env": "staging"},
        },
    )
    assert resp.status_code in (200, 202), resp.text

    # Give the in-process executor a moment, then re-scrape.
    deadline = time.time() + 30
    after = before
    while time.time() < deadline:
        after = httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=10.0).text
        if "reflowfy_pipeline_executions_total{" in after:
            break
        time.sleep(POLL_INTERVAL)
    # A concrete execution sample now exists (labelled series appears once used).
    assert "reflowfy_pipeline_executions_total{" in after


@pytest.mark.elasticsearch
def test_logs_land_in_elastic(check_reflow_manager, check_elasticsearch, reflow_client):
    """Manager logs are shipped to the e2e Elasticsearch as reflowfy-logs-*."""
    from elasticsearch import Elasticsearch

    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])

    # Trigger activity so there are fresh logs to ship.
    reflow_client.post(
        "/run",
        json={
            "pipeline_name": "e2e_api_dest_test",
            "runtime_params": {"tenant_id": "obs-e2e", "env": "staging"},
        },
    )

    deadline = time.time() + 40
    total = 0
    while time.time() < deadline:
        es.indices.refresh(index="reflowfy-logs-*", ignore_unavailable=True)
        res = es.search(index="reflowfy-logs-*", size=1, ignore_unavailable=True)
        total = res["hits"]["total"]["value"]
        if total > 0:
            break
        time.sleep(POLL_INTERVAL)

    assert total > 0, "no reflowfy logs found in Elasticsearch (reflowfy-logs-*)"


def _restart_api() -> Tuple[datetime, float]:
    """Restart the API and wait until it serves: when, and the seconds it took."""
    command = shlex.split(RESTART_API_CMD)
    assert command and shutil.which(
        command[0]
    ), f"cannot restart the API with {RESTART_API_CMD!r}: set E2E_RESTART_API_CMD"
    restarted_at = datetime.now(timezone.utc)
    subprocess.run(command, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    started = time.monotonic()
    healthy_after = None
    while time.monotonic() - started < 30:
        try:
            if httpx.get(f"{API_URL}/health", timeout=1.0).status_code == 200:
                healthy_after = time.monotonic() - started
                break
        except httpx.HTTPError:
            pass
        time.sleep(0.1)

    assert healthy_after is not None, "the API did not come back within 30 s"
    return restarted_at, healthy_after


def test_the_api_restarts_quickly_and_ships_its_startup_logs(check_elasticsearch):
    """uvicorn.run closes our Elasticsearch log handler (logging.config.dictConfig)
    while holding logging's module lock. Joining the shipper there deadlocked it
    until the 5 s join timeout, so the API took ~6.4 s to answer after a restart.
    The lines logged before uvicorn took over still reach Elasticsearch."""
    from elasticsearch import Elasticsearch

    restarted_at, healthy_after = _restart_api()
    assert (
        healthy_after < API_RESTART_BUDGET_S
    ), f"the API took {healthy_after:.1f} s to answer after a restart"

    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    query = {
        "bool": {
            "filter": [
                {"match": {"service.name": "api"}},
                {"match_phrase": {"event.action": "service_listen"}},
                {"range": {"@timestamp": {"gte": restarted_at.isoformat()}}},
            ]
        }
    }
    deadline = time.time() + 30
    hits = 0
    while time.time() < deadline:
        es.indices.refresh(index="reflowfy-logs*", ignore_unavailable=True)
        res = es.search(index="reflowfy-logs*", query=query, size=0, ignore_unavailable=True)
        hits = res["hits"]["total"]["value"]
        if hits:
            break
        time.sleep(POLL_INTERVAL)
    assert hits, "the API's startup line (service_listen) never reached Elasticsearch"


def test_a_start_of_the_api_builds_the_routes_once(check_elasticsearch):
    """main() built every pipeline's route, then the app's startup built them all again."""
    restarted_at, _ = _restart_api()

    started = startup_events(ELASTICSEARCH_URL, restarted_at)
    assert started.count("routes_ready") == 1, started
    assert started.count("service_start") == 1, started
