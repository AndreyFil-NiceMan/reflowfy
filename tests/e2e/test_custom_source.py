"""
E2E: a source defined in the user's project runs on the worker side.

``e2e_custom_source`` plans with its own ``E2ERangeSource.split()``; every job is
rebuilt from the serialized ``{type, config}`` by SourceFactory, which only knows the
class because it registered itself when discovery imported the pipeline module.

Prerequisites:
    - ReflowManager running on localhost:8002

Run with:
    pytest tests/e2e/test_custom_source.py -v
"""

import os
import uuid

import httpx
import pytest

from tests.e2e.conftest import ELASTICSEARCH_URL, MOCK_HTTP_URL
from tests.e2e.test_round2_fixes import _log_line

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
PIPELINE_NAME = "e2e_custom_source"


@pytest.fixture(scope="module")
def client(check_reflow_manager):
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


def test_custom_source_slices_are_rebuilt_and_fetched(client, wait_for_pipeline_completion):
    response = client.post(
        "/run",
        json={"pipeline_name": PIPELINE_NAME, "runtime_params": {"count": 25, "per_job": 10}},
    )
    if response.status_code == 404:
        pytest.skip(f"{PIPELINE_NAME} pipeline not registered")
    assert response.status_code == 202, response.text
    execution_id = response.json()["execution_id"]

    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "completed", stats
    assert stats["total_jobs"] == 3
    assert stats["jobs_completed"] == 3 and stats["jobs_failed"] == 0

    jobs = client.get(f"/executions/{execution_id}/jobs").json()
    assert sum(j["processed_records"] or 0 for j in jobs) == 25
    for job in jobs:
        source = job["job_payload"]["source"]
        assert source["type"] == "E2ERangeSource"
        # the literal key is in the job row, but never in an API response
        assert source["config"]["api_key"] == "***"
        assert "e2e-literal-key" not in str(job)


def test_a_secret_of_env_pipelines_reaches_the_services(client, wait_for_pipeline_completion):
    """Compose gave the containers only the settings it names, so ``secret("MY_TOKEN")``
    worked in `reflowfy test` and failed in the stack."""
    response = client.post("/run", json={"pipeline_name": "e2e_own_env", "runtime_params": {}})
    assert response.status_code == 202, response.text
    execution_id = response.json()["execution_id"]

    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "completed", stats
    job = client.get(f"/executions/{execution_id}/jobs").json()[0]
    assert job["job_payload"]["source"]["config"]["api_key"] == {"$secret": "E2E_PIPELINE_TOKEN"}
    assert "e2e-own-token" not in str(job)


@pytest.mark.parametrize(
    "shape, unit, warned",
    [("leaves_out", "default", True), ("from_config", "kg", False), ("takes_config", "kg", False)],
)
def test_an_argument_left_out_of_the_config_is_warned_about(
    client, wait_for_pipeline_completion, shape, unit, warned
):
    """The job reads with the argument's default, with no error: the warning is all there is."""
    run = f"shape-{uuid.uuid4().hex[:8]}"
    ids = []
    for _ in range(2):
        params = {"run": run, "shape": shape}
        response = client.post(
            "/run", json={"pipeline_name": "e2e_source_shapes", "runtime_params": params}
        )
        assert response.status_code == 202, response.text
        ids.append(response.json()["execution_id"])
        stats = wait_for_pipeline_completion(ids[-1])
        assert stats["state"] == "completed", stats
        # Lines are shipped in order: once this one is there, so is any warning of the run.
        _log_line("execution_finished", ids[-1])
    requests = httpx.get(f"{MOCK_HTTP_URL}/gaps/{run}/unit", timeout=10).json()["requests"]
    assert [request["body"]["unit"] for request in requests] == [unit, unit]

    events = [_warnings(execution_id) for execution_id in ids]
    assert events == ([1, 0] if warned else [0, 0])  # once per source type and config keys
    if warned:
        line = _log_line("source_config_incomplete", ids[0])
        assert "Source E2ELeavesOutUnit: constructor argument(s) unit are not in" in line["message"]


def _warnings(execution_id):
    wanted = {"event.action": "source_config_incomplete", "execution_id": execution_id}
    query = {"bool": {"filter": [{"match_phrase": {k: v}} for k, v in wanted.items()]}}
    url = f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_count"
    return httpx.post(url, json={"query": query}, timeout=10).json()["count"]
