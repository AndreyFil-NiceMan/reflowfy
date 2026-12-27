"""A push without records, sent to a running manager."""

import httpx

from tests.e2e.conftest import REFLOW_MANAGER_URL


def test_a_push_without_records_is_refused(check_reflow_manager: None) -> None:
    body = {"pipeline_name": "e2e_push_pipeline_test", "runtime_params": {"records": []}}
    refused = httpx.post(f"{REFLOW_MANAGER_URL}/run", json=body, timeout=60)
    assert refused.status_code == 422 and "'records' must not be empty" in refused.text
