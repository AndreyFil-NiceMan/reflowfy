"""A push without records, sent to a running manager: refused, with one error for the mistake."""

from typing import Any

import httpx

from tests.e2e.conftest import REFLOW_MANAGER_URL


def _refusal(records: Any) -> str:
    body = {"pipeline_name": "e2e_push_pipeline_test", "runtime_params": {"records": records}}
    refused = httpx.post(f"{REFLOW_MANAGER_URL}/run", json=body, timeout=60)
    assert refused.status_code == 422, refused.text
    return refused.text


def test_a_push_without_records_is_refused(check_reflow_manager: None) -> None:
    assert "'records' must not be empty" in _refusal([])
    no_list = _refusal(5)
    assert "'records' must be array, got int" in no_list and no_list.count("must be") == 1, no_list
