"""E2E: the services on the stack run the version this tree releases (the wheel built from it)."""

import httpx

import reflowfy
from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL


def test_the_api_reports_the_released_version() -> None:
    response = httpx.get(f"{API_URL}/health", timeout=10)
    assert response.status_code == 200
    assert response.json()["version"] == reflowfy.__version__ == "1.1.16"


def test_the_manager_reports_the_released_version(check_reflow_manager: None) -> None:
    response = httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=10)
    assert response.status_code == 200
    assert response.json()["version"] == reflowfy.__version__ == "1.1.16"
