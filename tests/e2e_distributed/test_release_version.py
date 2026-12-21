"""Distributed: the deployed manager runs the version this tree releases."""

import reflowfy
from tests.e2e_distributed.helpers import Manager


def test_the_manager_reports_the_released_version(manager: Manager) -> None:
    response = manager.http.get("/health")
    assert response.status_code == 200
    assert response.json()["version"] == reflowfy.__version__ == "1.1.17"
