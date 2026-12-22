"""What one start of the API does, read from the lines it logged (no clock: the time a
restart takes is ``test_observability.py``'s)."""

import os
import shlex
import subprocess
import time
from datetime import datetime, timezone

import httpx

from tests.e2e.api_starts import startup_events
from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL

RESTART_API_CMD = os.getenv("E2E_RESTART_API_CMD", "docker restart -t 1 reflofy-e2e-api")


def test_a_start_of_the_api_builds_the_routes_once(check_elasticsearch: None) -> None:
    """main() built every pipeline's route, then the app's startup built them all again."""
    restarted_at = datetime.now(timezone.utc)
    subprocess.run(shlex.split(RESTART_API_CMD), check=True, capture_output=True)
    _wait_until_it_serves()

    started = startup_events(ELASTICSEARCH_URL, restarted_at)
    assert started.count("routes_ready") == 1, started
    assert started.count("service_start") == 1, started


def _wait_until_it_serves() -> None:
    deadline = time.monotonic() + 60
    while True:
        try:
            if httpx.get(f"{API_URL}/health", timeout=1).status_code == 200:
                return
        except httpx.HTTPError:
            pass  # still starting
        assert time.monotonic() < deadline, "the API did not come back"
        time.sleep(0.1)
