"""Live updates over a run the workers do: ``GET /events`` through the API tells of each job
they finish, without the reader asking for anything."""

import os
from typing import Any, Callable, Dict

import httpx

from tests.e2e.live_events import events, follow
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "")
TOKEN = os.getenv("REFLOWFY_API_TOKEN", "").strip()
HEADERS = {"Authorization": f"Bearer {TOKEN}"} if TOKEN else {}


def test_the_jobs_the_workers_finish_are_told_as_they_do(
    manager: Manager, sink: Sink, channel: str, params: Callable[..., Dict[str, Any]]
) -> None:
    assert API_URL, "set E2E_DIST_API_URL to the deployment's API (the UI's only backend)"
    execution = manager.run("dist_abstract", params(total=600, per_job=50, slow_s=2))
    seen = set()
    with httpx.stream(
        "GET",
        f"{API_URL}/events",
        params={"execution": execution},
        headers=HEADERS,
        timeout=30,
    ) as answer:
        assert answer.status_code == 200
        ended: Dict[str, Any] = {}

        def both(event: Any) -> bool:
            name, data = event
            rows = [data] if name == "execution" else data
            for row in rows:
                if row["execution_id"] != execution:
                    continue
                seen.add(row["jobs_completed"])
                if row["state"] == "completed":
                    ended[name] = row
            return set(ended) == {"execution", "executions"}

        follow(events(answer), both, within=120)
    assert ended["execution"]["jobs_completed"] == ended["executions"]["jobs_completed"] == 12
    # Two rounds of six workers, 2 s each: told in between, not only at the end.
    assert any(0 < jobs < 12 for jobs in seen), seen
    assert ended["executions"]["records_out"] == 600
    assert_exactly_once(sink, channel, range(1, 601))
