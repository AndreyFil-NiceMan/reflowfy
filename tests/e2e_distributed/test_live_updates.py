"""Live updates over a run the workers do: ``GET /events`` through the API tells of each job
they finish, without the reader asking for anything."""

import os
from typing import Any, Callable, Dict

import httpx

from tests.e2e.live_events import events, follow
from tests.e2e_distributed.helpers import API_URL, Manager, Sink, assert_exactly_once

TOKEN = os.getenv("REFLOWFY_API_TOKEN", "").strip()
HEADERS = {"Authorization": f"Bearer {TOKEN}"} if TOKEN else {}


def test_the_jobs_the_workers_finish_are_told_as_they_do(
    manager: Manager, sink: Sink, channel: str, params: Callable[..., Dict[str, Any]]
) -> None:
    """The run goes at 12 jobs a minute until the reader has been told of some of its jobs, and
    only then at full speed: it cannot end before that, however long the feed rests."""
    execution = manager.run("dist_abstract", params(total=600, per_job=50), rate_limit=12)
    told = 0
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
            nonlocal told
            name, data = event
            rows = [data] if name == "execution" else data
            for row in rows:
                if row["execution_id"] != execution:
                    continue
                if not told and 0 < row["jobs_completed"] < 12:
                    told = row["jobs_completed"]
                    faster = manager.http.patch(
                        f"/executions/{execution}/rate-limit", json={"rate_limit": 6000}
                    )
                    assert faster.status_code == 200, faster.text
                if row["state"] == "completed":
                    ended[name] = row
            return set(ended) == {"execution", "executions"}

        follow(events(answer), both, within=120)
    assert ended["execution"]["jobs_completed"] == ended["executions"]["jobs_completed"] == 12
    assert told, "the reader was told of the end, but of no job before it"
    assert ended["executions"]["records_out"] == 600
    assert_exactly_once(sink, channel, range(1, 601))
