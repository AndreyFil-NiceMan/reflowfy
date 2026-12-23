"""Two dispatch races, on a distributed deployment (``E2E_DIST_DATABASE_URL``: its
Postgres as the tests reach it). Each test is the second party of the race itself, so
neither depends on timing.

- ``PATCH …/rate-limit`` creating a run's bucket while another session inserts it (the
  drive loop does at its start) used to fail on the primary key, a 500.
- A resumed loop standing by for another manager's lease used to take that lease once it
  went stale even though the run had been cancelled meanwhile; it now ends without
  dispatching (``dispatch_skipped``) and never owns it.
"""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest
from sqlalchemy import Engine, create_engine, text

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")
PIPELINE = "dist_analytics"
Params = Callable[..., Dict[str, Any]]


@pytest.fixture
def engine() -> Iterator[Engine]:
    assert (
        DATABASE_URL
    ), "set E2E_DIST_DATABASE_URL (the deployment's Postgres as the tests reach it)"
    made = create_engine(DATABASE_URL)
    yield made
    made.dispose()


def _records(n: int) -> list[Dict[str, Any]]:
    return [{"id": i} for i in range(n)]


def _logged(event: str, execution_id: str, timeout: float = 45) -> bool:
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    while time.time() < deadline:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        found = httpx.post(
            f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json={"query": query, "size": 1}, timeout=10
        )
        if found.status_code == 200 and found.json()["hits"]["hits"]:
            return True
        time.sleep(1)
    return False


def test_a_rate_change_while_another_writer_makes_the_bucket_lands(
    manager: Manager, sink: Sink, channel: str, params: Params, engine: Engine
) -> None:
    # The run has no job rate, so its job bucket is made by nothing but the PATCH; this
    # test inserts that key first and holds it open. Paused, the run cannot end before
    # the PATCH (which would answer 409); it is resumed once the rate has changed.
    records = _records(200)
    execution_id = manager.run(PIPELINE, params(records=records))
    assert manager.post(f"/executions/{execution_id}/pause").status_code == 200
    with engine.connect() as other, ThreadPoolExecutor(1) as pool:
        insert = other.begin()
        other.execute(
            text(
                "INSERT INTO rate_limit_state"
                " (pipeline_name, tokens, max_tokens, refill_rate, last_update)"
                " VALUES (:key, 1, 1, 1, now() AT TIME ZONE 'utc')"
            ),
            {"key": f"{PIPELINE}:{execution_id}"},
        )
        patch = pool.submit(
            manager.http.patch,
            f"/executions/{execution_id}/rate-limit",
            json={"rate_limit": 6000},
        )
        time.sleep(2)  # the PATCH is waiting on this insert's key now
        assert not patch.done(), patch.result().text
        insert.commit()
        answer = patch.result(timeout=30)
    assert answer.status_code == 200, answer.text
    assert manager.post(f"/executions/{execution_id}/resume").status_code == 200

    stats = manager.wait(execution_id, timeout=180)
    assert stats["state"] == "completed" and stats["rate_limit"] == 6000, stats
    assert_exactly_once(sink, channel, [r["id"] for r in records])


def test_a_loop_standing_by_does_not_take_a_cancelled_runs_lease(
    manager: Manager, params: Params, engine: Engine
) -> None:
    execution_id = manager.run(PIPELINE, params(records=_records(200)), rate_limit=30)
    manager.wait_jobs(execution_id, at_least=1)
    assert manager.post(f"/executions/{execution_id}/pause").status_code == 200
    time.sleep(3)  # the loop sees the pause and releases its lease
    with engine.begin() as conn:  # a live lease of another manager's loop
        conn.execute(
            text(
                "UPDATE executions SET driver_id = 'another-manager:dist',"
                " driver_heartbeat_at = now() AT TIME ZONE 'utc' WHERE execution_id = :id"
            ),
            {"id": execution_id},
        )

    assert manager.post(f"/executions/{execution_id}/resume").status_code == 200
    assert _logged("driver_standby", execution_id, timeout=30)
    assert manager.post(f"/executions/{execution_id}/cancel").status_code == 200
    with engine.begin() as conn:  # that lease goes stale before the loop's next try
        conn.execute(
            text(
                "UPDATE executions SET driver_heartbeat_at ="
                " now() AT TIME ZONE 'utc' - interval '1 hour' WHERE execution_id = :id"
            ),
            {"id": execution_id},
        )

    assert _logged("dispatch_skipped", execution_id), "the standing-by loop took the run"
    with engine.connect() as conn:
        driver = conn.execute(
            text("SELECT driver_id FROM executions WHERE execution_id = :id"),
            {"id": execution_id},
        ).scalar_one()
        # The run's job and record buckets are gone, not left by the loop.
        buckets = conn.execute(
            text("SELECT pipeline_name FROM rate_limit_state WHERE pipeline_name LIKE :k"),
            {"k": f"%:{execution_id}%"},
        ).all()
    assert driver == "another-manager:dist"
    assert buckets == []
    assert manager.stats(execution_id)["state"] == "cancelled"


def _bucket_updates(engine: Engine) -> int:
    """How many times a token bucket was written, as Postgres counts it."""
    with engine.connect() as db:
        return db.execute(
            text("SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'rate_limit_state'")
        ).scalar_one()


def test_a_fast_rate_takes_its_tokens_in_groups(
    manager: Manager, sink: Sink, channel: str, params: Params, engine: Engine
) -> None:
    """300 jobs at 1000/s, more than one loop sends: tokens are taken for several jobs at
    once. It was one transaction on the bucket's row for every job. Other tests' runs
    write their buckets too, so one try of three has to show it. A transaction a job never
    does: Postgres may hold back a session's last second of counts, about 100 of the 300."""
    jobs, written = 300, []
    for attempt in range(3):
        before = _bucket_updates(engine)
        execution = manager.run("dist_abstract", params(total=jobs, per_job=1), rate_limit=60000)
        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_completed"]) == ("completed", jobs), stats
        time.sleep(1.5)
        written.append(_bucket_updates(engine) - before)
        if attempt == 0:
            assert_exactly_once(sink, channel, range(1, jobs + 1))
        if written[-1] <= 100:
            return
    raise AssertionError(f"{written} updates of the buckets for {jobs} jobs a run")


def test_grouped_tokens_keep_the_job_rate(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    """121 jobs at 30 a second need 4 s: nothing is sent ahead of its token."""
    execution = manager.run("dist_abstract", params(total=121, per_job=1), rate_limit=1800)
    stats = manager.wait(execution)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(1, 122))
    times = [batch["at"] for batch in sink.batches(channel)]
    # The first arrival may be up to a second late (a worker's first job connects).
    assert max(times) - min(times) >= 3.0
