"""E2E: runs that overlap while the first is still sending (enable_duplicate_records=False).

Pipeline: tests/e2e/test_pipelines/dedup_overlap_pipeline.py. The second run used to drop
the records the first had claimed and finish, so when the first then failed nobody sent
them. It now waits for the first run's outcome.
"""

import os
import time
import uuid
from collections import Counter
from typing import Any, Dict

import httpx
import pytest
from sqlalchemy import create_engine, text

from tests.e2e.conftest import SQL_CONNECTION_URL
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")


@pytest.fixture(scope="module")
def client(check_reflow_manager):
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as c:
        yield c


@pytest.fixture
def run() -> str:
    return f"overlap-{uuid.uuid4().hex[:10]}"


def _start(client: httpx.Client, params: Dict[str, Any], **options: Any) -> str:
    body = {"pipeline_name": "e2e_dedup_overlap", "runtime_params": params, **options}
    response = client.post("/run", json=body)
    assert response.status_code == 202, response.text
    return response.json()["execution_id"]


def _job(client: httpx.Client, execution_id: str) -> Dict[str, Any]:
    jobs = client.get(f"/executions/{execution_id}/jobs").json()
    jobs = jobs["jobs"] if isinstance(jobs, dict) else jobs
    return jobs[0] if jobs else {}


def _until(what: Any, timeout: float = 60) -> Any:
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = what()
        if value:
            return value
        time.sleep(POLL_INTERVAL)
    raise TimeoutError("the expected state was not reached")


def _end(client: httpx.Client, execution_id: str) -> str:
    def ended() -> Any:
        state = client.get(f"/executions/{execution_id}/stats").json()["state"]
        return state if state in ("completed", "failed", "cancelled") else None

    return _until(ended)


def _sent(run: str) -> Counter:
    log = httpx.get(f"{MOCK_URL}/gaps/{run}/overlap", timeout=10).json()["requests"]
    return Counter(r["id"] for request in log for r in request["body"]["records"])


def _claims(run_job: str) -> int:
    engine = create_engine(SQL_CONNECTION_URL)
    try:
        with engine.connect() as db:
            return db.execute(
                text("SELECT count(*) FROM processed_records WHERE job_id = :job"), {"job": run_job}
            ).scalar_one()
    finally:
        engine.dispose()


def _claiming(client: httpx.Client, execution_id: str) -> Any:
    """Its job holds its records' claims (it is in its send)."""
    return _claims(_job(client, execution_id).get("job_id", ""))


@pytest.mark.parametrize("fails", [True, False])
def test_a_run_waits_for_the_one_that_holds_its_records(client, run, fails):
    first = _start(client, {"run": run, "last": 4, "hold_s": 4, "fail": fails})
    _until(lambda: _claiming(client, first))
    second = _start(client, {"run": run, "first": 3, "last": 6})

    assert _end(client, first) == ("failed" if fails else "completed")
    assert _end(client, second) == "completed"

    # 3 and 4 are in both runs: sent once, by the second when the first failed.
    assert _sent(run) == Counter({i: 1 for i in (range(3, 7) if fails else range(1, 7))})
    stats = _job(client, second)["stats"]
    assert stats["dedup_waits"] >= 1
    assert stats["records_deduplicated"] == (0 if fails else 2)


def test_claims_of_a_job_whose_worker_died_do_not_block_the_next_run(client, run):
    first = _start(client, {"run": run})
    assert _end(client, first) == "completed"
    dead = _job(client, first)["job_id"]
    engine = create_engine(SQL_CONNECTION_URL)
    with engine.begin() as db:
        # As the lease sweep leaves a job whose worker vanished too often: failed, its
        # claims never given back.
        db.execute(text("UPDATE jobs SET state = 'failed' WHERE job_id = :job"), {"job": dead})
    engine.dispose()

    second = _start(client, {"run": run})
    assert _end(client, second) == "completed"
    assert _sent(run) == Counter({i: 2 for i in range(1, 5)})  # once more, by the second run
    assert _claims(dead) == 0


def test_what_a_parked_job_sent_stays_sent_when_its_run_fails(client, run):
    """60 records a minute, parked every 10 s: 10 records are sent, then the run is failed."""
    first = _start(client, {"run": run, "last": 14}, record_rate_limit=60)
    parked = _until(lambda: (_job(client, first).get("stats") or {}).get("parked") and _sent(run))
    assert 0 < len(parked) < 14
    failed = client.patch(
        f"/executions/{first}/state", json={"state": "failed", "error_message": "test"}
    )
    assert failed.status_code == 200, failed.text

    second = _start(client, {"run": run, "last": 14})
    assert _end(client, second) == "completed"
    assert _sent(run) == Counter({i: 1 for i in range(1, 15)})
    assert _job(client, second)["stats"]["records_deduplicated"] >= len(parked)


def test_a_retried_job_gets_past_its_own_claims(client, run):
    """Its worker died holding the claims; the retry runs the same job, so it sends."""
    first = _start(client, {"run": run})
    assert _end(client, first) == "completed"
    engine = create_engine(SQL_CONNECTION_URL)
    with engine.begin() as db:
        db.execute(
            # With a new end, as a real failure has: the history may hold the first one.
            text(
                "UPDATE jobs SET state = 'failed', completed_at = timezone('UTC', now()) "
                "WHERE execution_id = :run"
            ),
            {"run": first},
        )
    engine.dispose()
    assert _claims(_job(client, first)["job_id"]) == 4  # what the retry meets

    # Forced: a slow ClickHouse is no part of this test, and answers it with a 409.
    retried = client.post(f"/executions/{first}/retry-failed", params={"force": "true"})
    assert retried.status_code < 300, retried.text
    assert _until(lambda: sum(_sent(run).values()) == 8)
    assert _end(client, first) == "completed"
    assert _sent(run) == Counter({i: 2 for i in range(1, 5)})


def test_a_parked_job_waits_between_two_slices(client, run):
    """60 records a minute, 10 a slice: the second slice's records are held by another run."""
    other = _start(client, {"run": run, "first": 11, "last": 14, "hold_s": 20, "fail": True})
    _until(lambda: _claiming(client, other))
    limited = _start(client, {"run": run, "last": 14}, record_rate_limit=60)

    assert _end(client, limited) == "completed"
    assert _end(client, other) == "failed"
    assert _sent(run) == Counter({i: 1 for i in range(1, 15)})
    stats = _job(client, limited)["stats"]
    assert stats["record_rate_parks"] >= 1
    assert stats["dedup_waits"] >= 1
