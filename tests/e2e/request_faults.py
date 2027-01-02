"""What both suites check of ``test_pipelines/request_faults_pipelines.py`` and of the
requests the services refuse."""

import json
import time
from typing import Any, Dict, List, Tuple

import httpx
from sqlalchemy import create_engine, text

from tests.e2e.polling import POLL_INTERVAL

RATIO = "e2e_request_ratio"
PARKED = "e2e_request_parked_retry"

JSON = {"content-type": "application/json"}


def check_refusals(client: httpx.Client) -> None:
    """Values PostgreSQL or Python cannot hold: each was a 500 of the manager, and a 502
    ("The manager is unavailable") of the API."""
    asked: List[Tuple[str, str, Dict[str, Any]]] = [
        ("GET", "/executions/a%00b/stats", {}),
        ("GET", "/executions?pipeline=%00", {}),
        ("PATCH", "/executions/none/rate-limit", {"content": '{"rate_limit": 1e999}'}),
        (
            "POST",
            "/archaeologist/run",
            {
                "content": f'{{"pipeline_name": "{RATIO}", "rate_limit": 1e999, "found": '
                '{"source": "s", "index": "i", "id_field": "f", "query": {}, "pit_id": "p", '
                '"records": 1, "digest": "d"}}'
            },
        ),
        (
            "POST",
            "/dlq/schedule",
            {
                "content": f'{{"pipeline_name": "{RATIO}", "job_payload": {{}}, '
                '"delay_minutes": 99999999999}'
            },
        ),
        (
            "POST",
            "/dlq/schedule",
            {"content": f'{{"pipeline_name": "{RATIO}", "job_payload": {{"note": NaN}}}}'},
        ),
    ]
    for method, path, body in asked:
        answer = client.request(method, path, headers=JSON, **body)
        assert answer.status_code == 422, f"{method} {path}: {answer.status_code} {answer.text}"
    for path in ("/executions/a%00b/stats", "/executions?pipeline=%00"):
        assert "NUL" in client.get(path).json()["detail"]
    # A time that leaves the calendar on its way to UTC is the calendar's end: all since then.
    for asked_for in ("limit=1", "limit=1&since=0001-01-01T00:00:00%2B14:00"):
        assert client.get(f"/executions?{asked_for}").status_code == 200, asked_for


def check_a_dispatch_that_cannot_start(
    client: httpx.Client, ready: httpx.Client, database_url: str
) -> None:
    """An entry whose parameters the pipeline took when it was queued and refuses today: a new
    version has other choices. Queueing it now is refused, so the row is changed instead."""
    entry = {"pipeline_name": RATIO, "job_payload": {"ratio": 0.5}, "delay_minutes": 5000}
    scheduled = ready.post("/dlq/schedule", json=entry)
    assert scheduled.status_code in (200, 201), scheduled.text
    engine = create_engine(database_url)
    try:
        with engine.begin() as db:
            changed = db.execute(
                text("UPDATE dlq_jobs SET job_payload = :payload WHERE id = :id"),
                {"payload": json.dumps({"ratio": 7.5}), "id": scheduled.json()["id"]},
            )
        assert changed.rowcount == 1
        answer = client.post(f"/dlq/pipelines/{RATIO}/dispatch")
        assert answer.status_code == 400 and "ratio" in answer.json()["detail"], answer.text
    finally:
        engine.dispose()
        ready.delete(f"/dlq/jobs/{scheduled.json()['id']}")


def check_a_number_names_its_choice(api: httpx.Client, wait: Any) -> None:
    """A form that read the choices as JSON writes 1.0 as 1, which was refused as none of
    [0.5, 1.0]."""
    found = next(p for p in api.get("/pipelines").json()["pipelines"] if p["name"] == RATIO)
    started = api.post(found["run_path"], params={"ratio": "1"})
    assert started.status_code in (200, 202), started.text
    stats = wait(started.json()["execution_id"])
    assert (stats["state"], stats["runtime_params"]["ratio"]) == ("completed", 1.0), stats
    refused = api.post(found["run_path"], params={"ratio": "one"})
    assert refused.status_code == 422, refused.text


def check_the_newest_of_each_pipeline(client: httpx.Client) -> None:
    rows = client.get("/executions", params={"latest": "true", "limit": 200}).json()
    names = [row["pipeline_name"] for row in rows]
    assert RATIO in names and len(names) == len(set(names)), names
    newest = client.get("/executions", params={"pipeline": RATIO, "limit": 1}).json()
    assert [r["execution_id"] for r in rows if r["pipeline_name"] == RATIO] == [
        newest[0]["execution_id"]
    ]


def check_jobs_waiting_for_a_retry_hold_nobody(manager: httpx.Client) -> None:
    """Two jobs of a limited run fail and wait a minute for their retry. The third is sent
    meanwhile: they held both places of the run until their wait was over."""
    started = manager.post("/run", json={"pipeline_name": PARKED, "runtime_params": {}})
    assert started.status_code == 202, started.text
    execution_id = started.json()["execution_id"]
    try:
        # How fast a job is done depends on what else waits in the topic: the third only has
        # to be sent while the two others wait. They wait a minute, and did hold it that long.
        deadline = time.time() + 180
        waiting: List[Dict[str, Any]] = []
        sent = 0
        while time.time() < deadline and not (len(waiting) == 2 and sent == 3):
            time.sleep(POLL_INTERVAL)
            jobs = manager.get(f"/executions/{execution_id}/jobs").json()
            sent = sum(j["state"] != "pending" or j["parked_sent"] is not None for j in jobs)
            waiting = [
                j
                for j in jobs
                if j["state"] == "pending" and (j["stats"] or {}).get("retry_scheduled")
            ]
            assert not any(j["state"] == "failed" for j in jobs), jobs
        assert (len(waiting), sent) == (2, 3), jobs
        assert all(j["parked_sent"] is not None for j in waiting), waiting
    finally:
        manager.post(f"/executions/{execution_id}/cancel")


def check_the_database_options(
    manager: httpx.Client, database_url: str, application_name: str
) -> None:
    """The stack's own DATABASE_URL carries options, as `sslmode`, in libpq's names. The
    driver of the workers refused them: no job was ever claimed, and the run never ended."""
    started = manager.post(
        "/run", json={"pipeline_name": RATIO, "runtime_params": {"ratio": 0.5}}
    ).json()
    deadline = time.time() + 45
    stats: Dict[str, Any] = {}
    while time.time() < deadline and stats.get("state") != "completed":
        time.sleep(POLL_INTERVAL)
        stats = manager.get(f"/executions/{started['execution_id']}/stats").json()
    assert (stats["state"], stats["jobs_failed"]) == ("completed", 0), stats
    engine = create_engine(database_url)
    try:
        with engine.connect() as db:
            sessions = db.execute(
                text("SELECT count(*) FROM pg_stat_activity WHERE application_name = :name"),
                {"name": application_name},
            ).scalar_one()
    finally:
        engine.dispose()
    assert sessions > 0
