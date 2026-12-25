"""The public API as the web UI uses it, over a run that went through Kafka to the workers.

The UI reads executions, jobs and stats from the API only, which forwards to the manager
(api/manager_proxy.py), so these tests go through ``E2E_DIST_API_URL`` (the local
Docker stack's API by default).
"""

import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest

from tests.e2e.contract_answers import check_console_reads
from tests.e2e.jobs_indexes import assert_the_next_manager_builds_them
from tests.e2e_distributed.helpers import API_URL, Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_abstract"
TOKEN = os.getenv("REFLOWFY_API_TOKEN", "").strip()
# As the UI does once signed in: the token when the deployment needs one.
HEADERS = {"Authorization": f"Bearer {TOKEN}"} if TOKEN else {}


@pytest.fixture
def ui() -> Iterator[httpx.Client]:
    # Through the API or not at all: the manager's own routes would prove nothing about
    # the forwarding these tests are for.
    with httpx.Client(base_url=API_URL, timeout=60.0, headers=HEADERS) as client:
        yield client


def test_a_distributed_run_is_listed_and_read_back_through_the_api(
    manager: Manager, sink: Sink, channel: str, params: Params, ui: httpx.Client
):
    started = datetime.now(timezone.utc) - timedelta(seconds=60)  # clock skew
    execution = manager.run(PIPELINE, params(total=200, per_job=50))
    stats = manager.wait(execution)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(1, 201))

    # Only runs started since this one: parallel tests run dist_abstract too.
    listed = ui.get(
        "/executions",
        params={"pipeline": PIPELINE, "since": started.isoformat(), "limit": 500},
    ).json()
    row = next(e for e in listed if e["execution_id"] == execution)
    assert (row["state"], row["jobs_completed"]) == ("completed", 4)

    assert ui.get(f"/executions/{execution}/stats").json()["jobs_completed"] == 4
    jobs = ui.get(f"/executions/{execution}/jobs", params={"limit": 10}).json()
    assert [j["state"] for j in jobs] == ["completed"] * 4
    # Each job's stats were written by a worker, and reach the UI as they are.
    assert sum(j["stats"]["records_output"] for j in jobs) == 200


def test_a_distributed_run_says_its_mode_and_the_records_its_workers_moved(
    manager: Manager, sink: Sink, channel: str, params: Params, ui: httpx.Client
):
    execution = manager.run(PIPELINE, params(total=120, per_job=30), mode="distributed")
    assert manager.wait(execution)["state"] == "completed"
    assert_exactly_once(sink, channel, range(1, 121))

    stats = ui.get(f"/executions/{execution}/stats").json()
    # Four workers' jobs, each added to the execution in the commit that finished it.
    assert stats["mode"] == "distributed"
    assert (stats["records_in"], stats["records_out"]) == (120, 120)
    assert stats["records_skipped"] == 0


def test_a_distributed_run_says_what_started_it_and_what_each_workers_steps_did(
    manager: Manager, sink: Sink, channel: str, params: Params, ui: httpx.Client
):
    execution = manager.run(PIPELINE, params(total=60, per_job=20), mode="distributed")
    assert manager.wait(execution)["state"] == "completed"
    assert_exactly_once(sink, channel, range(1, 61))

    assert ui.get(f"/executions/{execution}/stats").json()["triggered_by"] == "api"
    by_trigger = ui.get(
        "/executions", params={"pipeline": PIPELINE, "triggered_by": "api", "limit": 500}
    ).json()
    assert execution in [e["execution_id"] for e in by_trigger]

    # Written by the workers, one entry per step of each job.
    jobs = ui.get(f"/executions/{execution}/jobs", params={"limit": 10}).json()
    steps = [s for j in jobs for s in j["stats"]["steps"]]
    assert [(s["name"], s["records_in"], s["records_out"]) for s in steps] == [
        ("dist_behaviors", 20, 20)
    ] * 3
    assert all(s["duration_ms"] >= 0 for s in steps)
    # And where each job sent them (the worker records the destination's class).
    assert [j["stats"]["destination_type"] for j in jobs] == ["ApiDestination"] * 3

    # Planned and driven by the manager, finished by the workers: started in between.
    stats = ui.get(f"/executions/{execution}/stats").json()
    created, started, ended = (
        datetime.fromisoformat(stats[k]) for k in ("created_at", "started_at", "completed_at")
    )
    assert created <= started <= ended
    assert stats["started_at"] in [e["started_at"] for e in by_trigger]


def test_a_distributed_run_reports_its_window_rate_errors_and_trimmed_jobs(
    manager: Manager, sink: Sink, channel: str, params: Params, ui: httpx.Client
):
    since = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    # Two jobs of 30 records; the workers fail the second one (RuntimeError).
    execution = manager.run(PIPELINE, params(total=60, per_job=30, fail_jobs="1"))
    assert manager.wait(execution)["state"] == "failed"

    stats = ui.get(f"/executions/{execution}/stats").json()
    assert stats["max_in_flight"] >= 1
    assert sum(stats["jobs_per_minute"]) == 2  # what the workers finished, by minute

    compact = ui.get(f"/executions/{execution}/jobs", params={"compact": "true"}).json()
    assert [j["job_payload"]["_truncated"] for j in compact] == [{"source.config.records": 30}] * 2

    groups = ui.get(f"/executions/{execution}/errors", params={"group": "error_type"}).json()
    assert [(g["error_type"], g["count"]) for g in groups] == [("RuntimeError", 1)]
    assert "injected failure in job 1" in groups[0]["sample_error_message"]
    across = ui.get(
        "/stats/errors", params={"since": since, "pipeline": PIPELINE, "error_type": "RuntimeError"}
    ).json()
    assert [(g["error_type"], g["pipelines"]) for g in across["groups"]] == [
        ("RuntimeError", [PIPELINE])
    ]
    assert groups[0]["sample_execution_id"] == execution

    # The Overview's range, counted over what the workers wrote.
    [ranged] = ui.get(
        "/stats/errors", params={"since": since, "error_type": "RuntimeError", "parts": 5}
    ).json()["groups"]
    # Other tests' jobs fail with it too, maybe between the answer's two reads.
    assert len(ranged["over_time"]) == 5 and sum(ranged["over_time"]) >= 1
    timeline = ui.get("/stats/timeline", params={"since": since, "step": 60}).json()
    [mine] = [p for p in timeline["pipelines"] if p["pipeline"] == PIPELINE]
    assert mine["completed"] >= 1 and mine["failed"] >= 1 and mine["records_out"] >= 30
    assert sum(b["failed"] for b in timeline["buckets"]) == timeline["total"]["failed"]
    active = ui.get("/executions", params={"active_since": since, "limit": 500}).json()
    assert execution in [e["execution_id"] for e in active]

    hourly = ui.get("/stats/overview", params={"since": since}).json()["hourly"]
    assert sum(h["failed"] for h in hourly) >= 1
    assert sum(h["records_in"] for h in hourly) >= 30


def test_a_finished_run_cannot_be_cancelled_through_the_api(
    manager: Manager, params: Params, ui: httpx.Client
):
    execution = manager.run(PIPELINE, params(total=20, per_job=10))
    assert manager.wait(execution)["state"] == "completed"

    assert ui.post(f"/executions/{execution}/cancel").status_code == 409


def test_the_pipeline_metadata_carries_its_description(manager: Manager, ui: httpx.Client):
    pipeline = manager.http.get(f"/pipelines/{PIPELINE}").json()

    assert pipeline["description"] == "Distributed E2E: generated records -> sink"
    # The API's list (the ui fixture) adds what kind it is.
    listed = {p["name"]: p for p in ui.get("/pipelines").json()["pipelines"]}
    assert listed[PIPELINE]["description"] == pipeline["description"]
    assert listed[PIPELINE]["kind"] == "pull"
    # What a job does, without a run. The destination needs the run's `run` param, so it is
    # not described; the jobs come from define_jobs, so there is no one source either.
    assert listed[PIPELINE]["steps"] == [{"name": "dist_behaviors", "mode": "sync"}]
    assert (listed[PIPELINE]["source"], listed[PIPELINE]["destination"]) == (None, None)
    assert (listed[PIPELINE]["has_end_hook"], listed[PIPELINE]["end_hooks"]) == (False, [])
    assert listed[PIPELINE]["computes_rate_limit"] is False
    hooked = listed["dist_gaps_hooks"]
    assert hooked["computes_rate_limit"] is True
    assert "on_execution_failed" in hooked["end_hooks"]
    assert "on_execution_cancelled" in listed["dist_cov_b_hooks"]["end_hooks"]
    # Every one that has a run route says where, the two kinds alike.
    assert listed[PIPELINE]["run_path"] == f"/pipelines/{PIPELINE}/run"

    # The schedule board, through the API. dist_scheduled is paused between runs, but
    # test_schedules.py resumes it for a while (that test checks both states); either way
    # its row has three fire times exactly when it may fire.
    board = ui.get("/schedules", params={"upcoming": 3}).json()["schedules"]
    (scheduled,) = [s for s in board if s["pipeline_name"] == "dist_scheduled"]
    may_fire = scheduled["enabled"] and not scheduled["paused"]
    assert len(scheduled["upcoming_runs"]) == (3 if may_fire else 0), scheduled
    assert "last_execution_state" in scheduled


def test_the_api_tells_the_ui_its_version_and_whether_a_token_is_needed(manager: Manager):
    with httpx.Client(base_url=API_URL, timeout=30.0, headers=HEADERS) as api:
        config = api.get("/config").json()
        health = manager.http.get("/health").json()

    # The API and the manager the UI talks to through it run the same release.
    assert config["version"] == health["version"]
    # The suite sends REFLOWFY_API_TOKEN when the deployment needs one: auth says so.
    assert config["auth"] is bool(TOKEN)
    assert config["kibana_url"] is None or config["kibana_url"].startswith("http")


def test_the_api_serves_the_console(manager: Manager):
    # No token: the console's files are open (they hold no data); its data is not.
    with httpx.Client(base_url=API_URL, timeout=30.0) as api:
        page = api.get("/ui/")
        assert page.status_code == 200, page.text
        assert "default-src 'self'" in page.headers["content-security-policy"]
        script = re.search(r'src="\./(assets/[^"]+\.js)"', page.text)
        assert script, page.text
        assert api.get(f"/ui/{script.group(1)}").status_code == 200
        missing = api.get("/ui/assets/not-built.js")
        assert missing.status_code == 404
        assert missing.headers["content-security-policy"] == page.headers["content-security-policy"]
        if TOKEN:
            assert api.get("/executions").status_code == 401


def _wait_for_every_index(engine: Any) -> None:
    from sqlalchemy import text

    from reflowfy.reflow_manager.database import INDEXES

    deadline = datetime.now(timezone.utc) + timedelta(seconds=60)
    while True:
        with engine.connect() as conn:
            found = dict(
                conn.execute(
                    text(
                        "SELECT c.relname, i.indisvalid FROM pg_class c JOIN pg_index i"
                        " ON i.indexrelid = c.oid WHERE c.relname = ANY(:names)"
                    ),
                    {"names": list(INDEXES)},
                ).all()
            )
        if found == dict.fromkeys(INDEXES, True):
            return
        # A manager that has just started may still be building
        assert datetime.now(timezone.utc) < deadline, found
        time.sleep(1.0)


@pytest.fixture
def database() -> Iterator[Any]:
    database_url = os.getenv("E2E_DIST_DATABASE_URL", "")
    assert database_url, "set E2E_DIST_DATABASE_URL (the deployment's Postgres as tests reach it)"
    from sqlalchemy import create_engine

    engine = create_engine(database_url)
    yield engine
    engine.dispose()


def test_the_deployments_manager_built_every_index_the_console_reads_through(
    manager: Manager, database: Any
):
    """The manager builds the indexes an upgrade adds on a thread of its own, after it
    answers: on this deployment they all end up there and valid (none left INVALID by a
    build that died, none missing)."""
    assert manager.http.get("/health").status_code == 200
    _wait_for_every_index(database)


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_a_jobs_table_from_before_the_dispatch_indexes_gets_them(database: Any, chaos: Any):
    """As an upgrade finds it: the table is there, the dispatch loop's indexes are not. The
    manager that starts next builds them, with the definitions a new table has."""
    assert_the_next_manager_builds_them(database, chaos.restart_manager)


def test_the_platform_health_reads_the_kafka_lag_and_the_workers_through_the_api(
    ui: httpx.Client,
):
    """The console's System page reads GET /system/health from the API, which forwards it:
    in distributed mode that report carries the job topic's partitions and the workers."""
    answer = ui.get("/system/health")
    assert answer.status_code == 200, answer.text
    body = answer.json()
    assert body["mode"] == "distributed"
    by_name = {c["name"]: c for c in body["components"]}
    assert list(by_name) == ["manager", "postgres", "kafka", "workers"]
    assert by_name["kafka"]["partitions"], by_name["kafka"]
    online = [w for w in body["workers"] if w["status"] == "online"]
    assert by_name["workers"]["online"] == len(online) > 0
    assert all(isinstance(w["job_outcomes"], dict) for w in body["workers"])


def test_every_answer_the_console_reads_holds_its_contract_over_kafka(
    manager: Manager, sink: Sink, channel: str, params: Params, ui: httpx.Client
):
    """The console's API types are generated from the contracts the routes declare: a
    deployment with workers (their rows in /system/health, jobs a worker wrote the stats of)
    must answer what they say."""
    since = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    execution = manager.run(PIPELINE, params(total=100, per_job=25), mode="distributed")
    assert manager.wait(execution)["state"] == "completed"
    assert_exactly_once(sink, channel, range(1, 101))

    answers = check_console_reads(ui, execution, since)

    health = answers["/system/health?[]"]
    assert health["mode"] == "distributed"
    assert health["workers"], health
    jobs = answers[f"/executions/{execution}/jobs?['compact']"]
    assert [j["state"] for j in jobs] == ["completed"] * 4
