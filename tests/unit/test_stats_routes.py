"""`/stats/*` routes (stats_routes.py) against a real SQLite database.

Each endpoint is checked on an empty database, on a database holding executions and jobs in
every state, and with its pipeline filter, asserting that the counts add up.
"""

import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.app as app_module
from reflowfy.reflow_manager.database import get_db
from reflowfy.store.models import Base, DLQJob, DLQJobArchive, Execution, Job

T0 = datetime(2026, 1, 1, 12, 0, 0)


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(
        f"sqlite:///{tmp_path}/stats.db",
        connect_args={"timeout": 30, "check_same_thread": False},
    )
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def db(engine) -> Session:
    session = sessionmaker(bind=engine)()
    yield session
    session.close()


@pytest.fixture
def client(engine):
    factory = sessionmaker(bind=engine)

    def override():
        session = factory()
        try:
            yield session
        finally:
            session.close()

    app_module.app.dependency_overrides[get_db] = override
    yield TestClient(app_module.app)
    app_module.app.dependency_overrides.clear()


def _execution(db: Session, eid: str, pipeline: str, state: str, minutes: int, **cols: Any) -> None:
    db.add(
        Execution(
            execution_id=eid,
            pipeline_name=pipeline,
            state=state,
            created_at=T0 + timedelta(minutes=minutes),
            **cols,
        )
    )


def _jobs(db: Session, eid: str, **states: int) -> None:
    for state, count in states.items():
        for i in range(count):
            db.add(
                Job(
                    job_id=f"{eid}-{state}-{i}",
                    execution_id=eid,
                    job_payload={},
                    batch_number=1,
                    state=state,
                )
            )


def _dlq(db: Session, pipeline: str, status: str, retry_count: int = 0, minutes: int = 0) -> None:
    db.add(
        DLQJob(
            job_payload={"k": 1},
            pipeline_name=pipeline,
            scheduled_at=T0,
            delay_minutes=5,
            status=status,
            retry_count=retry_count,
            created_at=T0 + timedelta(minutes=minutes),
        )
    )


def _archive(db: Session, pipeline: str) -> None:
    db.add(
        DLQJobArchive(
            job_payload={},
            pipeline_name=pipeline,
            delay_minutes=5,
            retry_count=5,
            max_retries=5,
            created_at=T0,
        )
    )


@pytest.fixture
def mixed(db: Session) -> Session:
    """alpha: 3 executions / 11 jobs, beta: 2 executions / 3 jobs, gamma: 1 execution, no jobs."""
    _execution(db, "a1", "alpha", "completed", 1, total_jobs=4, jobs_completed=3, jobs_failed=1)
    _execution(
        db, "a2", "alpha", "failed", 2, error_message="boom", completed_at=T0 + timedelta(hours=1)
    )
    _execution(db, "a3", "alpha", "running", 3)
    _execution(db, "b1", "beta", "completed", 4)
    _execution(db, "b2", "beta", "failed", 5, completed_at=T0 + timedelta(hours=2))
    _execution(db, "g1", "gamma", "pending", 6)
    db.flush()
    _jobs(db, "a1", completed=3, failed=1)
    _jobs(db, "a2", failed=2, cancelled=1)
    _jobs(db, "a3", pending=1, running=1, deduplicated=1, dispatched=1)
    _jobs(db, "b1", completed=2)
    _jobs(db, "b2", failed=1)
    _dlq(db, "alpha", "pending", 0, minutes=10)
    _dlq(db, "alpha", "pending", 0, minutes=5)
    _dlq(db, "alpha", "cancelled", 3)
    _dlq(db, "beta", "completed", 1)
    _archive(db, "alpha")
    _archive(db, "gamma")
    db.commit()
    return db


def _by_name(pipelines: list) -> Dict[str, Dict[str, Any]]:
    return {p["pipeline_name"]: p for p in pipelines}


# ----- /stats/overview --------------------------------------------------------------


def test_overview_on_an_empty_database(client):
    body = client.get("/stats/overview").json()
    assert body == {
        "total_executions": 0,
        "executions_by_state": {},
        "total_jobs": 0,
        "jobs_by_state": {},
        "success_rate": 100.0,
        "dlq": {},
    }


def test_overview_counts_jobs_from_the_state_alone(client, engine, mixed):
    """Any other column makes Postgres read every job's row, payload and all, where the index
    on state holds the answer."""
    asked = []

    def record(conn: Any, cursor: Any, statement: str, *_: Any) -> None:
        asked.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    body = client.get("/stats/overview").json()

    [jobs] = [statement for statement in asked if "FROM jobs" in statement]
    assert set(re.findall(r"jobs\.(\w+)", jobs)) == {"state"}
    assert body["total_jobs"] == 14


def test_overview_counts_every_state(client, mixed):
    body = client.get("/stats/overview").json()

    assert body["total_executions"] == 6
    assert body["executions_by_state"] == {
        "completed": 2,
        "failed": 2,
        "running": 1,
        "pending": 1,
    }
    assert body["jobs_by_state"] == {
        "completed": 5,
        "failed": 4,
        "cancelled": 1,
        "pending": 1,
        "running": 1,
        "deduplicated": 1,
        "dispatched": 1,
    }
    assert body["total_jobs"] == sum(body["jobs_by_state"].values()) == 14
    # cancelled / deduplicated jobs do not count as finished for the success rate
    assert body["success_rate"] == round(5 / 9 * 100, 2)
    assert body["dlq"] == {"pending": 2, "cancelled": 1, "completed": 1}


# ----- /stats/pipelines -------------------------------------------------------------


def test_pipeline_stats_on_an_empty_database(client):
    assert client.get("/stats/pipelines").json() == {"pipelines": []}


def test_pipeline_stats_per_pipeline(client, mixed):
    pipelines = _by_name(client.get("/stats/pipelines").json()["pipelines"])

    assert set(pipelines) == {"alpha", "beta", "gamma"}
    alpha = pipelines["alpha"]
    assert alpha["total_executions"] == 3
    assert alpha["executions_by_state"] == {"completed": 1, "failed": 1, "running": 1}
    assert (alpha["total_jobs"], alpha["jobs_completed"], alpha["jobs_failed"]) == (11, 3, 3)
    assert alpha["success_rate"] == 50.0
    assert alpha["last_execution_at"] == (T0 + timedelta(minutes=3)).isoformat()

    beta = pipelines["beta"]
    assert (beta["total_jobs"], beta["jobs_completed"], beta["jobs_failed"]) == (3, 2, 1)
    assert beta["success_rate"] == round(2 / 3 * 100, 2)

    # an execution with no jobs yet still gets every field
    gamma = pipelines["gamma"]
    assert gamma["total_executions"] == 1
    assert (gamma["total_jobs"], gamma["jobs_completed"], gamma["jobs_failed"]) == (0, 0, 0)
    assert gamma["success_rate"] == 100.0

    assert sum(p["total_jobs"] for p in pipelines.values()) == 14


# ----- /stats/pipelines/{name} ------------------------------------------------------


def test_pipeline_detail_unknown_pipeline_is_404(client, monkeypatch):
    from reflowfy.core.registry import pipeline_registry

    monkeypatch.setattr(pipeline_registry, "get", lambda name: None)
    response = client.get("/stats/pipelines/nope")
    assert response.status_code == 404
    assert "nope" in response.json()["detail"]


def test_pipeline_detail_registered_but_never_run(client, monkeypatch):
    from reflowfy.core.registry import pipeline_registry

    meta = {"name": "fresh", "rate_limit": 7, "parameters": [], "schedule": None}
    monkeypatch.setattr(
        pipeline_registry,
        "get",
        lambda name: SimpleNamespace(to_dict=lambda: meta) if name == "fresh" else None,
    )

    body = client.get("/stats/pipelines/fresh").json()

    assert body["pipeline_name"] == "fresh"
    assert body["total_executions"] == 0 and body["recent_executions"] == []
    assert body["success_rate"] == 100.0
    assert body["rate_limit"] == 7  # registry metadata merged in
    assert "name" not in body  # ... but not its duplicate "name" key


def test_pipeline_detail_with_history(client, mixed):
    body = client.get("/stats/pipelines/alpha").json()

    assert body["total_executions"] == 3
    assert body["executions_by_state"] == {"completed": 1, "failed": 1, "running": 1}
    assert (body["total_jobs"], body["jobs_completed"], body["jobs_failed"]) == (11, 3, 3)
    assert body["success_rate"] == 50.0
    recent = body["recent_executions"]
    assert [e["execution_id"] for e in recent] == ["a3", "a2", "a1"]  # newest first
    a2 = recent[1]
    assert a2["state"] == "failed" and a2["error_message"] == "boom"
    assert a2["completed_at"] == (T0 + timedelta(hours=1)).isoformat()
    assert recent[0]["completed_at"] is None
    a1 = recent[2]
    assert (a1["total_jobs"], a1["jobs_completed"], a1["jobs_failed"]) == (4, 3, 1)


def test_pipeline_detail_limit(client, mixed):
    body = client.get("/stats/pipelines/alpha", params={"limit": 2}).json()
    assert [e["execution_id"] for e in body["recent_executions"]] == ["a3", "a2"]
    assert body["total_executions"] == 3  # the limit only trims the list


# ----- /stats/failures --------------------------------------------------------------


def test_failures_on_an_empty_database(client):
    assert client.get("/stats/failures").json() == {
        "failed_executions": [],
        "total_failed_executions": 0,
        "total_failed_jobs": 0,
    }


def test_failures_across_pipelines(client, mixed):
    body = client.get("/stats/failures").json()

    assert body["total_failed_executions"] == 2
    assert body["total_failed_jobs"] == 4  # alpha 3 + beta 1, any execution state
    # most recently completed first
    assert [e["execution_id"] for e in body["failed_executions"]] == ["b2", "a2"]
    a2 = body["failed_executions"][1]
    assert a2["pipeline_name"] == "alpha" and a2["error_message"] == "boom"


def test_failures_filtered_by_pipeline_and_limited(client, mixed):
    alpha = client.get("/stats/failures", params={"pipeline_name": "alpha"}).json()
    assert alpha["total_failed_executions"] == 1
    assert alpha["total_failed_jobs"] == 3
    assert [e["execution_id"] for e in alpha["failed_executions"]] == ["a2"]

    limited = client.get("/stats/failures", params={"limit": 1}).json()
    assert len(limited["failed_executions"]) == 1
    assert limited["total_failed_executions"] == 2  # the total ignores the limit

    none = client.get("/stats/failures", params={"pipeline_name": "gamma"}).json()
    assert none["total_failed_executions"] == 0 and none["total_failed_jobs"] == 0


def test_failures_count_each_runs_failed_jobs_now(client, db):
    """The row's own counter stays at 0 when jobs fail after the run ended."""
    _execution(db, "late", "p", "failed", 0, jobs_failed=0)
    _jobs(db, "late", failed=3, completed=1)
    db.commit()

    body = client.get("/stats/failures").json()

    assert body["failed_executions"][0]["jobs_failed"] == body["total_failed_jobs"] == 3


# ----- /stats/dlq -------------------------------------------------------------------


def test_dlq_stats_on_an_empty_database(client):
    assert client.get("/stats/dlq").json() == {
        "total_dlq_jobs": 0,
        "jobs_by_status": {},
        "total_archived": 0,
        "pipelines": [],
    }


def test_dlq_stats_across_pipelines(client, mixed):
    body = client.get("/stats/dlq").json()

    assert body["total_dlq_jobs"] == 4
    assert body["jobs_by_status"] == {"pending": 2, "cancelled": 1, "completed": 1}
    assert body["total_archived"] == 2
    pipelines = _by_name(body["pipelines"])
    assert set(pipelines) == {"alpha", "beta", "gamma"}

    alpha = pipelines["alpha"]
    assert (alpha["pending"], alpha["cancelled"], alpha["completed"]) == (2, 1, 0)
    assert "processing" not in alpha and "failed" not in alpha  # never-written statuses
    assert alpha["archived"] == 1
    assert alpha["oldest_pending_at"] == (T0 + timedelta(minutes=5)).isoformat()

    assert pipelines["beta"]["completed"] == 1 and pipelines["beta"]["oldest_pending_at"] is None
    assert pipelines["beta"]["avg_retry_count"] == 1.0
    # a pipeline with only archived jobs still appears
    gamma = pipelines["gamma"]
    assert gamma["archived"] == 1 and gamma["pending"] == 0 and gamma["avg_retry_count"] == 0.0


def test_dlq_stats_filtered_by_pipeline(client, mixed):
    body = client.get("/stats/dlq", params={"pipeline_name": "alpha"}).json()

    assert body["total_dlq_jobs"] == 3
    assert body["jobs_by_status"] == {"pending": 2, "cancelled": 1}
    assert body["total_archived"] == 1
    assert [p["pipeline_name"] for p in body["pipelines"]] == ["alpha"]

    gamma = client.get("/stats/dlq", params={"pipeline_name": "gamma"}).json()
    assert gamma["total_dlq_jobs"] == 0 and gamma["total_archived"] == 1
    assert [p["pipeline_name"] for p in gamma["pipelines"]] == ["gamma"]


def test_dlq_avg_retry_count_covers_every_status(client, mixed):
    alpha = _by_name(client.get("/stats/dlq").json()["pipelines"])["alpha"]
    # alpha's DLQ jobs have retry counts 0, 0 and 3
    assert alpha["avg_retry_count"] == 1.0


@pytest.mark.parametrize(
    "path, params",
    [
        ("/stats/pipelines/alpha", {"limit": -1}),
        ("/stats/pipelines/alpha", {"limit": 0}),
        ("/stats/failures", {"limit": -1}),
    ],
)
def test_a_limit_below_one_is_a_422_not_a_500(client, mixed, path, params):
    """Postgres rejects LIMIT -1: it used to reach the database and answer 500."""
    response = client.get(path, params=params)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", "limit"]


# ----- since: hourly counts and error groups -------------------------------------------


def utc_now() -> datetime:
    """This process's now, as naive UTC (sqlite's clock is this process's too)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _recent(db: Session) -> None:
    now = utc_now()
    _execution(db, "r1", "alpha", "failed", 0)
    _execution(db, "r2", "beta", "failed", 0)
    for job_id, eid, state, kind in (
        ("r-a", "r1", "failed", "KeyError"),
        ("r-b", "r1", "completed", None),
        ("r-c", "r2", "failed", "KeyError"),
        ("r-d", "r2", "failed", "TimeoutError"),
    ):
        db.add(
            Job(
                job_id=job_id,
                execution_id=eid,
                job_payload={},
                batch_number=1,
                state=state,
                completed_at=now - timedelta(minutes=5),
                stats={"error_type": kind, "records_input": 4} if kind else {"records_input": 4},
            )
        )
    db.add(
        Job(
            job_id="r-old",
            execution_id="r1",
            job_payload={},
            batch_number=1,
            state="failed",
            completed_at=now - timedelta(days=3),
            stats={"error_type": "KeyError"},
        )
    )
    db.commit()


def test_overview_since_adds_hourly_counts(client, db):
    _recent(db)
    since = (utc_now() - timedelta(hours=2)).isoformat()

    body = client.get("/stats/overview", params={"since": since}).json()

    assert body["since"] == since
    hours = [h["hour"] for h in body["hourly"]]
    assert hours[0] == since[:13] + ":00:00"  # the hour `since` falls in
    assert hours[-1] == utc_now().isoformat()[:13] + ":00:00"  # the hour in progress
    assert sum(h["failed"] for h in body["hourly"]) == 3
    assert sum(h["completed"] for h in body["hourly"]) == 1
    assert sum(h["records_in"] for h in body["hourly"]) == 16
    assert "hourly" not in client.get("/stats/overview").json()


def test_since_more_than_31_days_back_is_422(client):
    since = (utc_now() - timedelta(days=40)).isoformat() + "+00:00"
    for path in ("/stats/overview", "/stats/errors"):
        response = client.get(path, params={"since": since})
        assert response.status_code == 422 and "31 days" in response.json()["detail"]


def test_since_is_bounded_on_the_databases_clock(client, monkeypatch):
    """The bound is counted back from the database's now, the clock the buckets are cut on:
    with the database a year behind this process, 30 days before its now is still allowed."""
    from reflowfy.reflow_manager import stats_routes

    db_now = utc_now() - timedelta(days=365)
    monkeypatch.setattr(stats_routes, "database_now", lambda db: db_now)
    allowed = (db_now - timedelta(days=30)).isoformat()
    refused = (db_now - timedelta(days=32)).isoformat()
    for path in ("/stats/overview", "/stats/errors"):
        assert client.get(path, params={"since": allowed}).status_code == 200
        assert client.get(path, params={"since": refused}).status_code == 422


def test_error_groups_across_executions(client, db):
    _recent(db)

    every = client.get("/stats/errors").json()
    assert every["since"] is None and every["total_failed_jobs"] == 4
    assert [(g["error_type"], g["count"]) for g in every["groups"]] == [
        ("KeyError", 3),
        ("TimeoutError", 1),
    ]

    since = (utc_now() - timedelta(hours=1)).isoformat()
    recent = client.get("/stats/errors", params={"since": since}).json()
    assert recent["since"] == since and recent["total_failed_jobs"] == 3
    (key,) = [g for g in recent["groups"] if g["error_type"] == "KeyError"]
    assert key["pipelines"] == ["alpha", "beta"] and key["executions"] == 2

    beta = client.get("/stats/errors", params={"pipeline": "beta", "error_type": "KeyError"})
    assert [(g["error_type"], g["pipelines"]) for g in beta.json()["groups"]] == [
        ("KeyError", ["beta"])
    ]


def test_error_groups_on_an_empty_database(client):
    assert client.get("/stats/errors").json() == {
        "since": None,
        "until": None,
        "total_failed_jobs": 0,
        "groups": [],
    }


def test_error_groups_of_a_range_with_when_they_failed(client, db):
    _recent(db)  # three failures five minutes ago, one three days ago
    now = utc_now()
    since, until = (now - timedelta(hours=1)).isoformat(), (now - timedelta(minutes=1)).isoformat()

    body = client.get(
        "/stats/errors", params={"since": since, "until": until, "parts": 4, "pipeline": "beta"}
    ).json()
    assert (body["since"], body["until"], body["total_failed_jobs"]) == (since, until, 2)
    assert {g["error_type"]: g["over_time"] for g in body["groups"]} == {
        "KeyError": [0, 0, 0, 1],
        "TimeoutError": [0, 0, 0, 1],
    }

    # Until now when not said; without parts the answer holds no counts over time.
    to_now = client.get("/stats/errors", params={"since": since, "parts": 2}).json()
    assert [sum(g["over_time"]) for g in to_now["groups"]] == [2, 1] and to_now["until"]
    earlier = client.get("/stats/errors", params={"until": since}).json()
    assert [(g["error_type"], g["count"]) for g in earlier["groups"]] == [("KeyError", 1)]
    assert "over_time" not in earlier["groups"][0]


def test_a_range_that_cannot_be_answered_is_422(client):
    since = (utc_now() - timedelta(hours=1)).isoformat()
    for path, params, detail in (
        ("/stats/errors", {"parts": 4}, "parts needs since"),
        (
            "/stats/errors",
            {"since": since, "until": since, "parts": 4},
            "since must be before until",
        ),
        ("/stats/timeline", {"since": since, "until": since}, "since must be before until"),
        ("/stats/timeline", {"since": since, "step": 7}, "at most 500 buckets"),
    ):
        response = client.get(path, params=params)
        assert response.status_code == 422 and detail in response.json()["detail"]


def test_the_timeline_of_a_range(client, db):
    _recent(db)
    since = (utc_now() - timedelta(hours=1)).isoformat()

    body = client.get("/stats/timeline", params={"since": since, "step": 300}).json()

    assert body["since"] == since and body["step_seconds"] == 300
    assert (body["total"]["completed"], body["total"]["failed"]) == (1, 3)
    assert sum(b["failed"] for b in body["buckets"]) == 3 and len(body["buckets"]) in (12, 13)
    assert [(p["pipeline"], p["failed"]) for p in body["pipelines"]] == [("alpha", 1), ("beta", 2)]
    assert body["before"]["failed"] == 0

    # The range ends now at the latest, however far ahead it was asked for.
    ahead = client.get(
        "/stats/timeline", params={"since": since, "until": "9999-12-31T23:00:00-05:00"}
    ).json()
    assert ahead["total"] == body["total"] and ahead["until"] < "9999"
