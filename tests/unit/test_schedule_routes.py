"""`/schedules/*` and `/archive/jobs*` routes (schedule_routes.py) against SQLite."""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.app as app_module
from reflowfy.reflow_manager.database import get_db
from reflowfy.store.models import Base, DLQJobArchive, Execution, Job, PipelineSchedule

T0 = datetime(2026, 3, 1, 8, 0, 0)


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(
        f"sqlite:///{tmp_path}/sched.db",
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


def _schedule(db: Session, pipeline: str, name: str, **cols: Any) -> None:
    db.add(
        PipelineSchedule(
            pipeline_name=pipeline,
            schedule_name=name,
            cron_expression=cols.pop("cron", "*/5 * * * *"),
            runtime_params=cols.pop("runtime_params", {}),
            next_run_at=cols.pop("next_run_at", T0 + timedelta(minutes=5)),
            **cols,
        )
    )


def _execution(db: Session, eid: str, pipeline: str, state: str, **cols: Any) -> None:
    db.add(Execution(execution_id=eid, pipeline_name=pipeline, state=state, **cols))


@pytest.fixture
def scheduled(db: Session) -> Session:
    """`nightly` has two named schedules; one of them has run."""
    _schedule(
        db,
        "nightly",
        "hourly",
        cron="0 * * * *",
        runtime_params={"region": "eu"},
        last_execution_id="run-2",
        last_triggered_at=T0,
    )
    _schedule(db, "nightly", "daily", cron="0 3 * * *", enabled="false")
    _schedule(db, "other", "default", last_execution_id="gone")  # its execution was purged
    _execution(db, "run-1", "nightly", "completed", jobs_completed=4)
    # The row's own counters are behind until the run ends: the jobs are what is counted.
    _execution(db, "run-2", "nightly", "failed", jobs_completed=0, jobs_failed=0)
    for n, state in enumerate(("completed", "failed", "failed")):
        db.add(Job(job_id=f"run-2-{n}", execution_id="run-2", state=state, job_payload={}))
    _execution(db, "run-3", "nightly", "running")
    _execution(db, "run-4", "nightly", "pending")
    _execution(db, "run-5", "nightly", "completed")
    _execution(db, "x", "unrelated", "completed")
    db.commit()
    return db


# ----- /schedules -------------------------------------------------------------------


def test_list_schedules(client, scheduled):
    body = client.get("/schedules").json()
    assert body["total"] == 3
    # ordered by pipeline name
    assert [s["pipeline_name"] for s in body["schedules"]] == ["nightly", "nightly", "other"]


def test_list_schedules_empty(client):
    assert client.get("/schedules").json() == {"schedules": [], "total": 0}


def test_list_schedules_says_how_each_last_run_ended(client, scheduled):
    body = client.get("/schedules").json()
    rows = {(s["pipeline_name"], s["schedule_name"]): s for s in body["schedules"]}

    assert rows[("nightly", "hourly")]["last_execution_state"] == "failed"
    assert rows[("nightly", "daily")]["last_execution_state"] is None  # never ran
    assert rows[("other", "default")]["last_execution_state"] is None  # its run was purged
    assert "upcoming_runs" not in rows[("nightly", "hourly")]


def test_list_schedules_with_the_next_fire_times(client, scheduled, db):
    _schedule(db, "paused", "p", paused=True)
    db.commit()

    body = client.get("/schedules", params={"upcoming": 3}).json()
    rows = {(s["pipeline_name"], s["schedule_name"]): s for s in body["schedules"]}

    # next_run_at first (T0 + 5 min), then the cron times after it
    hourly = [datetime.fromisoformat(t) for t in rows[("nightly", "hourly")]["upcoming_runs"]]
    assert hourly[0] == T0 + timedelta(minutes=5)
    assert [t - hourly[0] for t in hourly[1:]] == [timedelta(minutes=55), timedelta(minutes=115)]
    assert len(rows[("other", "default")]["upcoming_runs"]) == 3
    assert rows[("paused", "p")]["upcoming_runs"] == []  # the poll skips it
    assert rows[("nightly", "daily")]["upcoming_runs"] == []  # no longer declared: skipped too


def test_the_fire_time_helper_bounds_itself_whoever_calls_it(db, scheduled):
    from reflowfy.reflow_manager.schedule_routes import UPCOMING_MAX, _upcoming

    row = db.query(PipelineSchedule).filter_by(pipeline_name="other").one()

    assert len(_upcoming(row, 1000)) == UPCOMING_MAX
    assert len(_upcoming(row, 1)) == 1


def test_the_next_runs_of_a_schedule_are_on_its_zones_clock(client, db, monkeypatch):
    from reflowfy.reflow_manager import schedule_routes

    monkeypatch.setattr(schedule_routes, "database_now", lambda db: datetime(2026, 10, 24, 12))
    row = PipelineSchedule(
        pipeline_name="zoned",
        schedule_name="daily",
        cron_expression="0 6 * * *",
        timezone="Asia/Jerusalem",
        runtime_params={},
        next_run_at=datetime(2026, 10, 24, 3),
        paused=True,
    )
    db.add(row)
    db.commit()

    (resumed,) = client.post("/schedules/zoned/resume").json()["schedules"]
    # 06:00 there: the clock goes back that night, so it is 04:00 in UTC, not 03:00.
    assert (resumed["timezone"], resumed["next_run_at"]) == (
        "Asia/Jerusalem",
        "2026-10-25T04:00:00",
    )
    (listed,) = client.get("/schedules", params={"upcoming": 2}).json()["schedules"]
    assert listed["upcoming_runs"] == ["2026-10-25T04:00:00", "2026-10-26T04:00:00"]
    (stats,) = client.get("/schedules/zoned/stats").json()["schedules"]
    assert stats["timezone"] == "Asia/Jerusalem"


@pytest.mark.parametrize("upcoming", [-1, 21])
def test_list_schedules_upcoming_out_of_range_is_422(client, upcoming):
    assert client.get("/schedules", params={"upcoming": upcoming}).status_code == 422


def test_get_schedule_for_a_scheduled_pipeline(client, scheduled):
    body = client.get("/schedules/nightly").json()

    assert body["pipeline_name"] == "nightly"
    schedules = body["schedules"]
    assert [s["schedule_name"] for s in schedules] == ["daily", "hourly"]  # by name
    daily, hourly = schedules

    assert daily["enabled"] is False and daily["cron_expression"] == "0 3 * * *"
    assert "last_execution_state" not in daily  # never ran: no enrichment

    assert hourly["enabled"] is True
    assert hourly["runtime_params"] == {"region": "eu"}
    assert hourly["last_triggered_at"] == T0.isoformat()
    assert hourly["last_execution_state"] == "failed"
    assert hourly["last_execution_jobs_completed"] == 1
    assert hourly["last_execution_jobs_failed"] == 2


def test_get_schedule_whose_last_execution_is_gone(client, scheduled):
    (schedule,) = client.get("/schedules/other").json()["schedules"]
    assert schedule["last_execution_id"] == "gone"
    assert "last_execution_state" not in schedule


def test_get_schedule_for_an_unscheduled_pipeline_is_404(client, scheduled):
    response = client.get("/schedules/unrelated")  # has executions, but no schedule
    assert response.status_code == 404
    assert "unrelated" in response.json()["detail"]


# ----- /schedules/{name}/stats ------------------------------------------------------


def test_schedule_stats_aggregates_the_pipelines_executions(client, scheduled):
    body = client.get("/schedules/nightly/stats").json()

    assert body["pipeline_name"] == "nightly"
    assert body["total_executions"] == 5  # pipeline-wide; "unrelated" not counted
    assert body["completed_executions"] == 2
    assert body["failed_executions"] == 1
    assert body["running_executions"] == 1
    assert body["pending_executions"] == 1

    by_name = {s["schedule_name"]: s for s in body["schedules"]}
    assert by_name["hourly"] == {
        "schedule_name": "hourly",
        "cron_expression": "0 * * * *",
        "timezone": "UTC",
        "next_run_at": (T0 + timedelta(minutes=5)).isoformat(),
        "enabled": True,
        "paused": False,
        "last_execution_id": "run-2",
        "last_execution_state": "failed",
        "last_triggered_at": T0.isoformat(),
    }
    assert by_name["daily"]["enabled"] is False
    assert by_name["daily"]["last_execution_state"] is None
    assert by_name["daily"]["last_triggered_at"] is None


def test_schedule_stats_with_no_executions_and_a_purged_last_run(client, scheduled):
    body = client.get("/schedules/other/stats").json()
    assert body["total_executions"] == 0
    assert body["completed_executions"] == body["failed_executions"] == 0
    (schedule,) = body["schedules"]
    assert schedule["last_execution_id"] == "gone"
    assert schedule["last_execution_state"] is None


def test_schedule_stats_for_an_unscheduled_pipeline_is_404(client, scheduled):
    assert client.get("/schedules/unrelated/stats").status_code == 404


# ----- /schedules/.../pause and /resume ----------------------------------------------


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


def _row(db: Session, pipeline: str, name: str) -> PipelineSchedule:
    db.expire_all()
    return db.query(PipelineSchedule).filter_by(pipeline_name=pipeline, schedule_name=name).one()


def test_pause_every_schedule_of_a_pipeline(client, scheduled, caplog):
    caplog.set_level(logging.INFO, logger="reflowfy.reflow_manager.schedule_routes")
    response = client.post("/schedules/nightly/pause", json={"reason": "db migration"})

    assert response.status_code == 200
    body = response.json()
    assert body["pipeline_name"] == "nightly"
    assert body["changed"] == ["daily", "hourly"]
    for schedule in body["schedules"]:
        assert schedule["paused"] is True
        assert schedule["paused_reason"] == "db migration"
        assert schedule["paused_at"] is not None
    assert _row(scheduled, "nightly", "hourly").paused is True
    assert _row(scheduled, "other", "default").paused is False  # other pipelines untouched
    events = [r for r in caplog.records if getattr(r, "event", None) == "schedule_paused"]
    assert sorted(getattr(r, "schedule_name") for r in events) == ["daily", "hourly"]
    # The reason is the caller's free text: stored on the row, never logged.
    assert {getattr(r, "has_reason") for r in events} == {True}
    assert all("db migration" not in str(r.__dict__) for r in caplog.records)


def test_pause_without_a_body_has_no_reason(client, scheduled):
    response = client.post("/schedules/other/pause")
    assert response.status_code == 200
    (schedule,) = response.json()["schedules"]
    assert schedule["paused"] is True and schedule["paused_reason"] is None


@pytest.mark.parametrize("path", ["/schedules/nightly/pause", "/schedules/nightly/hourly/pause"])
def test_a_pause_with_a_misspelt_field_is_422_and_pauses_nothing(client, scheduled, path):
    response = client.post(path, json={"reasn": "db migration"})
    assert response.status_code == 422, response.text
    assert response.json()["detail"][0]["type"] == "extra_forbidden"
    assert _row(scheduled, "nightly", "hourly").paused is False


def test_pause_one_named_schedule(client, scheduled):
    body = client.post("/schedules/nightly/hourly/pause", json={}).json()

    assert body["changed"] == ["hourly"]
    assert [s["schedule_name"] for s in body["schedules"]] == ["hourly"]
    assert _row(scheduled, "nightly", "hourly").paused is True
    assert _row(scheduled, "nightly", "daily").paused is False


def test_pausing_a_paused_schedule_changes_nothing(client, scheduled):
    client.post("/schedules/nightly/hourly/pause", json={"reason": "first"})
    paused_at = _row(scheduled, "nightly", "hourly").paused_at

    body = client.post("/schedules/nightly/pause", json={"reason": "second"}).json()

    assert body["changed"] == ["daily"]  # hourly was already paused
    hourly = _row(scheduled, "nightly", "hourly")
    assert (hourly.paused_at, hourly.paused_reason) == (paused_at, "first")


def test_resume_clears_the_pause_and_moves_next_run_into_the_future(client, scheduled, caplog):
    caplog.set_level(logging.INFO, logger="reflowfy.reflow_manager.schedule_routes")
    client.post("/schedules/nightly/pause", json={"reason": "x"})
    # Paused long enough that the old next_run_at (T0 + 5 min) is in the past.
    assert _row(scheduled, "nightly", "hourly").next_run_at < datetime.now()

    body = client.post("/schedules/nightly/resume").json()

    assert body["changed"] == ["daily", "hourly"]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    for name, minute_of_cron in (("hourly", 0), ("daily", 0)):
        row = _row(scheduled, "nightly", name)
        assert (row.paused, row.paused_at, row.paused_reason) == (False, None, None)
        assert now < row.next_run_at <= now + timedelta(days=1)
        assert row.next_run_at.minute == minute_of_cron
    assert _row(scheduled, "nightly", "daily").next_run_at.hour == 3
    events = [r for r in caplog.records if getattr(r, "event", None) == "schedule_resumed"]
    assert sorted(getattr(r, "schedule_name") for r in events) == ["daily", "hourly"]


def test_resume_one_named_schedule(client, scheduled):
    client.post("/schedules/nightly/pause")

    body = client.post("/schedules/nightly/daily/resume").json()

    assert body["changed"] == ["daily"]
    assert _row(scheduled, "nightly", "daily").paused is False
    assert _row(scheduled, "nightly", "hourly").paused is True


def test_resuming_a_running_schedule_changes_nothing(client, scheduled):
    before = _row(scheduled, "nightly", "hourly").next_run_at

    body = client.post("/schedules/nightly/hourly/resume").json()

    assert body["changed"] == []
    assert _row(scheduled, "nightly", "hourly").next_run_at == before  # timer kept


@pytest.mark.parametrize(
    "path, detail",
    [
        ("/schedules/unrelated/pause", "'unrelated'"),
        ("/schedules/unrelated/resume", "'unrelated'"),
        ("/schedules/nightly/nope/pause", "'nope' of 'nightly'"),
        ("/schedules/nightly/nope/resume", "'nope' of 'nightly'"),
    ],
)
def test_pause_or_resume_of_an_unknown_schedule_is_404(client, scheduled, path, detail):
    response = client.post(path)
    assert response.status_code == 404
    assert detail in response.json()["detail"]


def test_pause_reason_is_bounded(client, scheduled):
    response = client.post("/schedules/nightly/pause", json={"reason": "x" * 501})
    assert response.status_code == 422


def test_pause_and_resume_answer_through_public_row(client, scheduled):
    """Schedule params can hold credentials: the answer is redacted like every route's."""
    _schedule(scheduled, "secret", "default", runtime_params={"password": "hunter2"})
    scheduled.commit()

    for action in ("pause", "resume"):
        (schedule,) = client.post(f"/schedules/secret/{action}").json()["schedules"]
        assert "hunter2" not in str(schedule)


def test_the_stats_report_a_paused_schedule(client, scheduled):
    client.post("/schedules/nightly/daily/pause")
    by_name = {
        s["schedule_name"]: s for s in client.get("/schedules/nightly/stats").json()["schedules"]
    }
    assert (by_name["daily"]["paused"], by_name["hourly"]["paused"]) == (True, False)


# ----- /archive/jobs ----------------------------------------------------------------


def _archive(db: Session, n: int, pipeline: str) -> None:
    for i in range(n):
        db.add(
            DLQJobArchive(
                job_payload={"i": i, "p": pipeline},
                pipeline_name=pipeline,
                delay_minutes=5,
                retry_count=5,
                max_retries=5,
                error_message=f"boom {i}",
                created_at=T0,
                archived_at=T0 + timedelta(minutes=i if pipeline == "a" else 100 + i),
            )
        )
    db.commit()


def test_archived_jobs_list_newest_first_with_pagination(client, db):
    _archive(db, 3, "a")
    _archive(db, 2, "b")

    body = client.get("/archive/jobs").json()
    assert body["total"] == 5 and body["limit"] == 100 and body["offset"] == 0
    assert [(j["pipeline_name"], j["job_payload"]["i"]) for j in body["jobs"]] == [
        ("b", 1),
        ("b", 0),
        ("a", 2),
        ("a", 1),
        ("a", 0),
    ]

    page = client.get("/archive/jobs", params={"limit": 2, "offset": 2}).json()
    assert page["total"] == 5 and (page["limit"], page["offset"]) == (2, 2)
    assert [(j["pipeline_name"], j["job_payload"]["i"]) for j in page["jobs"]] == [
        ("a", 2),
        ("a", 1),
    ]


def test_archived_jobs_filter_and_limit_cap(client, db):
    _archive(db, 3, "a")
    _archive(db, 2, "b")

    a = client.get("/archive/jobs", params={"pipeline_name": "a"}).json()
    assert a["total"] == 3 and {j["pipeline_name"] for j in a["jobs"]} == {"a"}

    capped = client.get("/archive/jobs", params={"limit": 10_000}).json()
    assert capped["limit"] == 500  # the page size is capped


def test_archived_jobs_empty(client):
    assert client.get("/archive/jobs").json() == {"jobs": [], "total": 0, "limit": 100, "offset": 0}


def test_archived_job_detail(client, db):
    _archive(db, 1, "a")
    job_id = client.get("/archive/jobs").json()["jobs"][0]["id"]

    body = client.get(f"/archive/jobs/{job_id}").json()

    assert body["id"] == job_id
    assert body["pipeline_name"] == "a" and body["error_message"] == "boom 0"
    assert body["retry_count"] == body["max_retries"] == 5
    assert body["archived_at"] == T0.isoformat()


def test_archived_job_detail_unknown_is_404(client):
    response = client.get("/archive/jobs/12345")
    assert response.status_code == 404
    assert "12345" in response.json()["detail"]


@pytest.mark.parametrize("params", [{"limit": -5}, {"limit": 0}, {"offset": -1}])
def test_archive_paging_out_of_range_is_a_422_not_a_500(client, params):
    """`min(limit, 500)` kept a negative limit negative: Postgres answered it with a 500."""
    response = client.get("/archive/jobs", params=params)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", next(iter(params))]
