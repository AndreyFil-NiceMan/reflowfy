"""ReflowManager HTTP routes in app.py: health, pipelines, /run, pause/resume, retry-failed,
jobs/errors/checkpoints and stats, against a real SQLite database.

Background work (planning, the dispatch loop) is replaced by recorders unless a test runs it
on purpose; `TestClient` without a `with` block never runs the app's lifespan, so nothing
connects to Postgres or Kafka.
"""

import logging
import re
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.exc import DataError
from sqlalchemy.orm import Session, sessionmaker
from typing_extensions import Annotated, NotRequired, Required

import reflowfy.reflow_manager.app as app_module
import reflowfy.reflow_manager.start as start_module
from reflowfy import __version__
from reflowfy.core.abstract_pipeline import AbstractPipeline, ScheduledRun
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.runtime_params import Param, RuntimeParams
from reflowfy.reflow_manager.database import get_db
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.store.models import Base, Execution, Job, PipelineSchedule
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.sources.static import StaticSource

_REAL_ON_THREAD_OF_ITS_OWN = start_module.on_thread_of_its_own


class _RouteParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]
    size: Annotated[NotRequired[int], Param("How many", default=2)]


class _RoutesPipeline(AbstractPipeline[_RouteParams]):
    name = "phase1_app_routes_pipeline"

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("dispatch is stubbed out")


class _ScheduledRoutesPipeline(AbstractPipeline[RuntimeParams]):
    name = "phase1_app_routes_scheduled"
    schedules = [ScheduledRun(name="hourly", cron="0 * * * *")]

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("dispatch is stubbed out")


class _TaggedPushParams(RuntimeParams, total=False):
    tag: NotRequired[str]


class _TaggedPushPipeline(PushPipeline[_TaggedPushParams]):
    name = "phase1_app_routes_tagged_push"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("dispatch is stubbed out")


PIPE = _RoutesPipeline.name
SCHEDULED = _ScheduledRoutesPipeline.name


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(
        f"sqlite:///{tmp_path}/app.db",
        connect_args={"timeout": 30, "check_same_thread": False},
    )
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def factory(engine):
    return sessionmaker(bind=engine)


@pytest.fixture
def db(factory) -> Session:
    session = factory()
    yield session
    session.close()


@pytest.fixture
def background(monkeypatch) -> Dict[str, List[Any]]:
    """Record the background work the routes start instead of running it.

    The routes start it on a thread of the run's own (``start.on_thread_of_its_own``); here
    it runs inline, so a test reads what was asked for as soon as the response is back."""
    calls: Dict[str, List[Any]] = {"dispatch": [], "resume": [], "threads": []}

    def inline(execution_id: str, target: Any) -> None:
        calls["threads"].append(execution_id)
        target()

    monkeypatch.setattr(start_module, "on_thread_of_its_own", inline)
    monkeypatch.setattr(
        app_module, "_dispatch_pipeline_jobs", lambda **kw: calls["dispatch"].append(kw)
    )
    monkeypatch.setattr(
        app_module, "_resume_execution_sync", lambda eid: calls["resume"].append(eid)
    )
    return calls


@pytest.fixture
def client(factory, monkeypatch, background):
    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.setattr(app_module, "SessionLocal", factory)

    def db_override():
        session = factory()
        try:
            yield session
        finally:
            session.close()

    def manager_override():
        session = factory()
        try:
            yield ReflowManager(session, execution_mode="local")
        finally:
            session.close()

    app_module.app.dependency_overrides[get_db] = db_override
    app_module.app.dependency_overrides[app_module.get_reflow_manager] = manager_override
    yield TestClient(app_module.app)
    app_module.app.dependency_overrides.clear()


def _execution(db: Session, state: str, eid: str = "e", **cols: Any) -> None:
    cols.setdefault("plan_complete", True)
    cols.setdefault("pipeline_name", PIPE)
    db.add(Execution(execution_id=eid, state=state, **cols))
    db.commit()


def _job(db: Session, job_id: str, state: str, eid: str = "e", **cols: Any) -> None:
    cols.setdefault("batch_number", 1)
    db.add(
        Job(job_id=job_id, execution_id=eid, job_payload={"job_id": job_id}, state=state, **cols)
    )
    db.commit()


def _execution_row(db: Session, eid: str = "e") -> Execution:
    db.expire_all()
    return db.query(Execution).filter(Execution.execution_id == eid).one()


# ----- health, metrics, registry ----------------------------------------------------


def test_cors_never_echoes_an_origin_with_credentials(client):
    # allow_credentials=True with "*" echoed any site back as trusted with credentials.
    resp = client.options(
        "/executions",
        headers={
            "Origin": "http://evil.example",
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "authorization",
        },
    )
    assert resp.headers["access-control-allow-origin"] == "*"
    assert "access-control-allow-credentials" not in resp.headers


def test_health_is_503_until_the_database_is_ready(client, monkeypatch):
    monkeypatch.setattr(app_module, "_db_ready", False)
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {
        "status": "starting",
        "service": "reflow-manager",
        "version": __version__,
    }


def test_health_once_the_database_is_ready(client, monkeypatch):
    monkeypatch.setattr(app_module, "_db_ready", True)
    monkeypatch.setattr(app_module, "_failed_components", [])
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "healthy" and response.json()["version"] == __version__


def test_health_is_degraded_while_a_scheduler_failed_to_start(client, monkeypatch):
    monkeypatch.setattr(app_module, "_db_ready", True)
    monkeypatch.setattr(app_module, "_failed_components", ["DLQ Scheduler"])
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert response.json()["failed_components"] == ["DLQ Scheduler"]


def test_a_component_that_fails_to_start_is_recorded(monkeypatch):
    monkeypatch.setattr(app_module, "_failed_components", [])

    def broken() -> None:
        raise RuntimeError("no database")

    app_module._start_component("Pipeline Scheduler", broken)
    app_module._start_component("Content Dedup Sweeper", lambda: None)  # built nothing: it is off

    assert app_module._failed_components == ["Pipeline Scheduler"]


def test_metrics_endpoint_serves_prometheus_text(client):
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "reflowfy_jobs_processed_total" in response.text


def test_get_and_list_pipelines(client):
    body = client.get(f"/pipelines/{PIPE}").json()
    assert body["name"] == PIPE
    params = {p["name"]: p for p in body["parameters"]}
    assert params["env"]["required"] is True and params["size"]["default"] == 2

    names = {p["name"] for p in client.get("/pipelines").json()}
    assert {PIPE, SCHEDULED} <= names


def test_get_unknown_pipeline_is_404(client):
    response = client.get("/pipelines/phase1_no_such_pipeline")
    assert response.status_code == 404
    assert "phase1_no_such_pipeline" in response.json()["detail"]


# ----- /run -------------------------------------------------------------------------


def test_run_unknown_pipeline_is_404_and_creates_nothing(client, db, background):
    response = client.post("/run", json={"pipeline_name": "phase1_no_such_pipeline"})
    assert response.status_code == 404
    assert db.query(Execution).count() == 0
    assert background["dispatch"] == []


@pytest.mark.parametrize(
    "params, fragment",
    [({}, "env"), ({"env": "staging"}, "env"), ({"env": "dev", "size": "many"}, "size")],
)
def test_run_with_invalid_parameters_is_422(client, db, background, params, fragment):
    response = client.post("/run", json={"pipeline_name": PIPE, "runtime_params": params})

    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail.startswith("Invalid parameters") and fragment in detail
    assert db.query(Execution).count() == 0
    assert background["dispatch"] == []


@pytest.mark.parametrize(
    "options",
    [{"rate_limit": -1}, {"mode": "Local"}, {"mode": "kafka"}],
)
def test_run_with_an_invalid_rate_or_mode_is_422_and_creates_nothing(
    client, db, background, options
):
    # Both used to answer 202: a negative rate then failed the run in the background,
    # and an unknown mode silently ran distributed.
    response = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, **options}
    )

    assert response.status_code == 422, response.text
    assert db.query(Execution).count() == 0
    assert background["dispatch"] == []


@pytest.mark.parametrize("options", [{"rate_limit": 0}, {"mode": "local"}, {"mode": "distributed"}])
def test_run_accepts_a_zero_rate_and_both_modes(client, background, options):
    response = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, **options}
    )

    assert response.status_code == 202, response.text


@pytest.mark.parametrize(
    "env_mode,options", [("local", {"mode": "distributed"}), ("distributed", {})]
)
def test_a_distributed_run_on_a_stack_without_kafka_is_422(
    client, db, background, monkeypatch, env_mode, options
):
    # The scaffold's local stack sets KAFKA_BOOTSTRAP_SERVERS to a placeholder: the run
    # was accepted (202) and failed seconds later with a bare KafkaConnectionError.
    monkeypatch.setenv("EXECUTION_MODE", env_mode)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "ignored:9092")
    response = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, **options}
    )

    assert response.status_code == 422, response.text
    assert "mode=local" in response.json()["detail"]
    assert db.query(Execution).count() == 0
    assert background["dispatch"] == []


def test_a_local_run_on_a_stack_without_kafka_is_accepted(client, background, monkeypatch):
    monkeypatch.setenv("EXECUTION_MODE", "distributed")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "ignored:9092")
    response = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, "mode": "local"}
    )
    assert response.status_code == 202, response.text


def test_run_accepts_persists_and_schedules_the_dispatch(client, db, background):
    response = client.post(
        "/run",
        json={
            "pipeline_name": PIPE,
            "runtime_params": {"env": "prod"},
            "rate_limit": 120,
            "execution_id": "run-1",
            "mode": "local",
            "enable_duplicate_records": False,
        },
    )

    assert response.status_code == 202
    body = response.json()
    assert body["execution_id"] == "run-1" and body["state"] == "pending"
    assert body["status_url"] == "/executions/run-1/stats"
    assert client.get(body["status_url"]).status_code == 200  # a route that exists
    assert "warnings" not in body

    execution = _execution_row(db, "run-1")
    assert execution.state == "pending" and execution.plan_complete is False
    assert execution.rate_limit == 120  # reused by a resume after a manager restart
    assert execution.runtime_params == {"env": "prod"}
    assert execution.triggered_by == "api"  # what the console's list shows as its trigger

    assert background["dispatch"] == [
        {
            "execution_id": "run-1",
            "pipeline_name": PIPE,
            "runtime_params": {"env": "prod"},
            "mode": "local",
            "enable_duplicate_records": False,
        }
    ]


def test_run_answers_while_its_run_goes_on_on_a_daemon_thread_of_its_own(
    client, background, monkeypatch
):
    """Not a BackgroundTask: uvicorn's graceful shutdown waits for those, so a SIGTERM
    waited for every run in flight (5.6 s for a 6 s run) and the kill came anyway."""
    monkeypatch.setattr(start_module, "on_thread_of_its_own", _REAL_ON_THREAD_OF_ITS_OWN)
    started, release = threading.Event(), threading.Event()
    seen: List[threading.Thread] = []

    def dispatch(**_: Any) -> None:
        seen.append(threading.current_thread())
        started.set()
        release.wait(5)

    monkeypatch.setattr(app_module, "_dispatch_pipeline_jobs", dispatch)

    response = client.post(
        "/run",
        json={"pipeline_name": PIPE, "runtime_params": {"env": "prod"}, "execution_id": "t1"},
    )

    assert response.status_code == 202
    assert started.wait(5) and not release.is_set()  # answered while the run goes on
    release.set()
    assert seen[0].daemon and seen[0].name == "run-t1"


@pytest.mark.parametrize("route", ["resume", "retry-failed"])
def test_resume_and_retry_restart_the_loop_on_a_thread_of_its_own(client, db, background, route):
    if route == "resume":
        _execution(db, "paused")
    else:
        _failed_run(db)

    assert client.post(f"/executions/e/{route}").status_code == 200

    assert background["threads"] == ["e"] and background["resume"] == ["e"]


def test_run_saves_the_record_rate_limit_override(client, db, background):
    response = client.post(
        "/run",
        json={
            "pipeline_name": PIPE,
            "runtime_params": {"env": "prod"},
            "execution_id": "rr-1",
            "record_rate_limit": 90,
        },
    )
    assert response.status_code == 202, response.text
    assert _execution_row(db, "rr-1").record_rate_limit == 90
    stats = client.get("/executions/rr-1/stats").json()
    assert stats["record_rate_limit"] == 90
    bad = client.post(
        "/run",
        json={"pipeline_name": PIPE, "runtime_params": {"env": "prod"}, "record_rate_limit": -1},
    )
    assert bad.status_code == 422


@pytest.mark.parametrize("sent, kept", [("  audit of May ", "audit of May"), (" ", None)])
def test_run_keeps_the_reason_and_logs_only_that_there_is_one(
    client, db, background, caplog, monkeypatch, sent, kept
):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    body = {"pipeline_name": PIPE, "runtime_params": {"env": "prod"}, "execution_id": "why-1"}
    with caplog.at_level(logging.INFO, logger="reflowfy"):
        response = client.post("/run", json={**body, "reason": sent})

    assert response.status_code == 202, response.text
    assert _execution_row(db, "why-1").reason == kept
    assert client.get("/executions/why-1/stats").json()["reason"] == kept
    assert [e["reason"] for e in client.get("/executions").json()] == [kept]
    logged = {getattr(r, "event", ""): r for r in caplog.records if hasattr(r, "has_reason")}
    assert set(logged) == {"run_accepted", "execution_created"}
    assert {getattr(r, "has_reason") for r in logged.values()} == {kept is not None}
    assert "audit of May" not in str([r.__dict__ for r in caplog.records])


def test_run_refuses_a_reason_past_the_limit(client, db, background):
    body = {"pipeline_name": PIPE, "runtime_params": {"env": "prod"}, "reason": "x" * 501}
    assert client.post("/run", json=body).status_code == 422
    assert db.query(Execution).count() == 0


def test_rate_limits_change_mid_run(client, db):
    _execution(db, "running", rate_limit=60.0)

    response = client.patch("/executions/e/rate-limit", json={"record_rate_limit": 600})

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["changed"] == ["record_rate_limit"]  # a field left out keeps its rate
    assert body["new"] == {"rate_limit": 60.0, "record_rate_limit": 600.0}
    stats = client.get("/executions/e/stats").json()
    assert (stats["rate_limit"], stats["record_rate_limit"]) == (60.0, 600.0)
    assert stats["rate_limit_changed_at"] is not None
    lifted = client.patch("/executions/e/rate-limit", json={"rate_limit": None}).json()
    assert lifted["new"]["rate_limit"] is None


def test_a_rate_change_needs_a_field_a_known_run_and_one_still_going(client, db):
    _execution(db, "completed")
    assert client.patch("/executions/e/rate-limit", json={}).status_code == 422
    assert client.patch("/executions/e/rate-limit", json={"rate_limit": -1}).status_code == 422
    assert client.patch("/executions/e/rate-limit", json={"rate_limit": 5}).status_code == 409
    assert client.patch("/executions/nope/rate-limit", json={"rate_limit": 5}).status_code == 404


def test_run_generates_an_execution_id(client, db):
    body = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}}
    ).json()
    assert len(body["execution_id"]) == 36  # a uuid4
    assert _execution_row(db, body["execution_id"]).rate_limit is None


def test_run_with_an_existing_execution_id_is_409(client, db, background):
    _execution(db, "completed", eid="dup")
    response = client.post(
        "/run",
        json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, "execution_id": "dup"},
    )
    assert response.status_code == 409
    assert _execution_row(db, "dup").state == "completed"
    assert background["dispatch"] == []


def test_run_warns_about_undeclared_parameters(client):
    response = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev", "szie": 3, "_x": 1}}
    )
    assert response.status_code == 202
    (warning,) = response.json()["warnings"]
    assert "szie" in warning and "_x" not in warning  # underscore keys are internal


def test_a_push_run_is_not_told_its_records_are_undeclared(client):
    # records is the PushPipeline's input, not in define_parameters(): every push run of
    # one that declared any parameter was warned it was ignored.
    response = client.post(
        "/run",
        json={
            "pipeline_name": _TaggedPushPipeline.name,
            "runtime_params": {"records": [{"id": 1}], "tag": "W", "tga": 1},
        },
    )
    assert response.status_code == 202, response.text
    (warning,) = response.json()["warnings"]
    assert "records" not in warning and "tga" in warning


def test_run_unexpected_error_is_500(client, monkeypatch):
    def broken(db, mode=None):
        raise RuntimeError("kafka config exploded")

    monkeypatch.setattr(app_module, "make_manager", broken)
    response = client.post("/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}})
    assert response.status_code == 500
    assert "kafka config exploded" in response.json()["detail"]


def test_a_manual_run_leaves_the_schedules_as_they_are(client, db):
    """The next cron time after a manual run is the one already stored: writing it again
    only claimed that the schedule had fired."""
    due = _now() - timedelta(seconds=1)
    db.add(
        PipelineSchedule(
            pipeline_name=SCHEDULED,
            schedule_name="due",
            cron_expression="0 * * * *",
            runtime_params={},
            next_run_at=due,
        )
    )
    db.commit()

    assert client.post("/run", json={"pipeline_name": SCHEDULED}).status_code == 202

    db.expire_all()
    row = db.query(PipelineSchedule).filter_by(schedule_name="due").one()
    assert (row.next_run_at, row.last_triggered_at) == (due, None)


@pytest.mark.parametrize(
    "enable_duplicate_records, dedup", [(False, True), (None, False), (True, False)]
)
def test_dispatch_task_sets_dedup_check_on_the_jobs(
    factory, db, monkeypatch, enable_duplicate_records, dedup
):
    """The real background task plans the jobs; `enable_duplicate_records=false` marks each
    payload for the worker's content dedup."""
    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.setattr(app_module, "SessionLocal", factory)
    monkeypatch.setattr(PipelineRunner, "_drive_execution", lambda *a, **k: (0, 0, 0))
    db.add(Execution(execution_id="d", pipeline_name=PIPE, state="pending", plan_complete=False))
    db.commit()

    app_module._dispatch_pipeline_jobs(
        execution_id="d",
        pipeline_name=PIPE,
        runtime_params={"env": "dev"},
        enable_duplicate_records=enable_duplicate_records,
    )

    db.expire_all()
    jobs = db.query(Job).filter(Job.execution_id == "d").all()
    assert jobs, "planning saved no jobs"
    assert {j.job_payload["dedup_check"] for j in jobs} == {dedup}
    assert _execution_row(db, "d").plan_complete is True


def test_dispatch_task_failure_marks_the_execution_failed(factory, db, monkeypatch):
    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.setattr(app_module, "SessionLocal", factory)

    def explode(self, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("planner crashed")

    monkeypatch.setattr(ReflowManager, "run_pipeline_jobs", explode)
    db.add(Execution(execution_id="f", pipeline_name=PIPE, state="pending", plan_complete=False))
    db.commit()

    app_module._dispatch_pipeline_jobs(execution_id="f", pipeline_name=PIPE, runtime_params={})

    execution = _execution_row(db, "f")
    assert execution.state == "failed" and execution.error_message == "planner crashed"
    assert execution.completed_at is not None


# ----- pause / resume ---------------------------------------------------------------


@pytest.mark.parametrize(
    "state, code",
    [
        ("pending", 200),
        ("running", 200),
        ("paused", 409),
        ("completed", 409),
        ("failed", 409),
        ("cancelled", 409),
    ],
)
def test_pause_from_every_state(client, db, state, code):
    _execution(db, state)

    response = client.post("/executions/e/pause")

    assert response.status_code == code
    expected = "paused" if code == 200 else state
    assert _execution_row(db).state == expected
    if code == 200:
        assert response.json()["execution"]["state"] == "paused"


def test_pause_unknown_is_404(client):
    assert client.post("/executions/nope/pause").status_code == 404


@pytest.mark.parametrize(
    "state, code",
    [
        ("paused", 200),
        ("pending", 409),
        ("running", 409),
        ("completed", 409),
        ("failed", 409),
        ("cancelled", 409),
    ],
)
def test_resume_from_every_state(client, db, background, state, code):
    _execution(db, state)

    response = client.post("/executions/e/resume")

    assert response.status_code == code
    if code == 200:
        assert _execution_row(db).state == "running"
        assert background["resume"] == ["e"]  # the dispatch loop is restarted
    else:
        assert _execution_row(db).state == state
        assert background["resume"] == []


def test_resume_unknown_is_404(client, background):
    # It was one 400 "not found or not paused"; now 404 / 409 as /pause answers.
    assert client.post("/executions/nope/resume").status_code == 404
    assert background["resume"] == []


# ----- retry-failed -----------------------------------------------------------------


def _failed_run(db: Session, state: str = "failed") -> None:
    _execution(db, state, error_message="2 jobs failed", completed_at=_now())
    _job(db, "j1", "failed", error_message="timeout talking to ES", attempts=3)
    _job(db, "j2", "failed", error_message="bad record", attempts=1)
    _job(db, "j3", "completed")


def test_retry_failed_requeues_every_failed_job(client, db, background):
    _failed_run(db)

    response = client.post("/executions/e/retry-failed")

    assert response.status_code == 200
    assert response.json() == {"execution_id": "e", "requeued": 2}
    db.expire_all()
    jobs = {j.job_id: j for j in db.query(Job).all()}
    for job_id in ("j1", "j2"):
        assert jobs[job_id].state == "pending"
        assert jobs[job_id].attempts == 0 and jobs[job_id].error_message is None
    assert jobs["j3"].state == "completed"
    execution = _execution_row(db)
    assert execution.state == "running"
    assert execution.completed_at is None and execution.error_message is None
    assert background["resume"] == ["e"]


def test_retry_failed_filters_by_error(client, db, background):
    _failed_run(db)

    response = client.post("/executions/e/retry-failed", params={"error_contains": "timeout"})

    assert response.json()["requeued"] == 1
    db.expire_all()
    assert {j.job_id: j.state for j in db.query(Job).all()} == {
        "j1": "pending",
        "j2": "failed",
        "j3": "completed",
    }


def test_retry_failed_by_error_type_requeues_what_its_group_counts(client, db, background):
    _execution(db, "failed", error_message="4 jobs failed", completed_at=_now())
    _job(db, "k1", "failed", stats={"error_type": "KeyError"})
    _job(db, "k2", "failed", stats={"error_type": "KeyError"})
    _job(db, "v1", "failed", stats={"error_type": "ValueError"})
    _job(db, "none", "failed")  # the lease sweep's: no stats
    _job(db, "blank", "failed", stats={"records_input": 1})

    for error_type in ("KeyError", None, "ValueError"):
        groups = client.get("/executions/e/errors", params={"group": "error_type"}).json()
        (group,) = [g for g in groups if g["error_type"] == error_type]
        answer = client.post("/executions/e/retry-failed", params={"error_type": error_type or ""})
        assert answer.json()["requeued"] == group["count"]
        left = client.get("/executions/e/errors", params={"group": "error_type"}).json()
        assert error_type not in [g["error_type"] for g in left]
    assert client.post("/executions/e/retry-failed?error_type=Nope").json()["requeued"] == 0


def test_retry_failed_on_a_running_execution_reuses_its_loop(client, db, background):
    _failed_run(db, state="running")
    assert client.post("/executions/e/retry-failed").json()["requeued"] == 2
    assert _execution_row(db).state == "running"
    assert background["resume"] == []  # the running loop picks the jobs up


def test_retry_failed_with_nothing_to_retry_leaves_the_execution(client, db, background):
    _execution(db, "completed")
    _job(db, "ok", "completed")

    response = client.post("/executions/e/retry-failed")

    assert response.json()["requeued"] == 0
    assert _execution_row(db).state == "completed"
    assert background["resume"] == []


def test_retry_failed_errors(client, db):
    _execution(db, "paused")
    assert client.post("/executions/e/retry-failed").status_code == 409
    assert client.post("/executions/nope/retry-failed").status_code == 404


def test_retry_failed_waits_while_a_failure_is_not_in_clickhouse(
    client, db, background, monkeypatch, caplog
):
    import logging

    from reflowfy.reflow_manager import analytics_sync

    _failed_run(db)
    asked: List[str] = []

    def waiting(
        session: Session,
        execution_id: str,
        error_contains: Optional[str],
        error_type: Optional[str],
    ) -> int:
        asked.append(f"{execution_id}:{error_contains}:{error_type}")
        return 2

    monkeypatch.setattr(analytics_sync, "failed_jobs_waiting", waiting)
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)

    with caplog.at_level(logging.INFO, logger=app_module.__name__):
        response = client.post("/executions/e/retry-failed?error_contains=boom&error_type=KeyError")

    assert response.status_code == 409
    assert "2 failed job(s) is not synced yet" in response.json()["detail"]
    assert asked == ["e:boom:KeyError"] and background["resume"] == []
    db.expire_all()
    assert {j.state for j in db.query(Job) if j.job_id != "j3"} == {"failed"}
    (refused,) = [
        r for r in caplog.records if getattr(r, "event", "") == "analytics_retry_waiting_for_sync"
    ]
    assert refused.jobs_waiting == 2


def test_retry_failed_says_when_waiting_cannot_help(client, db, background, monkeypatch):
    from reflowfy.reflow_manager import analytics_sync

    _failed_run(db)
    monkeypatch.setattr(analytics_sync, "failed_jobs_waiting", lambda *_: 2)
    monkeypatch.setattr(analytics_sync, "address_split", lambda _: True)
    response = client.post("/executions/e/retry-failed")
    assert response.status_code == 409
    detail = response.json()["detail"]
    assert "CLICKHOUSE_URL" in detail and "force=true" in detail and "in a moment" not in detail


def test_retry_failed_with_force_retries_and_counts_what_history_loses(
    client, db, background, monkeypatch, caplog
):
    import logging

    from reflowfy.observability import metrics
    from reflowfy.reflow_manager import analytics_sync

    _failed_run(db)
    monkeypatch.setattr(
        analytics_sync, "failed_jobs_waiting", lambda session, eid, contains, kind: 2
    )
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    dropped = metrics.analytics_rows_dropped_total.labels(stream="jobs")
    before = dropped._value.get()

    with caplog.at_level(logging.INFO, logger=app_module.__name__):
        response = client.post("/executions/e/retry-failed?force=true")

    assert response.json() == {"execution_id": "e", "requeued": 2}
    (skipped,) = [
        r for r in caplog.records if getattr(r, "event", "") == "analytics_history_skipped"
    ]
    assert skipped.levelno == logging.WARNING and skipped.jobs_skipped == 2
    assert dropped._value.get() - before == 2


# ----- jobs, errors, checkpoints, stats ---------------------------------------------


@pytest.fixture
def with_jobs(db: Session) -> Session:
    _execution(db, "running")
    _job(db, "j1", "completed", processed_records=10)
    _job(
        db,
        "j2",
        "failed",
        error_message="boom",
        error_traceback="Traceback...",
        completed_at=datetime(2026, 1, 1, 0, 0, 5),
    )
    _job(db, "j3", "pending", batch_number=2)
    _job(db, "j4", "failed", batch_number=2, error_message="bang")
    return db


def test_jobs_list_and_state_filter(client, with_jobs):
    jobs = client.get("/executions/e/jobs").json()
    assert {j["job_id"]: j["state"] for j in jobs} == {
        "j1": "completed",
        "j2": "failed",
        "j3": "pending",
        "j4": "failed",
    }
    failed = client.get("/executions/e/jobs", params={"state": "failed"}).json()
    assert {j["job_id"] for j in failed} == {"j2", "j4"}
    assert client.get("/executions/e/jobs", params={"state": "running"}).json() == []


def test_one_job_is_its_row_of_the_compact_list(client, db):
    _execution(db, "running")
    _execution(db, "running", "other")
    payload = {"source": {"config": {"records": list(range(50)), "password": "hunter2"}}}
    _job(db, "j1", "completed", stats={"records_input": 50})
    db.query(Job).update({"job_payload": payload})
    db.commit()
    _job(db, "theirs", "completed", eid="other")

    (listed,) = client.get("/executions/e/jobs", params={"compact": "true"}).json()
    response = client.get("/executions/e/jobs/j1")

    assert (response.status_code, response.json()) == (200, listed)
    assert "hunter2" not in response.text
    assert listed["job_payload"]["_truncated"]
    for path in ("/executions/e/jobs/theirs", "/executions/e/jobs/no", "/executions/no/jobs/j1"):
        assert client.get(path).status_code == 404
    assert client.get("/executions/e/jobs/page").json()["items"]  # not read as a job id


def test_jobs_are_paged_in_a_stable_order(client, db):
    _execution(db, "running")
    same = datetime(2026, 1, 1)  # a plan saves its jobs in bulk: equal created_at
    for job_id in ("j3", "j1", "j4", "j2"):
        _job(db, job_id, "pending", created_at=same)

    pages = [
        [j["job_id"] for j in client.get("/executions/e/jobs", params=p).json()]
        for p in ({"limit": 2}, {"limit": 2, "offset": 2}, {"offset": 3}, {"offset": 9})
    ]

    assert pages == [["j1", "j2"], ["j3", "j4"], ["j4"], []]


@pytest.mark.parametrize("params", [{"limit": 0}, {"offset": -1}])
def test_jobs_paging_out_of_range_is_422(client, db, params):
    _execution(db, "running")
    assert client.get("/executions/e/jobs", params=params).status_code == 422


def test_jobs_with_an_unknown_state_is_422_naming_the_states(client, db):
    _execution(db, "running")
    response = client.get("/executions/e/jobs", params={"state": "bogus"})
    assert response.status_code == 422
    detail = response.json()["detail"]
    assert detail.startswith("Unknown job state 'bogus'") and "dispatched" in detail


@pytest.fixture
def varied_jobs(db):
    """Seven jobs that differ in all a list of jobs is filtered and sorted by."""
    _execution(db, "failed")
    _execution(db, "completed", eid="other")
    at = datetime(2026, 1, 1)

    def add(job_id, state, minute, read=None, took=None, error=None, **cols):
        stats = {"records_input": read, "duration_seconds": took, "error_type": error}
        kept = {k: v for k, v in stats.items() if v is not None}
        cols.setdefault("created_at", at + timedelta(minutes=minute))
        _job(db, job_id, state, stats=kept or None, **cols)

    add("aa1", "completed", 1, read=30, took=4.0, batch_number=1)
    add("aa2", "failed", 2, read=50, took=1.5, error="KeyError", error_message="x")
    add("bb3", "failed", 3, read=9, took=10.0, error="TimeoutError", error_message="x")
    # Its worker died: no stats, and 6 s from its dispatch to its end.
    sent = at + timedelta(minutes=4)
    add("bb4", "failed", 4, error_message="lost", batch_number=2, attempts=1)
    add(
        "bb5", "failed", 5, attempts=1, dispatched_at=sent, completed_at=sent + timedelta(seconds=6)
    )
    # It read nothing, and waited until it was cancelled.
    add("CC6", "cancelled", 6, read=0, completed_at=at + timedelta(days=1), batch_number=2)
    # In the queue again after an error.
    add("cc7", "pending", 7, error="KeyError", error_message="x", batch_number=12)
    _job(db, "aa9", "failed", eid="other", stats={"error_type": "KeyError"}, error_message="x")


def _job_ids(client, **params):
    answer = client.get("/executions/e/jobs", params=params)
    assert answer.status_code == 200, answer.text
    return [row["job_id"] for row in answer.json()]


@pytest.mark.parametrize(
    "sort, order, expected",
    [
        ("created_at", "desc", ["cc7", "CC6", "bb5", "bb4", "bb3", "aa2", "aa1"]),
        ("records", "desc", ["aa2", "aa1", "bb3", "CC6", "bb4", "bb5", "cc7"]),
        ("records", "asc", ["bb3", "aa1", "aa2", "CC6", "bb4", "bb5", "cc7"]),
        ("duration", "desc", ["bb3", "bb5", "aa1", "aa2", "CC6", "bb4", "cc7"]),
        ("duration", "asc", ["aa2", "aa1", "bb5", "bb3", "CC6", "bb4", "cc7"]),
    ],
)
def test_jobs_are_sorted_over_every_page(client, varied_jobs, sort, order, expected):
    """Those without a value to sort by come last both ways, by id."""
    assert _job_ids(client, sort=sort, order=order) == expected
    pages = [_job_ids(client, sort=sort, order=order, limit=2, offset=n) for n in (0, 2, 4, 6)]
    assert sum(pages, []) == expected


def test_jobs_are_filtered_by_states_error_types_and_id_or_batch(client, varied_jobs):
    assert _job_ids(client, state="completed,cancelled") == ["aa1", "CC6"]
    assert _job_ids(client, error_type="KeyError") == ["aa2", "cc7"]
    assert _job_ids(client, error_type=["TimeoutError", ""]) == ["bb3", "bb4", "bb5"]
    assert _job_ids(client, error_type="KeyError", state="failed") == ["aa2"]
    assert _job_ids(client, job=" cC ") == ["CC6", "cc7"]
    assert _job_ids(client, job="2") == ["bb4", "CC6"]  # batch 2, not batch 12
    assert _job_ids(client, job="a%") == [] and _job_ids(client, job="9" * 30) == []
    assert len(_job_ids(client, job="", state="")) == 7  # blank is no filter
    for wrong in ({"sort": "error"}, {"order": "up"}):
        assert client.get("/executions/e/jobs", params=wrong).status_code == 422


def test_the_counts_of_jobs_say_what_each_choice_would_show(client, varied_jobs):
    def counts(**params):
        answer = client.get("/executions/e/jobs/counts", params=params)
        assert answer.status_code == 200, answer.text
        found = answer.json()
        assert found["total"] == len(_job_ids(client, **params))
        return found

    states = {"completed": 1, "failed": 4, "cancelled": 1, "pending": 1}
    assert counts() == {
        "total": 7,
        "states": states,
        "error_types": {"KeyError": 2, "TimeoutError": 1, "": 2},
    }
    # Each filter's own counts leave it out.
    assert counts(state="pending") == {
        "total": 1,
        "states": states,
        "error_types": {"KeyError": 1},
    }
    assert counts(error_type="KeyError", state="failed") == {
        "total": 1,
        "states": {"failed": 1, "pending": 1},
        "error_types": {"KeyError": 1, "TimeoutError": 1, "": 2},
    }
    assert counts(job="bb")["states"] == {"failed": 3}
    assert counts(job="zz") == {"total": 0, "states": {}, "error_types": {}}
    assert client.get("/executions/e/jobs/counts?state=bogus").status_code == 422
    assert client.get("/executions/nope/jobs/counts").status_code == 404


def test_jobs_of_an_unknown_execution_is_404(client):
    assert client.get("/executions/nope/jobs").status_code == 404


def test_jobs_of_an_execution_without_jobs_is_empty(client, db):
    _execution(db, "pending")
    assert client.get("/executions/e/jobs").json() == []


def test_errors_lists_failed_jobs(client, with_jobs):
    errors = {e["job_id"]: e for e in client.get("/executions/e/errors").json()}
    assert set(errors) == {"j2", "j4"}
    assert errors["j2"] == {
        "job_id": "j2",
        "batch_number": 1,
        "error_message": "boom",
        "error_traceback": "Traceback...",
        "failed_at": "2026-01-01T00:00:05",
    }
    assert errors["j4"]["failed_at"] is None and errors["j4"]["batch_number"] == 2


def test_errors_of_a_clean_or_unknown_execution(client, db):
    _execution(db, "completed")
    assert client.get("/executions/e/errors").json() == []
    assert client.get("/executions/nope/errors").status_code == 404


def test_execution_stats_route(client, with_jobs):
    body = client.get("/executions/e/stats").json()
    assert body["execution_id"] == "e" and body["state"] == "running"
    assert (body["jobs_completed"], body["jobs_failed"], body["jobs_pending"]) == (1, 2, 1)
    assert "jobs_cancelled" in body
    assert [c["batch_number"] for c in body["checkpoints"]] == [1, 2]


def test_execution_stats_route_masks_a_hooks_error(client, db):
    _execution(db, "completed", eid="hooked", hook_error="https://u:p4ss@h/x failed")
    answer = client.get("/executions/hooked/stats")
    assert answer.status_code == 200 and "p4ss" not in answer.text
    assert answer.json()["hooks"]["error"] == "https://u:***@h/x failed"


def test_execution_stats_route_errors(client, monkeypatch):
    assert client.get("/executions/nope/stats").status_code == 404

    def broken(self, execution_id):
        raise RuntimeError("db gone")

    monkeypatch.setattr(ReflowManager, "get_execution_stats", broken)
    response = client.get("/executions/e/stats")
    assert response.status_code == 500 and "db gone" in response.json()["detail"]


# ----- request bodies refuse unknown fields ------------------------------------------


@pytest.mark.parametrize("typo", [{"rate_limt": 10}, {"runtime_parmas": {"env": "dev"}}])
def test_run_with_a_misspelt_field_is_422_and_creates_nothing(client, db, background, typo):
    # A misspelt field used to be dropped: the run went ahead without it (no rate limit).
    response = client.post(
        "/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, **typo}
    )

    assert response.status_code == 422, response.text
    (error,) = response.json()["detail"]
    assert error["type"] == "extra_forbidden" and error["loc"] == ["body", next(iter(typo))]
    assert db.query(Execution).count() == 0
    assert background["dispatch"] == []


def test_a_state_override_with_a_misspelt_field_is_422_and_changes_nothing(client, db):
    _execution(db, "running")

    response = client.patch(
        "/executions/e/state", json={"state": "failed", "eror_message": "stuck"}
    )

    assert response.status_code == 422, response.text
    assert response.json()["detail"][0]["type"] == "extra_forbidden"
    assert _execution_row(db).state == "running"


def test_a_rate_change_with_a_misspelt_field_is_422_and_changes_nothing(client, db):
    _execution(db, "running", rate_limit=60.0)

    response = client.patch(
        "/executions/e/rate-limit", json={"rate_limit": 30, "record_rate_limt": 600}
    )

    assert response.status_code == 422, response.text
    assert response.json()["detail"][0]["loc"] == ["body", "record_rate_limt"]
    execution = _execution_row(db)
    assert (execution.rate_limit, execution.record_rate_limit) == (60.0, None)


# ----- the run's mode in the /run answer ----------------------------------------------


def test_run_answers_with_the_managers_mode_when_the_request_names_none(
    client, background, monkeypatch
):
    body = {"pipeline_name": PIPE, "runtime_params": {"env": "dev"}}
    assert client.post("/run", json=body).json()["mode"] == "local"  # EXECUTION_MODE
    assert background["dispatch"][-1]["mode"] is None  # the dispatch uses the manager's

    monkeypatch.setenv("EXECUTION_MODE", "distributed")
    assert client.post("/run", json=body).json()["mode"] == "distributed"

    monkeypatch.delenv("EXECUTION_MODE")
    assert client.post("/run", json=body).json()["mode"] == "distributed"  # the default


def test_run_answers_with_the_requests_mode_when_it_names_one(client, background):
    body = {"pipeline_name": PIPE, "runtime_params": {"env": "dev"}, "mode": "distributed"}
    response = client.post("/run", json=body)
    assert response.status_code == 202
    assert response.json()["mode"] == "distributed"  # EXECUTION_MODE is local
    assert background["dispatch"][-1]["mode"] == "distributed"


# ----- GET /executions --------------------------------------------------------------


@pytest.fixture
def listed(db: Session) -> Session:
    start = datetime(2026, 1, 1)
    rows = [
        ("e1", PIPE, "completed"),
        ("e2", "other_pipeline", "failed"),
        ("e3", PIPE, "failed"),
        ("e4", PIPE, "running"),
    ]
    for minute, (eid, pipeline, state) in enumerate(rows):
        db.add(
            Execution(
                execution_id=eid,
                pipeline_name=pipeline,
                state=state,
                plan_complete=True,
                created_at=start + timedelta(minutes=minute),
                runtime_params={"db_password": "pw1", "env": "dev"},
                error_message=(
                    "could not connect to postgresql://app:hunter2@db/x"
                    if state == "failed"
                    else None
                ),
            )
        )
    db.commit()
    return db


def _ids(client: TestClient, **params: Any) -> List[str]:
    response = client.get("/executions", params=params)
    assert response.status_code == 200, response.text
    return [row["execution_id"] for row in response.json()]


def test_executions_are_listed_newest_first(client, listed):
    assert _ids(client) == ["e4", "e3", "e2", "e1"]


def test_executions_filter_by_pipeline_and_state(client, listed):
    assert _ids(client, pipeline=PIPE) == ["e4", "e3", "e1"]
    assert _ids(client, state="failed") == ["e3", "e2"]
    assert _ids(client, pipeline=PIPE, state="failed") == ["e3"]
    assert _ids(client, pipeline="nope") == []
    assert _ids(client, state="paused") == []


def test_the_newest_execution_of_each_pipeline(client, listed):
    # The console took it from the newest 200 runs: a pipeline older than them had none.
    assert _ids(client, latest=True) == ["e4", "e2"]
    assert _ids(client, latest=True, pipeline="other_pipeline") == ["e2"]
    # The newest run, if it is in that state: not the newest run in that state.
    assert _ids(client, latest=True, state="failed") == ["e2"]
    assert _ids(client, latest=True, limit=1) == ["e4"]
    assert _ids(client, latest=True, before="e4") == ["e2"]


def test_executions_are_paged(client, listed):
    assert _ids(client, limit=2) == ["e4", "e3"]
    assert _ids(client, limit=2, offset=2) == ["e2", "e1"]
    assert _ids(client, offset=3) == ["e1"]
    assert _ids(client, offset=9) == []


def test_executions_with_the_same_created_at_page_in_a_stable_order(client, db):
    same = datetime(2026, 1, 1)
    for eid in ("b", "c", "a"):
        db.add(Execution(execution_id=eid, pipeline_name=PIPE, state="completed", created_at=same))
    db.commit()
    assert [_ids(client, limit=1, offset=n) for n in range(3)] == [["c"], ["b"], ["a"]]


@pytest.mark.parametrize(
    "params", [{"limit": 0}, {"limit": 501}, {"offset": -1}, {"state": "done"}]
)
def test_executions_out_of_range_or_unknown_state_is_422(client, listed, params):
    response = client.get("/executions", params=params)
    assert response.status_code == 422, response.text
    if "state" in params:
        detail = response.json()["detail"]
        assert detail.startswith("Unknown state 'done'") and "completed" in detail


def test_listed_executions_leave_out_params_and_hide_url_passwords(client, listed):
    rows = {row["execution_id"]: row for row in client.get("/executions").json()}

    assert all("runtime_params" not in row for row in rows.values())
    assert rows["e3"]["error_message"] == "could not connect to postgresql://app:***@db/x"
    assert rows["e1"]["error_message"] is None
    assert (rows["e1"]["pipeline_name"], rows["e1"]["state"]) == (PIPE, "completed")
    assert rows["e1"]["created_at"] == "2026-01-01T00:00:00"
    assert "hunter2" not in str(rows) and "pw1" not in str(rows)
    # The execution's own route still has its params (redacted).
    stats = client.get("/executions/e1/stats").json()
    assert stats["runtime_params"]["env"] == "dev"


def test_an_executions_to_dict_still_has_its_params(listed):
    execution = listed.query(Execution).filter(Execution.execution_id == "e1").one()
    summary = execution.summary_dict()
    full = execution.to_dict()
    assert "runtime_params" not in summary
    assert full == {**summary, "runtime_params": {"db_password": "pw1", "env": "dev"}}


def test_listed_and_paused_executions_count_their_jobs_as_they_are_now(client, db):
    # The row's counters are written at drive-loop checkpoints only: a running
    # execution listed 0 jobs completed, and /pause echoed the stale numbers.
    _execution(db, "running", "live", jobs_completed=0, jobs_dispatched=0)
    for n, state in enumerate(["completed", "completed", "deduplicated", "failed", "running"]):
        _job(db, f"j{n}", state, eid="live")
    _execution(db, "running", "nojobs", jobs_completed=7)

    rows = {row["execution_id"]: row for row in client.get("/executions").json()}
    live = rows["live"]
    assert (live["jobs_completed"], live["deduplicated_jobs"], live["jobs_failed"]) == (3, 1, 1)
    assert live["jobs_dispatched"] == 5
    assert rows["nojobs"]["jobs_completed"] == 0

    paused = client.post("/executions/live/pause").json()["execution"]
    assert (paused["state"], paused["jobs_completed"]) == ("paused", 3)
    resumed = client.post("/executions/live/resume").json()["execution"]
    assert resumed["jobs_completed"] == 3
    cancelled = client.post("/executions/live/cancel").json()["execution"]
    assert (cancelled["state"], cancelled["jobs_completed"]) == ("cancelled", 3)


# ===== GET /executions: time, several states and a cursor =====


def _at(minutes_ago: int) -> datetime:
    return _now() - timedelta(minutes=minutes_ago)


def test_executions_are_listed_newest_first_and_redacted(client, db):
    _execution(db, "completed", "old", created_at=_at(30))
    _execution(
        db,
        "failed",
        "new",
        created_at=_at(1),
        error_message="connect to postgresql://app:hunter2@db:5432/x failed",
    )

    answer = client.get("/executions").json()

    assert [e["execution_id"] for e in answer] == ["new", "old"]
    # A list row carries error_message (not runtime_params): its URL password is masked.
    assert "postgresql://app:" in answer[0]["error_message"]
    assert "hunter2" not in str(answer)


def test_an_error_an_older_release_stored_is_masked_when_it_is_shown(client, db):
    _execution(db, "failed", "old", created_at=_at(1))
    raw = "connect to postgresql://app:hunter2@db:5432/x failed"  # no column type in between
    db.execute(text("UPDATE executions SET error_message = :raw"), {"raw": raw})
    db.commit()

    answer = client.get("/executions").json()

    assert answer[0]["error_message"] == "connect to postgresql://app:***@db:5432/x failed"


def test_executions_are_filtered_by_state_pipeline_and_time(client, db):
    _execution(db, "completed", "a", created_at=_at(50))
    _execution(db, "failed", "b", created_at=_at(20))
    _execution(db, "running", "c", created_at=_at(10))
    db.add(Execution(execution_id="d", pipeline_name="other", state="failed", created_at=_at(5)))
    db.commit()

    def ids(query: str) -> list:
        return [e["execution_id"] for e in client.get(f"/executions?{query}").json()]

    assert ids("state=failed") == ["d", "b"]
    assert ids("state=failed,%20running") == ["d", "c", "b"]
    assert ids(f"pipeline={PIPE}&state=failed") == ["b"]
    since = _at(30).isoformat()
    until = _at(8).isoformat()
    assert ids(f"since={since}&until={until}") == ["c", "b"]
    # A time with an offset is the same instant in UTC.
    aware = (_at(30).replace(tzinfo=timezone.utc)).astimezone(timezone(timedelta(hours=3)))
    assert ids(f"pipeline={PIPE}&since={aware.isoformat().replace('+', '%2B')}") == ["c", "b"]


def test_executions_of_a_time_range_are_those_active_in_it(client, db):
    for eid, state, created, ended in (
        ("over", "completed", 90, 70),
        ("into", "completed", 90, 50),  # began before the range and ran into it
        ("open", "running", 200, None),
        ("inside", "failed", 40, 35),
        ("later", "completed", 10, 5),
    ):
        db.add(
            Execution(
                execution_id=eid,
                pipeline_name=PIPE,
                state=state,
                created_at=_at(created),
                completed_at=None if ended is None else _at(ended),
            )
        )
    db.commit()
    query = f"active_since={_at(60).isoformat()}&until={_at(30).isoformat()}"
    listed = [e["execution_id"] for e in client.get(f"/executions?{query}").json()]
    assert listed == ["inside", "into", "open"]


def test_executions_are_filtered_by_what_started_them(client, db):
    for eid, trigger, minutes in (("a", "api", 30), ("s", "schedule", 20), ("q", "dlq", 10)):
        db.add(
            Execution(
                execution_id=eid,
                pipeline_name=PIPE,
                state="completed",
                created_at=_at(minutes),
                triggered_by=trigger,
            )
        )
    db.add(Execution(execution_id="old", pipeline_name=PIPE, state="completed", created_at=_at(40)))
    db.commit()

    def rows(query: str) -> list:
        return [
            (e["execution_id"], e["triggered_by"])
            for e in client.get(f"/executions?{query}").json()
        ]

    assert rows("triggered_by=schedule") == [("s", "schedule")]
    assert rows("triggered_by=dlq,%20api") == [("q", "dlq"), ("a", "api")]
    # Rows from before the column say None and are listed only unfiltered.
    assert ("old", None) in rows("")
    assert client.get("/executions/s/stats").json()["triggered_by"] == "schedule"


def test_the_list_and_the_stats_say_when_a_run_started(client, db):
    started = _at(5)
    db.add(Execution(execution_id="b", pipeline_name=PIPE, state="running", created_at=_at(9)))
    db.add(
        Execution(
            execution_id="r",
            pipeline_name=PIPE,
            state="running",
            created_at=_at(10),
            started_at=started,
        )
    )
    db.commit()

    listed = {e["execution_id"]: e["started_at"] for e in client.get("/executions").json()}
    assert listed == {"b": None, "r": started.isoformat()}
    assert client.get("/executions/r/stats").json()["started_at"] == started.isoformat()


def test_executions_page_by_the_last_one_seen(client, db):
    created = _at(5)
    for eid in ("p1", "p2", "p3"):  # same created_at: the id breaks the tie, descending
        _execution(db, "completed", eid, created_at=created)
    _execution(db, "completed", "p0", created_at=_at(60))

    def page(query: str) -> list:
        return [e["execution_id"] for e in client.get(f"/executions?{query}").json()]

    first = page("limit=2")
    # A run started between the pages does not shift the second one.
    _execution(db, "running", "late", created_at=_at(0))

    assert first == ["p3", "p2"]
    assert page(f"limit=2&before={first[-1]}") == ["p1", "p0"]
    assert page("limit=2&before=p0") == []


@pytest.mark.parametrize(
    "query, fragment",
    [
        ("state=done", "Unknown state 'done'"),
        ("triggered_by=cron", "Unknown triggered_by 'cron'"),
        ("before=nope", "before names no execution"),
    ],
)
def test_executions_with_an_unknown_state_or_cursor_are_422(client, query, fragment):
    response = client.get(f"/executions?{query}")

    assert response.status_code == 422
    assert fragment in response.json()["detail"]


def _finished(db, eid: str, pipeline: str, minutes: int, lasted: int, **columns: Any) -> None:
    started = _at(minutes)
    columns.setdefault("triggered_by", "api")
    _execution(
        db,
        columns.pop("state", "completed"),
        eid,
        pipeline_name=pipeline,
        created_at=started,
        completed_at=started + timedelta(seconds=lasted),
        **columns,
    )


@pytest.fixture
def various(db):
    _finished(db, "aa1", "Beta", 9, 30, total_jobs=5, records_out=7)
    _finished(db, "aa2", "alpha", 8, 10, total_jobs=0)
    _finished(db, "bb1", "alpha", 7, 20, state="failed", total_jobs=9, jobs_failed=2, records_out=7)
    _job(db, "bb1-j", "failed", eid="bb1")
    _finished(db, "bb2", "gamma", 6, 5, total_jobs=1, records_out=1, triggered_by="schedule")
    return db


def _page(client, **params):
    answer = client.get("/executions/page", params=params)
    assert answer.status_code == 200, answer.text
    return answer.json()


def _sorted(client, **params):
    return [row["execution_id"] for row in _page(client, **params)["items"]]


@pytest.mark.parametrize(
    "sort, most_first",
    [
        ("created_at", ["bb2", "bb1", "aa2", "aa1"]),
        ("pipeline", ["bb2", "bb1", "aa2", "aa1"]),
        ("jobs", ["bb1", "aa1", "bb2", "aa2"]),
        ("records_out", ["bb1", "aa1", "bb2", "aa2"]),
        ("duration", ["aa1", "bb1", "aa2", "bb2"]),
    ],
)
def test_executions_are_sorted_over_every_page(client, various, sort, most_first):
    """The console sorted only the page it had, so "most jobs first" was the most of 50."""
    for order, expected in (("desc", most_first), ("asc", most_first[::-1])):
        assert _sorted(client, sort=sort, order=order) == expected
        seen, params = [], {"sort": sort, "order": order, "limit": 1}
        while page := _page(client, **params):
            seen += [row["execution_id"] for row in page["items"]]
            params["cursor"] = page["next_cursor"]
            if page["next_cursor"] is None:
                break
        assert seen == expected


def test_an_open_execution_lasts_until_now(client, various):
    _execution(various, "running", "open", created_at=_at(5))
    assert _sorted(client, sort="duration") == ["open", "aa1", "bb1", "aa2", "bb2"]


@pytest.mark.parametrize("sort", ["records_out", "jobs"])
def test_a_page_goes_on_from_the_value_its_last_run_was_listed_with(client, various, sort):
    """Fewest first ends its page on an open run, which has nothing yet. When that run ends
    with more than any other, the page after it must not start there."""
    _execution(various, "running", "open", created_at=_at(1), records_out=0, total_jobs=0)
    params = {"sort": sort, "order": "asc"}
    before = _sorted(client, **params)
    first = _page(client, limit=before.index("open") + 1, **params)
    various.query(Execution).filter_by(execution_id="open").update(
        {"records_out": 10**6, "total_jobs": 10**6}
    )
    various.commit()
    rest = _sorted(client, cursor=first["next_cursor"], **params)
    assert [r["execution_id"] for r in first["items"]] + rest == [*before, "open"]


def test_an_open_execution_keeps_its_place_as_time_goes_on(client, various, monkeypatch):
    """It lasts until the first page was read, not until each page is: 2 s longer by then, the
    run between was on no page."""
    clock = [_at(5) + timedelta(seconds=100)]
    monkeypatch.setattr(app_module, "database_now", lambda db: clock[0])
    _execution(various, "running", "open", created_at=_at(5))
    _finished(various, "near", "alpha", 9, 101)
    params = {"sort": "duration", "order": "asc"}
    first = _page(client, limit=5, **params)
    assert first["items"][-1]["execution_id"] == "open"
    clock[0] += timedelta(seconds=2)
    assert _sorted(client, cursor=first["next_cursor"], **params) == ["near"]


@pytest.mark.parametrize("order", ["desc", "asc"])
def test_an_execution_that_starts_between_two_pages_keeps_its_place(
    client, various, monkeypatch, order
):
    """Its time counted from its start at once: it was on two pages, or on none."""
    now = _at(5) + timedelta(seconds=100)
    monkeypatch.setattr(app_module, "database_now", lambda db: now)
    _execution(various, "pending", "waits", created_at=_at(5))
    params = {"sort": "duration", "order": order}
    whole = _sorted(client, **params)
    first = _page(client, limit=1, **params)
    various.query(Execution).filter_by(execution_id="waits").update(
        {"state": "running", "started_at": now + timedelta(seconds=2)}
    )
    various.commit()
    rest = _sorted(client, cursor=first["next_cursor"], **params)
    assert [r["execution_id"] for r in first["items"]] + rest == whole


def test_a_cursor_of_another_order_is_refused(client, various):
    cursor = _page(client, sort="jobs", limit=1)["next_cursor"]
    for params in ({"sort": "duration", "cursor": cursor}, {"cursor": "zz"}):
        answer = client.get("/executions/page", params=params)
        assert answer.status_code == 422 and "cursor" in answer.json()["detail"]


def test_executions_filter_by_several_pipelines_jobs_and_id(client, various):
    assert _ids(client, pipeline=["alpha", "gamma"]) == ["bb2", "bb1", "aa2"]
    assert _ids(client, jobs="failed") == ["bb1"]
    assert _ids(client, jobs="none") == ["aa2"]
    assert _ids(client, jobs="failed,none", id="AA") == ["aa2"]
    assert _ids(client, jobs="none,some") == ["bb2", "bb1", "aa2", "aa1"]
    assert _ids(client, id="a%") == [] and _ids(client, id="_a") == []
    assert client.get("/executions?jobs=most").status_code == 422
    assert len(_ids(client, pipeline="")) == 4  # blank is no filter, as in the others


def test_only_the_runs_that_completed_without_jobs_are_left_out(client, various):
    """A run that is planning, or broke before its plan was whole, counts 0 jobs as well: who
    hides the runs that had nothing to do still wants to see those."""
    for eid, state in (("plans", "pending"), ("broke", "failed")):
        _execution(various, state, eid, created_at=_at(1), total_jobs=0)
    assert set(_ids(client, jobs="some")) == {"plans", "broke", "bb2", "bb1", "aa1"}
    counts = client.get("/executions/counts?jobs=some").json()
    assert (counts["total"], counts["jobs"]["some"], counts["jobs"]["none"]) == (5, 5, 1)


def test_an_execution_is_found_by_the_part_of_its_id_that_is_shown(client, db):
    # Every run of a schedule begins with its name, so the console shows how the id ends.
    for eid in ("sched-nightly-5e6f7a8b", "dlq-5e6f7a8b9c0d", "5e6f7a8b-1111", "x-5e6f7a8b"):
        _execution(db, "completed", eid)
    shown = {"sched-nightly-5e6f7a8b", "dlq-5e6f7a8b9c0d", "5e6f7a8b-1111"}
    assert set(_ids(client, id="5E6F")) == shown
    assert _ids(client, id="sched-n") == ["sched-nightly-5e6f7a8b"]


@pytest.mark.parametrize("state", ["running", "cancelled", "failed"])
def test_a_run_has_failed_jobs_when_its_jobs_say_so(client, various, state):
    """Its own count is behind while it is open, and stays so when jobs in hand fail after a
    cancel or the run broke while it sent them: the list showed 1 failed, the filter 0."""
    _execution(various, state, "behind", created_at=_at(1), total_jobs=2)
    _job(various, "j", "failed", eid="behind")
    assert _ids(client, jobs="failed") == ["behind", "bb1"]
    counts = client.get("/executions/counts?jobs=failed").json()
    assert (counts["total"], counts["jobs"]["failed"]) == (2, 2)


def test_the_counts_say_what_each_choice_would_show(client, various):
    counts = client.get("/executions/counts").json()
    assert counts == {
        "total": 4,
        "pipelines": {"Beta": 1, "alpha": 2, "gamma": 1},
        "states": {"completed": 3, "failed": 1},
        "triggers": {"api": 3, "schedule": 1},
        "jobs": {"failed": 1, "none": 1, "some": 3},
    }
    # One filter leaves out itself and keeps the others.
    chosen = client.get("/executions/counts?pipeline=alpha&state=completed&jobs=none").json()
    assert chosen["total"] == 1
    assert chosen["pipelines"] == {"alpha": 1} and chosen["states"] == {"completed": 1}
    assert chosen["jobs"] == {"failed": 0, "none": 1, "some": 0}
    since = client.get("/executions/counts", params={"since": _at(8).isoformat(), "id": "b"})
    assert since.json()["total"] == 2
    # A run from before its trigger was kept is in the total, under no choice.
    _finished(various, "old", "gamma", 60, 5, triggered_by=None)
    counts = client.get("/executions/counts").json()
    assert (counts["total"], counts["triggers"]) == (5, {"api": 3, "schedule": 1})


def test_an_empty_state_filter_lists_everything(client, db):
    _execution(db, "completed", "x", created_at=_at(1))

    assert len(client.get("/executions?state=").json()) == 1
    assert len(client.get("/executions?state=,%20").json()) == 1


# ----- the console's window, rate, trimmed payloads and grouped errors ---------------


def test_execution_stats_report_the_window_and_jobs_per_minute(client, db):
    from reflowfy.reflow_manager import drive_loop

    _execution(db, "running")
    _job(db, "j1", "completed", completed_at=_now() - timedelta(seconds=1))
    _job(db, "j2", "failed", completed_at=_now() - timedelta(seconds=2))
    _job(db, "j3", "completed", completed_at=_now() - timedelta(hours=2))

    body = client.get("/executions/e/stats").json()

    assert body["max_in_flight"] == drive_loop.MAX_IN_FLIGHT_JOBS
    assert len(body["jobs_per_minute"]) == 30 and sum(body["jobs_per_minute"]) == 2


def test_jobs_compact_cuts_long_payload_lists(client, db):
    _execution(db, "running")
    db.add(
        Job(
            job_id="j1",
            execution_id="e",
            batch_number=1,
            state="pending",
            job_payload={"source": {"config": {"records": list(range(30))}}},
        )
    )
    db.commit()

    (full,) = client.get("/executions/e/jobs").json()
    (compact,) = client.get("/executions/e/jobs", params={"compact": "true"}).json()

    assert len(full["job_payload"]["source"]["config"]["records"]) == 30
    assert "_truncated" not in full["job_payload"]
    assert compact["job_payload"]["source"]["config"]["records"] == list(range(20))
    assert compact["job_payload"]["_truncated"] == {"source.config.records": 30}


def test_errors_grouped_by_type(client, db):
    _execution(db, "failed")
    _job(db, "j1", "failed", stats={"error_type": "KeyError"}, error_message="KeyError: 'x'")
    _job(db, "j2", "failed", stats={"error_type": "KeyError"})
    _job(db, "j3", "failed", stats={"error_type": "ValueError"})

    groups = client.get("/executions/e/errors", params={"group": "error_type"}).json()

    assert [(g["error_type"], g["count"], g["executions"]) for g in groups] == [
        ("KeyError", 2, 1),
        ("ValueError", 1, 1),
    ]
    assert groups[0]["sample_job_id"] == "j1"
    assert groups[0]["sample_error_message"] == "KeyError: 'x'"


def test_errors_grouped_of_an_unknown_execution_or_by_another_key(client, db):
    _execution(db, "completed")
    assert client.get("/executions/e/errors", params={"group": "error_type"}).json() == []
    assert client.get("/executions/nope/errors", params={"group": "error_type"}).status_code == 404
    assert client.get("/executions/e/errors", params={"group": "pipeline"}).status_code == 422


def test_listing_more_executions_takes_no_more_queries(client, listed):
    """Counting the jobs expired the listed rows, and each was read again on its own."""
    statements: List[str] = []
    engine = listed.get_bind()

    def seen(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", seen)
    try:
        taken = {}
        for limit in (1, 4):
            listed.expire_all()
            statements.clear()
            assert len(_ids(client, limit=limit)) == limit
            taken[limit] = len(statements)
    finally:
        event.remove(engine, "before_cursor_execute", seen)
    assert taken[4] == taken[1], statements


# ----- low faults of the 2026-12-23 bug hunt ------------------------------------------


def test_an_execution_id_too_long_for_its_rate_bucket_is_422(client):
    """The run waited for ever: its bucket's name was refused at every start."""
    longest = 255 - len(f"{PIPE}::records")
    body = {"pipeline_name": PIPE, "runtime_params": {"env": "dev"}}
    refused = client.post("/run", json={**body, "execution_id": "x" * (longest + 1)})
    assert refused.status_code == 422
    assert f"at most {longest} fit" in refused.text
    assert client.post("/run", json={**body, "execution_id": "x" * longest}).status_code == 202
    assert client.post("/run", json={**body, "execution_id": "a\x00b"}).status_code == 422


def test_the_run_route_names_a_route_that_exists():
    paths = app_module.app.openapi()["paths"]
    named = re.findall(r"GET (/\S+)", paths["/run"]["post"]["description"])
    assert named and all("get" in paths.get(path, {}) for path in named), named


def test_a_run_the_database_cannot_hold_is_422(client, monkeypatch):
    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise DataError("INSERT …", {}, Exception("invalid input syntax for type json\nDETAIL: x"))

    monkeypatch.setattr(ReflowManager, "create_execution", refuse)
    answer = client.post("/run", json={"pipeline_name": PIPE, "runtime_params": {"env": "dev"}})
    assert answer.status_code == 422
    assert answer.json()["detail"] == (
        "The run cannot be stored: invalid input syntax for type json"
    )


def test_a_run_opened_again_keeps_its_requeued_jobs(db):
    """The end of a run cancelled its unstarted jobs after /retry-failed had requeued them."""
    db.add(Execution(execution_id="e", pipeline_name=PIPE, state="failed"))
    db.add(Job(job_id="j", execution_id="e", state="failed", job_payload={}))
    db.commit()
    manager = ReflowManager(db, execution_mode="local")

    assert manager.retry_failed("e", None, None) == (1, True)
    assert manager.job_manager.cancel_unstarted_jobs("e", only_if_ended=True) == 0
    assert db.query(Job).one().state == "pending"
    assert manager.retry_failed("e", None, None) == (0, False)  # nothing failed any more
    assert manager.job_manager.cancel_unstarted_jobs("e") == 1


def test_a_value_refused_for_good_ends_the_resumed_run(factory, db, monkeypatch):
    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise DataError("INSERT …", {}, Exception("value too long"))

    db.add(Execution(execution_id="e", pipeline_name=PIPE, state="running", plan_complete=True))
    db.commit()
    monkeypatch.setattr(app_module, "SessionLocal", factory)
    monkeypatch.setattr(PipelineRunner, "resume_execution", refuse)
    app_module._resume_execution_sync("e")
    db.expire_all()
    assert db.query(Execution).one().state == "failed"


def _refusing(self: Any, params: Any) -> List[str]:
    return ["cannot reach postgresql://svc:SEKRET1@db/x"]


def test_a_refusal_of_the_pipeline_s_own_shows_no_password(client, monkeypatch):
    # validate_parameters is the user's: its text was answered as it is.
    monkeypatch.setattr(_RoutesPipeline, "validate_parameters", _refusing)
    run = client.post("/run", json={"pipeline_name": PIPE})
    later = client.post("/dlq/schedule", json={"pipeline_name": PIPE, "job_payload": {}})
    for response in (run, later):
        assert response.status_code == 422, response.text
        assert "SEKRET1" not in response.text and "svc:***@db/x" in response.text


@pytest.mark.parametrize("path", ["/dlq/jobs/{id}/dispatch", "/dlq/pipelines/{name}/dispatch"])
def test_a_dispatch_that_is_refused_shows_no_password(client, db, monkeypatch, path):
    from reflowfy.reflow_manager import periodic
    from reflowfy.reflow_manager.dlq_scheduler import DLQScheduler

    body = {"pipeline_name": PIPE, "job_payload": {"env": "dev"}}
    job = client.post("/dlq/schedule", json=body).json()
    monkeypatch.setitem(
        periodic._running, DLQScheduler, DLQScheduler(pipeline_runner_factory=lambda: None)
    )
    monkeypatch.setattr(_RoutesPipeline, "validate_parameters", _refusing)
    response = client.post(path.format(id=job["id"], name=PIPE))
    assert response.status_code == 400, response.text
    assert "SEKRET1" not in response.text and "svc:***@db/x" in response.text
