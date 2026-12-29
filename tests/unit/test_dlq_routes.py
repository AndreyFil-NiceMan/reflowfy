"""`/dlq/*` routes (dlq_routes.py) against a real SQLite database.

The DLQ is a "run this pipeline later with these params" queue: scheduling stores a row,
dispatching hands its payload to `start.stage_execution` (faked here) as runtime params.
"""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import logging

import pytest
from types import SimpleNamespace
from typing_extensions import Annotated, NotRequired
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.app as app_module
import reflowfy.reflow_manager.dlq_routes as dlq_routes
import reflowfy.reflow_manager.dlq_scheduler as dlq_scheduler_mod
from reflowfy.reflow_manager import periodic
from reflowfy.reflow_manager.database import get_db
import reflowfy.reflow_manager.start as start_mod
from reflowfy.core.registry import PipelineNotFoundError
from reflowfy.reflow_manager.dlq_scheduler import (
    DLQ_DEFAULT_DELAY_MINUTES,
    DLQ_MAX_RETRIES,
    DLQScheduler,
)
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.runtime_params import Param, RuntimeParams
from reflowfy.store.models import Base, DLQJob, DLQJobArchive

CONTROLS = ("rate_limit", "record_rate_limit", "reason")


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.fixture
def engine(tmp_path):
    eng = create_engine(
        f"sqlite:///{tmp_path}/dlq.db",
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


@pytest.fixture(autouse=True)
def _registered_pipelines():
    """POST /dlq/schedule only accepts registered pipelines; register the names used here."""
    from reflowfy.core.registry import pipeline_registry

    names = ["p", "q", "a", "b", "other"]
    added = [n for n in names if pipeline_registry.get(n) is None]
    for name in added:
        # Only what the schedule's check_runnable calls: every params valid.
        pipeline_registry._pipelines[name] = SimpleNamespace(
            name=name,
            apply_defaults=lambda params: params,
            validate_parameters=lambda p: [],
            undeclared_params=lambda p: None,
        )
    yield
    for name in added:
        pipeline_registry._pipelines.pop(name, None)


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


class _Runner:
    """Stands in for staging and starting a run: records each staged run."""

    def __init__(self, fail: bool = False) -> None:
        self.calls: List[Dict[str, Any]] = []
        self.started: List[str] = []
        self.fail = fail
        self.controls: Dict[str, Any] = {}

    def stage(
        self,
        db: Any,
        execution_id: str,
        pipeline_name: str,
        params: Dict[str, Any],
        *,
        triggered_by: str,
        **controls: Any,
    ):
        self.controls = controls
        assert triggered_by == "dlq"  # every DLQ dispatch says the DLQ started it
        self.calls.append(
            {"pipeline_name": pipeline_name, "params": params, "execution_id": execution_id}
        )
        if self.fail:
            raise RuntimeError("source unreachable")
        return start_mod.StagedRun(execution_id, pipeline_name, params)

    def start(self, factory: Any, execution_id: str, *_: Any, **__: Any) -> None:
        self.started.append(execution_id)


@pytest.fixture
def runner(monkeypatch) -> _Runner:
    r = _Runner()
    scheduler = DLQScheduler(pipeline_runner_factory=lambda: None)  # never started: no thread
    monkeypatch.setitem(periodic._running, DLQScheduler, scheduler)
    monkeypatch.setattr(dlq_scheduler_mod, "stage_execution", r.stage)
    monkeypatch.setattr(start_mod, "start_in_background", r.start)
    return r


def _schedule(client, pipeline: str = "p", **body: Any) -> Dict[str, Any]:
    response = client.post(
        "/dlq/schedule", json={"pipeline_name": pipeline, "job_payload": {"x": 1}, **body}
    )
    assert response.status_code == 201, response.text
    return response.json()


def _row(db: Session, job_id: int) -> DLQJob:
    db.expire_all()
    return db.query(DLQJob).filter(DLQJob.id == job_id).one()


# ----- scheduling -------------------------------------------------------------------


def test_schedule_stores_a_pending_job(client, db):
    before = _now()
    body = _schedule(client, delay_minutes=30, job_payload={"customer": 42})

    assert body["status"] == "pending"
    assert body["pipeline_name"] == "p"
    assert body["job_payload"] == {"customer": 42}
    assert body["delay_minutes"] == 30
    assert body["retry_count"] == 0 and body["max_retries"] == DLQ_MAX_RETRIES
    scheduled = datetime.fromisoformat(body["scheduled_at"])
    assert before + timedelta(minutes=30) <= scheduled <= _now() + timedelta(minutes=30)

    row = _row(db, body["id"])
    assert row.status == "pending" and row.job_payload == {"customer": 42}


def test_schedule_keeps_the_limits_and_the_reason(client, runner):
    plain = _schedule(client, "q")
    assert [plain[k] for k in CONTROLS] == [None, None, None]

    job = _schedule(client, rate_limit=0, record_rate_limit=90.5, reason="  after the outage ")

    wanted = {"rate_limit": 0, "record_rate_limit": 90.5, "reason": "after the outage"}
    assert {k: job[k] for k in CONTROLS} == wanted
    assert {k: client.get(f"/dlq/jobs/{job['id']}").json()[k] for k in CONTROLS} == wanted
    assert client.post(f"/dlq/jobs/{job['id']}/dispatch").status_code == 200
    assert runner.controls == wanted


@pytest.mark.parametrize(
    "bad",
    [
        {"rate_limit": -1},
        {"record_rate_limit": -1},
        {"rate_limit": "60"},
        {"record_rate_limit": True},
        {"reason": "x" * 501},
    ],
)
def test_schedule_refuses_a_bad_limit_or_reason(client, db, bad):
    body = {"pipeline_name": "p", "job_payload": {}, **bad}
    assert client.post("/dlq/schedule", json=body).status_code == 422
    assert db.query(DLQJob).count() == 0


def test_schedule_uses_the_default_delay(client):
    before = _now()
    body = _schedule(client)
    assert body["delay_minutes"] == DLQ_DEFAULT_DELAY_MINUTES
    scheduled = datetime.fromisoformat(body["scheduled_at"])
    assert scheduled >= before + timedelta(minutes=DLQ_DEFAULT_DELAY_MINUTES)


def test_schedule_with_a_negative_delay_is_due_at_once(client):
    """A delay in the past is accepted and the job is simply due immediately."""
    body = _schedule(client, delay_minutes=-10)
    assert datetime.fromisoformat(body["scheduled_at"]) < _now()


@pytest.mark.parametrize(
    "payload",
    [
        {"job_payload": {"x": 1}},  # no pipeline_name
        {"pipeline_name": "p"},  # no job_payload
        {"pipeline_name": "p", "job_payload": [1, 2]},  # payload must be an object
        {"pipeline_name": "p", "job_payload": {}, "delay_minutes": "soon"},
    ],
)
def test_schedule_rejects_an_invalid_request(client, db, payload):
    assert client.post("/dlq/schedule", json=payload).status_code == 422
    assert db.query(DLQJob).count() == 0


def test_schedule_with_a_misspelt_field_is_422_and_stores_nothing(client, db):
    # `scheduled_at` is not a field (the delay is `delay_minutes`): it used to be dropped
    # and the job ran at the default delay.
    response = client.post(
        "/dlq/schedule",
        json={"pipeline_name": "p", "job_payload": {}, "scheduled_at": "2030-01-01T00:00:00"},
    )
    assert response.status_code == 422, response.text
    (error,) = response.json()["detail"]
    assert (error["type"], error["loc"]) == ("extra_forbidden", ["body", "scheduled_at"])
    assert db.query(DLQJob).count() == 0


def test_schedule_rejects_params_the_pipeline_would_refuse(client, db, logs):
    # They were accepted, failed at dispatch and were retried until archived.
    from reflowfy.core.registry import pipeline_registry

    pipeline_registry._pipelines["typed_p"] = SimpleNamespace(
        name="typed_p",
        apply_defaults=lambda params: params,
        validate_parameters=lambda p: ["Parameter 'jobs' must be integer, got str"],
    )
    try:
        response = client.post(
            "/dlq/schedule", json={"pipeline_name": "typed_p", "job_payload": {"jobs": "abc"}}
        )
    finally:
        pipeline_registry._pipelines.pop("typed_p", None)
    assert response.status_code == 422
    assert response.json()["detail"] == (
        "Invalid parameters: Parameter 'jobs' must be integer, got str"
    )
    assert db.query(DLQJob).count() == 0
    (rec,) = logs.events("dlq_schedule_rejected")
    assert rec.reason == "invalid_parameters"


def test_schedule_rejects_an_unknown_pipeline(client):
    response = client.post(
        "/dlq/schedule",
        json={"pipeline_name": "no_such_pipeline_anywhere", "job_payload": {}},
    )
    assert response.status_code == 404


# ----- listing and reading ----------------------------------------------------------


def _seed(db: Session) -> None:
    base = _now()
    rows = [
        ("a", "pending"),
        ("a", "pending"),
        ("a", "completed"),
        ("b", "pending"),
        ("b", "cancelled"),
    ]
    for i, (pipeline, status) in enumerate(rows):
        db.add(
            DLQJob(
                job_payload={"i": i},
                pipeline_name=pipeline,
                scheduled_at=base,
                delay_minutes=1,
                status=status,
                created_at=base + timedelta(seconds=i),
            )
        )
    db.commit()


def test_list_all_newest_first(client, db):
    _seed(db)
    body = client.get("/dlq/jobs").json()
    assert body["total"] == 5
    assert [j["job_payload"]["i"] for j in body["jobs"]] == [4, 3, 2, 1, 0]


def test_list_filters(client, db):
    _seed(db)
    a = client.get("/dlq/jobs", params={"pipeline_name": "a"}).json()
    assert a["total"] == 3 and {j["pipeline_name"] for j in a["jobs"]} == {"a"}

    pending = client.get("/dlq/jobs", params={"status_filter": "pending"}).json()
    assert pending["total"] == 3 and {j["status"] for j in pending["jobs"]} == {"pending"}

    both = client.get("/dlq/jobs", params={"pipeline_name": "a", "status_filter": "pending"}).json()
    assert both["total"] == 2


def test_list_pagination(client, db):
    _seed(db)
    page = client.get("/dlq/jobs", params={"limit": 2, "offset": 1}).json()
    assert page["total"] == 5  # the total ignores the page
    assert [j["job_payload"]["i"] for j in page["jobs"]] == [3, 2]

    past_end = client.get("/dlq/jobs", params={"offset": 10}).json()
    assert past_end == {"jobs": [], "total": 5}


@pytest.mark.parametrize("path", ["/dlq/jobs", "/archive/jobs"])
def test_compact_counts_the_pushed_records_and_the_route_of_one_run_has_them(client, db, path):
    records = [{"id": n, "token": "s3cret"} for n in range(3)]
    pushed = {"region": "eu", "password": "pw", "records": records}
    for job_id, payload in enumerate([pushed, {"records": "a word"}, {"ids": [1, 2]}], start=1):
        row = dict(id=job_id, job_payload=payload, pipeline_name="p", delay_minutes=0)
        db.add(DLQJob(**row, scheduled_at=_now()))
        db.add(DLQJobArchive(**row, retry_count=5, max_retries=5, created_at=_now()))
    db.commit()

    def payloads(**params: Any) -> Dict[int, Any]:
        jobs = client.get(path, params=params).json()["jobs"]
        return {job["id"]: job["job_payload"] for job in jobs}

    masked = {
        "region": "eu",
        "password": "***",
        "records": [{**r, "token": "***"} for r in records],
    }
    whole = {1: masked, 2: {"records": "a word"}, 3: {"ids": [1, 2]}}
    # Who does not ask for it gets what they always got.
    assert payloads() == payloads(compact="false") == whole
    assert payloads(compact="true") == {**whole, 1: {**masked, "records": {"count": 3}}}
    assert client.get(f"{path}/1", params={"compact": "true"}).json()["job_payload"] == masked


def test_get_one(client):
    created = _schedule(client, pipeline="q")
    body = client.get(f"/dlq/jobs/{created['id']}").json()
    assert body["id"] == created["id"] and body["pipeline_name"] == "q"


def test_get_unknown_is_404(client):
    response = client.get("/dlq/jobs/999")
    assert response.status_code == 404
    assert "999" in response.json()["detail"]


# ----- cancelling -------------------------------------------------------------------


def test_cancel_a_pending_job_then_again(client, db):
    job_id = _schedule(client)["id"]

    first = client.delete(f"/dlq/jobs/{job_id}")
    assert first.status_code == 200
    assert _row(db, job_id).status == "cancelled"

    again = client.delete(f"/dlq/jobs/{job_id}")
    assert again.status_code == 400  # not pending any more
    assert "cancelled" in again.json()["detail"]


def test_cancel_unknown_is_404(client):
    assert client.delete("/dlq/jobs/999").status_code == 404


# ----- dispatching ------------------------------------------------------------------


def test_dispatch_needs_the_scheduler(client):
    assert client.post("/dlq/jobs/1/dispatch").status_code == 503
    assert client.post("/dlq/pipelines/p/dispatch").status_code == 503


def test_dispatch_one_runs_the_pipeline_with_its_payload(client, db, runner):
    job_id = _schedule(client, pipeline="p", job_payload={"customer": 7})["id"]

    response = client.post(f"/dlq/jobs/{job_id}/dispatch")

    assert response.status_code == 200
    body = response.json()
    assert body["dispatched_count"] == 1 and body["execution_id"].startswith("dlq-")
    assert body["execution_ids"] == [body["execution_id"]]  # as the pipeline route answers
    assert len(runner.calls) == 1
    call = runner.calls[0]
    assert call["pipeline_name"] == "p" and call["execution_id"] == body["execution_id"]
    assert call["params"]["customer"] == 7  # the payload IS the runtime params
    assert call["params"]["_dlq_source"] is True and call["params"]["_dlq_job_ids"] == [job_id]

    row = _row(db, job_id)
    assert row.status == "completed" and row.execution_id == body["execution_id"]
    assert row.processed_at is not None


def test_dispatch_a_job_that_is_not_pending_is_400(client, runner):
    job_id = _schedule(client)["id"]
    client.delete(f"/dlq/jobs/{job_id}")

    response = client.post(f"/dlq/jobs/{job_id}/dispatch")

    assert response.status_code == 400
    assert "not pending" in response.json()["detail"]
    assert runner.calls == []


def test_dispatch_failure_is_500_and_schedules_a_retry(client, db, runner):
    runner.fail = True
    job_id = _schedule(client)["id"]

    response = client.post(f"/dlq/jobs/{job_id}/dispatch")

    assert response.status_code == 500
    assert "source unreachable" in response.json()["detail"]
    row = _row(db, job_id)
    assert row.retry_count == 1 and row.error_message == "source unreachable"
    assert row.status == "pending"  # rescheduled with backoff, not lost


@pytest.mark.parametrize("whole_pipeline", [False, True])
def test_a_failed_dispatch_answers_without_the_passwords_its_error_quotes(
    client, runner, logs, monkeypatch, whole_pipeline
):
    """The 500 of both dispatch routes held the error's text as it was raised."""

    def broken(*_: Any, **__: Any) -> None:
        raise RuntimeError("cannot connect to postgresql://app:hunter2@db:5432/x")

    monkeypatch.setattr(dlq_scheduler_mod, "stage_execution", broken)
    job_id = _schedule(client)["id"]

    path = "/dlq/pipelines/p/dispatch" if whole_pipeline else f"/dlq/jobs/{job_id}/dispatch"
    response = client.post(path)

    assert response.status_code == 500
    assert response.json()["detail"].startswith("Failed to dispatch job")
    assert "hunter2" not in response.text and "app:***@db" in response.text
    (line,) = [r for r in logs.events("dlq_dispatch_error") if r.name == dlq_routes.logger.name]
    assert "hunter2" not in line.getMessage()


def test_dispatch_unknown_job_is_404(client, runner):
    assert client.post("/dlq/jobs/999/dispatch").status_code == 404


def test_dispatch_unknown_job_is_not_a_success(client, runner):
    """What the bug above does today: an error, and nothing ran."""
    response = client.post("/dlq/jobs/999/dispatch")
    assert response.status_code >= 400
    assert "not found" in response.json()["detail"]
    assert runner.calls == []


def test_dispatch_all_pending_for_a_pipeline(client, db, runner):
    ids = [_schedule(client, pipeline="p", job_payload={"n": n})["id"] for n in range(3)]
    other = _schedule(client, pipeline="other")["id"]
    client.delete(f"/dlq/jobs/{ids[2]}")  # cancelled: not dispatched

    response = client.post("/dlq/pipelines/p/dispatch")

    assert response.status_code == 200
    body = response.json()
    assert body["dispatched_count"] == 2 and body["execution_id"].startswith("dlq-")
    # Different params: one execution each, each run with its own params.
    assert len(runner.calls) == 2 and body["execution_ids"][0] == body["execution_id"]
    assert sorted(c["params"]["n"] for c in runner.calls) == [0, 1]
    assert sorted(i for c in runner.calls for i in c["params"]["_dlq_job_ids"]) == sorted(ids[:2])
    assert [_row(db, i).status for i in ids] == ["completed", "completed", "cancelled"]
    assert _row(db, other).status == "pending"


def test_dispatch_all_with_nothing_pending(client, runner):
    response = client.post("/dlq/pipelines/empty/dispatch")
    assert response.status_code == 200
    assert response.json()["dispatched_count"] == 0
    assert response.json()["execution_id"] is None
    assert runner.calls == []


def test_dispatch_all_that_cannot_start_is_400_with_the_reason(client, db, runner, monkeypatch):
    """It was a 500, which the API reports as "The manager is unavailable"."""
    job_id = _schedule(client, pipeline="p")["id"]

    def refuse(*_: Any, **__: Any) -> None:
        raise PipelineNotFoundError("Pipeline 'p' not found in registry")

    monkeypatch.setattr(dlq_scheduler_mod, "stage_execution", refuse)

    response = client.post("/dlq/pipelines/p/dispatch")

    assert response.status_code == 400 and "'p'" in response.json()["detail"]
    assert _row(db, job_id).status == "pending"


@pytest.mark.parametrize("minutes", [-(2**31), 2147483648, 10**30])
def test_a_delay_no_run_can_have_is_422(client, minutes):
    body = {"pipeline_name": "p", "job_payload": {}, "delay_minutes": minutes}
    assert client.post("/dlq/schedule", json=body).status_code == 422


def test_dispatch_all_failure_is_500_and_retries_each_job(client, db, runner):
    runner.fail = True
    ids = [_schedule(client, pipeline="p")["id"] for _ in range(2)]

    response = client.post("/dlq/pipelines/p/dispatch")

    assert response.status_code == 500
    assert [_row(db, i).retry_count for i in ids] == [1, 1]


# ----- logging ----------------------------------------------------------------------


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def events(self, name: str) -> List[logging.LogRecord]:
        return [r for r in self.records if getattr(r, "event", None) == name]


@pytest.fixture
def logs():
    """Collect the routes' and the scheduler's records (the 'reflowfy' logger may not propagate)."""
    handler = _Records()
    targets = [dlq_routes.logger, logging.getLogger("reflowfy.reflow_manager.dlq_scheduler")]
    old = [t.level for t in targets]
    for t in targets:
        t.addHandler(handler)
        t.setLevel(logging.DEBUG)
    yield handler
    for t, level in zip(targets, old):
        t.removeHandler(handler)
        t.setLevel(level)


def test_schedule_is_logged_with_a_count_and_never_the_payload(client, logs):
    job = _schedule(client, delay_minutes=30, job_payload={"password": "hunter2", "n": 1})

    (rec,) = logs.events("dlq_scheduled")
    assert rec.dlq_job_id == job["id"] and rec.pipeline_name == "p"
    assert rec.delay_minutes == 30 and rec.param_count == 2
    assert all("hunter2" not in r.getMessage() for r in logs.records)
    assert all("hunter2" not in str(r.__dict__) for r in logs.records)


def test_schedule_logs_the_limits_and_only_that_there_is_a_reason(client, logs):
    _schedule(client, rate_limit=5, record_rate_limit=60, reason="for Dana")
    _schedule(client)

    with_reason, without = logs.events("dlq_scheduled")
    assert (with_reason.rate_limit, with_reason.record_rate_limit) == (5, 60)
    assert (with_reason.has_reason, without.has_reason) == (True, False)
    assert "Dana" not in str([r.__dict__ for r in logs.records])


class _SentParams(RuntimeParams, total=False):
    sent: Annotated[NotRequired[int], Param("Rows sent", default=0)]


class _TypedDLQPipeline(AbstractPipeline[_SentParams]):
    name = "dlq_routes_typed"

    def define_source(self, runtime_params: Any) -> Any:
        return []

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return None


def test_an_undeclared_key_is_warned_about_in_the_answer_and_the_log(client, logs):
    # The run comes later: a typo it would ignore used to be said nowhere.
    body = {"sent": 1, "sentt": 2}
    job = _schedule(client, _TypedDLQPipeline.name, job_payload=body)

    assert job["warnings"] == [
        "parameters ignored, not declared by dlq_routes_typed: 'sentt' (did you mean "
        "'sent'?); it declares sent"
    ]
    (rec,) = logs.events("dlq_undeclared_params")
    assert rec.dlq_job_id == job["id"] and rec.pipeline_name == _TypedDLQPipeline.name
    assert client.get(f"/dlq/jobs/{job['id']}").json()["warnings"] is None  # the answer only
    assert _schedule(client, _TypedDLQPipeline.name, job_payload={"sent": 1})["warnings"] is None


def test_rejected_schedule_is_logged(client, logs):
    client.post("/dlq/schedule", json={"pipeline_name": "nope", "job_payload": {}})

    (rec,) = logs.events("dlq_schedule_rejected")
    assert rec.pipeline_name == "nope" and rec.reason == "pipeline_not_found"


def test_cancel_and_a_refused_cancel_are_logged(client, logs):
    job_id = _schedule(client)["id"]
    client.delete(f"/dlq/jobs/{job_id}")
    client.delete(f"/dlq/jobs/{job_id}")

    (done,) = logs.events("dlq_cancelled")
    (refused,) = logs.events("dlq_cancel_rejected")
    assert done.dlq_job_id == refused.dlq_job_id == job_id
    assert refused.state == "cancelled"


def test_manual_dispatch_of_one_job_is_logged(client, runner, logs):
    job_id = _schedule(client)["id"]
    body = client.post(f"/dlq/jobs/{job_id}/dispatch").json()

    assert logs.events("dlq_dispatch_requested")[0].trigger == "manual"
    (rec,) = logs.events("dlq_dispatched")
    assert rec.trigger == "manual" and rec.dlq_job_id == job_id
    assert rec.execution_id == body["execution_id"] and rec.jobs_due == 1


def test_manual_dispatch_failure_logs_the_cause_and_the_retry(client, runner, logs):
    runner.fail = True
    job_id = _schedule(client)["id"]
    client.post(f"/dlq/jobs/{job_id}/dispatch")

    causes = logs.events("dlq_dispatch_error")
    assert {r.trigger for r in causes} == {"manual"} and len(causes) == 2  # scheduler + route
    assert any(r.exc_info for r in causes)
    assert any("source unreachable" in r.getMessage() for r in causes)
    (retry,) = logs.events("dlq_rescheduled")
    assert retry.dlq_job_id == job_id and retry.retry_count == 1


def test_refused_dispatch_is_logged(client, runner, logs):
    job_id = _schedule(client)["id"]
    client.delete(f"/dlq/jobs/{job_id}")
    client.post(f"/dlq/jobs/{job_id}/dispatch")

    (rec,) = logs.events("dlq_dispatch_rejected")
    assert rec.dlq_job_id == job_id


def test_pipeline_dispatch_logs_one_line_per_execution_and_the_empty_case(client, runner, logs):
    _schedule(client, pipeline="a", job_payload={"k": 1})
    _schedule(client, pipeline="a", job_payload={"k": 2})
    client.post("/dlq/pipelines/a/dispatch")
    client.post("/dlq/pipelines/b/dispatch")

    dispatched = logs.events("dlq_dispatched")
    assert len(dispatched) == 2 and {r.jobs_due for r in dispatched} == {1}
    assert all(r.trigger == "manual" and r.pipeline_name == "a" for r in dispatched)
    (empty,) = logs.events("dlq_dispatch_empty")
    assert empty.pipeline_name == "b"


def test_pipeline_dispatch_failure_is_logged(client, runner, logs):
    runner.fail = True
    _schedule(client, pipeline="a")
    client.post("/dlq/pipelines/a/dispatch")

    assert {r.event for r in logs.records if hasattr(r, "event")} >= {"dlq_dispatch_error"}
    assert all(r.trigger == "manual" for r in logs.events("dlq_dispatch_error"))


@pytest.mark.parametrize("params", [{"limit": -1}, {"limit": 0}, {"offset": -1}])
def test_dlq_paging_out_of_range_is_a_422_not_a_500(client, params):
    """A negative LIMIT/OFFSET used to reach Postgres and answer 500."""
    response = client.get("/dlq/jobs", params=params)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", next(iter(params))]
