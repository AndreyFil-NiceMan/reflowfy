"""start_pipeline end to end: the worker saves the requests with the job, the manager's
poller starts them. A real (SQLite) database on both sides."""

import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional

import pytest
from opentelemetry import baggage, trace
from opentelemetry import context as otel_context
from opentelemetry.sdk.trace import TracerProvider
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

import reflowfy.reflow_manager.start as start_mod
import reflowfy.reflow_manager.start_poller as poller_mod
from reflowfy.reflow_manager import periodic
from reflowfy.core.exceptions import SkipJob
from reflowfy.core.pipeline_starts import start_pipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.start_buffer import StartRequest
from reflowfy.observability import metrics
from reflowfy.reflow_manager.pipeline_runner import _execution_depth
from reflowfy.core import spans
from reflowfy.store.models import Base, Execution, Job, PipelineStart
from reflowfy.transformations.base import BaseTransformation
from reflowfy.worker.executor import WorkerExecutor
from test_pipeline_starts import PLAIN, PUSH  # type: ignore[import-not-found]

pytestmark = pytest.mark.real_claim

PIPE = "starts_parent_pipeline"


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


@pytest.fixture
def db_file(tmp_path: Any) -> str:
    return f"{tmp_path}/starts.db"


@pytest.fixture
def db(db_file: str) -> Any:
    engine = create_engine(f"sqlite:///{db_file}", connect_args={"timeout": 30})
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    session.add(
        Execution(
            execution_id="e", pipeline_name=PIPE, state="running", total_jobs=1, plan_complete=True
        )
    )
    session.add(
        Job(job_id="j", execution_id="e", job_payload={}, batch_number=1, state="dispatched")
    )
    session.commit()
    yield session
    session.close()
    engine.dispose()


class _Destination:
    def __init__(self, error: Optional[BaseException] = None) -> None:
        self.error = error
        self.sent: List[Any] = []

    async def health_check(self) -> bool:
        return True

    async def send_with_retry(self, records: List[Any], params: Any) -> None:
        if self.error is not None:
            raise self.error
        self.sent.extend(records)

    async def close(self) -> None:
        pass


class _Starts(BaseTransformation):
    """Asks for the children given, then passes the records on (or drops the job)."""

    name = "asks_for_children"

    def __init__(self, ask: Callable[[List[Any]], None]) -> None:
        super().__init__()
        self.ask = ask

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        self.ask(records)
        return records


def _register(
    monkeypatch: pytest.MonkeyPatch,
    ask: Callable[[List[Any]], None],
    destination: _Destination,
    on_destination: Optional[Callable[[], None]] = None,
) -> None:
    def define_destination(records: Any, params: Any) -> Any:
        if on_destination is not None:
            on_destination()
        return destination

    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [_Starts(ask)],
        define_destination=define_destination,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )


def _payload(depth: int = 0) -> Dict[str, Any]:
    metadata: Dict[str, Any] = {"runtime_params": {}}
    if depth:
        metadata["pipeline_depth"] = depth
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": "j",
        "pipeline_name": PIPE,
        "source": {"type": "StaticSource", "config": {"records": [{"id": 1}, {"id": 2}]}},
        "metadata": metadata,
    }


async def _run(db_file: str, payload: Dict[str, Any]) -> bool:
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        return await executor.execute_job(payload)
    finally:
        await executor.close()


def _starts(db: Session) -> List[PipelineStart]:
    db.expire_all()
    return db.query(PipelineStart).order_by(PipelineStart.pipeline_name).all()


def _job(db: Session) -> Job:
    db.expire_all()
    return db.query(Job).filter(Job.job_id == "j").one()


def _metric(target: str, status: str) -> float:
    return metrics.pipeline_starts_total.labels(
        pipeline=PIPE, target=target, status=status
    )._value.get()


def _ask_both(records: List[Any]) -> None:
    start_pipeline(PUSH, records=[r["id"] for r in records], params={"region": "eu"})
    start_pipeline(PUSH, records=[3], params={"region": "eu"})
    start_pipeline(PLAIN, params={"region": "us"}, rate_limit=30)


# ----- the worker -----------------------------------------------------------------------


async def test_an_untraced_start_does_not_name_the_managers_new_column(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A worker upgraded before the manager must still save its job."""
    db.execute(text("ALTER TABLE pipeline_starts DROP COLUMN traceparent"))
    db.commit()
    _register(monkeypatch, _ask_both, _Destination())
    assert await _run(db_file, _payload())
    assert _job(db).state == "completed"
    assert db.execute(text("SELECT count(*) FROM pipeline_starts")).scalar() == 2


async def test_a_start_keeps_the_span_of_the_job_that_asked(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    tracer = TracerProvider().get_tracer("t")
    monkeypatch.setattr(spans, "_tracer", lambda: tracer)
    seen: List[Any] = []

    def ask(records: List[Any]) -> None:
        start_pipeline(PLAIN, params={"region": "us"})
        seen.append(trace.get_current_span().get_span_context())

    _register(monkeypatch, ask, _Destination())
    # Baggage travels in a header of its own, which the row has no column for.
    token = otel_context.attach(baggage.set_baggage("tenant", "a"))
    try:
        assert await _run(db_file, _payload())
    finally:
        otel_context.detach(token)
    [row] = _starts(db)
    assert row.traceparent is not None
    assert row.traceparent.split("-")[1] == format(seen[0].trace_id, "032x")


async def test_a_completed_job_saves_its_starts_with_the_job(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch, caplog: Any
) -> None:
    caplog.set_level("INFO", logger="reflowfy")
    _register(monkeypatch, _ask_both, _Destination())
    before = _metric(PUSH, "requested")

    assert await _run(db_file, _payload(depth=2)) is True

    job = _job(db)
    assert job.state == "completed"
    assert job.stats["started_pipelines"] == {
        PLAIN: {"runs": 1, "records": 0},
        PUSH: {"runs": 1, "records": 3},
    }
    rows = _starts(db)
    assert [(r.pipeline_name, r.records, r.params, r.rate_limit) for r in rows] == [
        (PLAIN, None, {"region": "us"}, 30),
        (PUSH, [1, 2, 3], {"region": "eu"}, None),
    ]
    assert {r.status for r in rows} == {"pending"}
    assert {r.depth for r in rows} == {3}
    assert {(r.parent_execution_id, r.parent_job_id) for r in rows} == {("e", "j")}
    push_row = rows[1]
    assert push_row.execution_id == poller_mod_child_id(
        "j", StartRequest(PUSH, records=[1, 2, 3], params={"region": "eu"})
    )
    assert push_row.to_dict()["records"] == 3  # a count, never the records
    assert _metric(PUSH, "requested") == before + 1
    assert (
        "Asked to start starts_plain_target (1 run(s), 0 records), "
        "starts_push_target (1 run(s), 3 records)"
    ) in caplog.text


def poller_mod_child_id(job_id: str, request: StartRequest) -> str:
    from reflowfy.core.pipeline_starts import child_execution_id

    return child_execution_id(job_id, request)


async def test_a_job_run_again_does_not_save_its_starts_twice(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _register(monkeypatch, _ask_both, _Destination())
    assert await _run(db_file, _payload()) is True
    db.query(Job).update({"state": "dispatched"})
    db.commit()

    assert await _run(db_file, _payload()) is True

    assert len(_starts(db)) == 2


async def test_a_failed_job_starts_nothing(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch, caplog: Any
) -> None:
    caplog.set_level("INFO", logger="reflowfy")
    _register(monkeypatch, _ask_both, _Destination(error=KeyError("boom")))
    before = _metric(PUSH, "dropped")

    assert await _run(db_file, _payload()) is False

    assert _job(db).state == "failed"
    assert _starts(db) == []
    assert "started_pipelines" not in (_job(db).stats or {})
    assert _metric(PUSH, "dropped") == before + 1
    assert "the job failed" in caplog.text


async def test_a_dropped_job_starts_nothing(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch, caplog: Any
) -> None:
    caplog.set_level("INFO", logger="reflowfy")

    def drop() -> None:
        raise SkipJob("nothing to do")

    # The transformation's requests stand; the drop comes after it, in define_destination.
    _register(monkeypatch, _ask_both, _Destination(), on_destination=drop)

    assert await _run(db_file, _payload()) is True

    assert _job(db).state == "completed"
    assert _starts(db) == []
    assert "the job was dropped" in caplog.text


async def test_a_step_that_drops_the_job_leaves_no_request_of_its_own(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def ask_then_drop(records: List[Any]) -> None:
        _ask_both(records)
        raise SkipJob("nothing to do")

    _register(monkeypatch, ask_then_drop, _Destination())

    assert await _run(db_file, _payload()) is True
    assert _starts(db) == []


async def test_a_job_past_the_depth_limit_fails_at_the_call(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PIPELINE_START_MAX_DEPTH", "3")
    _register(monkeypatch, _ask_both, _Destination())

    assert await _run(db_file, _payload(depth=3)) is False

    job = _job(db)
    assert job.state == "failed"
    assert "PIPELINE_START_MAX_DEPTH" in (job.error_message or "")
    assert _starts(db) == []


async def test_starts_asked_in_define_destination_are_kept_once(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _register(
        monkeypatch,
        lambda records: None,
        _Destination(),
        on_destination=lambda: start_pipeline(PLAIN, params={"region": "eu"}),
    )

    assert await _run(db_file, _payload()) is True

    assert [r.pipeline_name for r in _starts(db)] == [PLAIN]


# ----- the poller -----------------------------------------------------------------------


@pytest.fixture
def poller(db_file: str, monkeypatch: pytest.MonkeyPatch) -> Any:
    engine = create_engine(f"sqlite:///{db_file}", connect_args={"timeout": 30})
    monkeypatch.setattr(poller_mod, "SessionLocal", sessionmaker(bind=engine))
    started: List[Any] = []
    monkeypatch.setattr(
        start_mod,
        "start_in_background",
        lambda factory, execution_id, name, params, log=None: started.append(
            (execution_id, name, params)
        ),
    )
    task = poller_mod.PipelineStartPoller(lambda: None, interval=0.01)
    task.started = started  # type: ignore[attr-defined]
    yield task
    engine.dispose()


def _add_start(db: Session, execution_id: str, pipeline: str, **kwargs: Any) -> None:
    db.add(
        PipelineStart(
            execution_id=execution_id,
            parent_execution_id="e",
            parent_job_id="j",
            pipeline_name=pipeline,
            params=kwargs.pop("params", {"region": "eu"}),
            depth=kwargs.pop("depth", 1),
            status="pending",
            created_at=datetime.now(timezone.utc).replace(tzinfo=None),
            **kwargs,
        )
    )
    db.commit()


def test_the_poller_starts_each_pending_child_once(db: Session, poller: Any, caplog: Any) -> None:
    caplog.set_level("INFO", logger="reflowfy")
    _add_start(db, "child-push", PUSH, records=[1, 2], rate_limit=12.0, depth=2)
    _add_start(db, "child-plain", PLAIN)
    before = metrics.pipeline_starts_total.labels(
        pipeline=PIPE, target=PUSH, status="started"
    )._value.get()

    assert sorted(poller.poll()) == ["child-plain", "child-push"]

    assert sorted(poller.started) == [
        ("child-plain", PLAIN, {"region": "eu"}),
        ("child-push", PUSH, {"region": "eu", "records": [1, 2]}),
    ]
    db.expire_all()
    child = db.get(Execution, "child-push")
    assert child is not None
    assert (child.parent_execution_id, child.depth, child.rate_limit) == ("e", 2, 12.0)
    assert child.triggered_by == "pipeline_start"
    assert child.state == "pending"
    assert {r.status for r in _starts(db)} == {"started"}
    assert all(r.started_at is not None for r in _starts(db))
    assert (
        metrics.pipeline_starts_total.labels(
            pipeline=PIPE, target=PUSH, status="started"
        )._value.get()
        == before + 1
    )
    assert "Started child pipeline starts_push_target (2 records)" in caplog.text

    assert poller.poll() == []  # nothing pending any more
    assert len(poller.started) == 2


def test_a_password_cut_in_two_is_not_stored(
    db: Session, poller: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Cut to 2,000 characters first, the text ended before the "@" a password is known by.
    said = "x" * 1970 + " postgresql://app:hunter2" + "-long" * 20 + "@db/x"

    def refuse(*args: Any, **kwargs: Any) -> Any:
        raise ValueError(said)

    monkeypatch.setattr("reflowfy.reflow_manager.start_poller.stage_execution", refuse)
    _add_start(db, "child-long", PLAIN)

    assert poller.poll() == []

    error = _starts(db)[0].error or ""
    assert error.endswith("postgresql://app:***@db/x")


def test_a_child_that_cannot_start_is_marked_failed(db: Session, poller: Any, caplog: Any) -> None:
    _add_start(db, "child-bad", PLAIN, params={})  # region is required
    _add_start(db, "child-gone", "starts_no_such_pipeline")
    _add_start(db, "child-ok", PLAIN)

    assert poller.poll() == ["child-ok"]

    rows = {r.execution_id: r for r in _starts(db)}
    assert rows["child-bad"].status == "failed"
    assert "Invalid parameters" in (rows["child-bad"].error or "")
    assert rows["child-gone"].status == "failed"
    assert "not found" in (rows["child-gone"].error or "")
    assert rows["child-ok"].status == "started"
    db.expire_all()
    assert db.get(Execution, "child-bad") is None
    assert "not started" in caplog.text


def test_a_child_whose_execution_exists_is_not_started_again(db: Session, poller: Any) -> None:
    db.add(Execution(execution_id="child-x", pipeline_name=PLAIN, state="running"))
    db.commit()
    _add_start(db, "child-x", PLAIN)

    assert poller.poll() == []

    assert _starts(db)[0].status == "started"
    assert poller.started == []


def test_the_poller_rolls_back_a_poll_that_raises(
    db: Session, poller: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _add_start(db, "child-1", PLAIN)
    monkeypatch.setattr(poller_mod, "_parent_pipeline", lambda db, row: 1 / 0)

    with pytest.raises(ZeroDivisionError):
        poller.poll()

    assert _starts(db)[0].status == "pending"


def test_the_poller_ticks_and_has_an_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PIPELINE_START_POLL_SECONDS", "7")
    task = poller_mod.PipelineStartPoller(lambda: None)
    assert task.interval_seconds == 7.0
    polled: List[int] = []
    monkeypatch.setattr(task, "poll", lambda: polled.append(1) or [])
    task.tick()
    assert polled == [1]


def test_start_and_stop_the_poller(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(poller_mod.PipelineStartPoller, "_run_loop", lambda self: None)
    task = poller_mod.PipelineStartPoller(lambda: None)
    periodic.launch(task)
    assert periodic.running(poller_mod.PipelineStartPoller) is task
    periodic.stop_all()
    assert periodic.running(poller_mod.PipelineStartPoller) is None
    task.stop()  # a second stop is harmless


def test_child_params() -> None:
    row = PipelineStart(params={"a": 1}, records=None)
    assert poller_mod.child_params(row) == {"a": 1}
    row = PipelineStart(params=None, records=[1])
    assert poller_mod.child_params(row) == {"records": [1]}


# ----- the planner passes the depth on --------------------------------------------------


def test_execution_depth() -> None:
    manager = SimpleNamespace(get_execution=lambda eid: SimpleNamespace(depth=3))
    assert _execution_depth(manager, "e") == 3
    manager = SimpleNamespace(get_execution=lambda eid: None)
    assert _execution_depth(manager, "e") == 0

    def broken(eid: str) -> Any:
        raise RuntimeError("db down")

    assert _execution_depth(SimpleNamespace(get_execution=broken), "e") == 0


def test_depth_of_reads_the_job_metadata() -> None:
    from reflowfy.worker.executor import _depth_of

    assert _depth_of(None) == 0
    assert _depth_of({}) == 0
    assert _depth_of({"pipeline_depth": 4}) == 4


# ----- pipeline_destination through the worker ------------------------------------------


def _no_ask(records: List[Any]) -> None:
    return None


def _register_destination(monkeypatch: pytest.MonkeyPatch, produced: Any) -> None:
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [_Starts(_no_ask)],
        define_destination=lambda records, params: produced,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )


async def test_the_job_records_become_the_childs_pushed_input(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from reflowfy import pipeline_destination

    _register_destination(monkeypatch, pipeline_destination(PUSH, params={"region": "eu"}))

    assert await _run(db_file, _payload()) is True

    rows = _starts(db)
    assert [(r.pipeline_name, r.records, r.params) for r in rows] == [
        (PUSH, [{"id": 1}, {"id": 2}], {"region": "eu"})
    ]
    assert _job(db).stats["started_pipelines"] == {PUSH: {"runs": 1, "records": 2}}


async def test_a_bare_push_pipeline_class_through_the_worker(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from test_pipeline_destination import _NoParamsTarget  # type: ignore[import-not-found]

    _register_destination(monkeypatch, _NoParamsTarget)

    assert await _run(db_file, _payload()) is True

    assert [(r.pipeline_name, r.records) for r in _starts(db)] == [
        (_NoParamsTarget.name, [{"id": 1}, {"id": 2}])
    ]


async def test_beside_a_failing_optional_destination_the_start_commits(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from reflowfy import fan_out, pipeline_destination
    from reflowfy.core.exceptions import DestinationError
    from reflowfy.destinations.base import BaseDestination, RetryConfig

    class _Down(BaseDestination):
        def __init__(self) -> None:
            super().__init__({"down": True}, RetryConfig(max_attempts=1))

        async def send(self, records: List[Any], metadata: Any = None) -> None:
            raise DestinationError("down", "unreachable")

        async def health_check(self) -> bool:
            return True

    down = _Down()
    _register_destination(
        monkeypatch,
        fan_out(pipeline_destination(PUSH, params={"region": "eu"}), down, optional=[down]),
    )

    assert await _run(db_file, _payload()) is True

    job = _job(db)
    assert job.state == "completed"
    assert job.stats["destinations_failed_optional"]
    assert [r.records for r in _starts(db)] == [[{"id": 1}, {"id": 2}]]


async def test_records_routed_per_record_become_one_run_per_target_and_params(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from reflowfy import pipeline_destination
    from reflowfy.destinations.decorators import destination

    @destination(per_record=True)
    def by_parity(record: Any, params: Any) -> Any:
        region = "even" if record["id"] % 2 == 0 else "odd"
        return pipeline_destination(PUSH, params={"region": region})

    _register_destination(monkeypatch, by_parity)

    assert await _run(db_file, _payload()) is True

    rows = sorted(_starts(db), key=lambda r: r.params["region"])
    assert [(r.params, r.records) for r in rows] == [
        ({"region": "even"}, [{"id": 2}]),
        ({"region": "odd"}, [{"id": 1}]),
    ]


# ----- the request as it was made, and an outcome PostgreSQL refuses ------------------------


async def test_a_child_gets_the_records_as_they_were_when_it_was_asked_for(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def ask(records: List[Any]) -> None:
        start_pipeline(PUSH, records=records, params={"region": "eu"})
        records[0]["id"] = "changed later"

    _register(monkeypatch, ask, _Destination())
    assert await _run(db_file, _payload())
    [row] = _starts(db)
    assert row.records == [{"id": 1}, {"id": 2}]


@pytest.mark.parametrize("value", [float("nan"), float("inf")])
async def test_a_number_postgres_cannot_store_is_refused_at_the_call(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch, value: float
) -> None:
    destination = _Destination()
    _register(
        monkeypatch,
        lambda records: start_pipeline(
            PUSH, records=[{"v": 1}, {"v": value}], params={"region": "eu"}
        ),
        destination,
    )
    assert await _run(db_file, _payload()) is False
    job = _job(db)
    assert job.state == "failed" and "finite" in job.error_message
    assert destination.sent == [] and _starts(db) == []  # failed before anything was sent


@pytest.mark.parametrize("refuse_failure_too", [False, True])
async def test_a_job_whose_success_cannot_be_stored_is_failed_not_run_again(
    db: Session,
    db_file: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: Any,
    refuse_failure_too: bool,
) -> None:
    """It stayed `running`, was taken for a dead worker's and sent its records three times."""
    write = WorkerExecutor._write_job_row

    async def refused(self: Any, execution_id: str, job_id: str, stats: Any, *a: Any, **k: Any):
        if stats.success or refuse_failure_too:
            raise ValueError("invalid input syntax for type json")
        return await write(self, execution_id, job_id, stats, *a, **k)

    monkeypatch.setattr(WorkerExecutor, "_write_job_row", refused)
    monkeypatch.setattr(WorkerExecutor, "_save_retry_delays", ())
    destination = _Destination()
    _register(monkeypatch, _ask_both, destination)

    assert await _run(db_file, _payload()) is False

    job = _job(db)
    assert len(destination.sent) == 2 and _starts(db) == []
    if refuse_failure_too:
        assert job.state == "running"
        assert any(getattr(r, "event", "") == "job_outcome_not_saved" for r in caplog.records)
    else:
        assert job.state == "failed"
        assert "its outcome could not be saved: invalid input syntax" in job.error_message


@pytest.mark.parametrize("to_a_pipeline", [False, True])
async def test_a_retry_after_a_refused_success_sends_only_what_went_nowhere(
    db: Session, db_file: str, monkeypatch: pytest.MonkeyPatch, to_a_pipeline: bool
) -> None:
    """What was sent is not sent again, but the child runs, refused with the outcome, start:
    for a ``pipeline_destination`` they are the only delivery there is."""
    from reflowfy import pipeline_destination
    from reflowfy.core.delivery import report_sent

    class Reporting(_Destination):
        async def send_with_retry(self, records: List[Any], params: Any) -> None:
            await super().send_with_retry(records, params)
            await report_sent(self, records, params)

    sent = Reporting()
    if to_a_pipeline:
        _register_destination(monkeypatch, pipeline_destination(PUSH, params={"region": "eu"}))
    else:
        _register(monkeypatch, _ask_both, sent)
    insert = WorkerExecutor._insert_pipeline_starts

    async def refused(*args: Any, **kwargs: Any) -> None:
        raise ValueError("column does not exist")

    monkeypatch.setattr(WorkerExecutor, "_save_retry_delays", ())
    monkeypatch.setattr(WorkerExecutor, "_insert_pipeline_starts", refused)
    payload = {**_payload(), "dedup_check": True}
    assert await _run(db_file, payload) is False
    job = _job(db)
    assert job.state == "failed" and _starts(db) == []

    job.state = "pending"  # as /retry-failed does
    db.commit()
    monkeypatch.setattr(WorkerExecutor, "_insert_pipeline_starts", staticmethod(insert))
    assert await _run(db_file, payload) is True

    assert _job(db).state == "completed"
    assert len(sent.sent) == (0 if to_a_pipeline else 2)
    started = {row.pipeline_name: row.records for row in _starts(db)}
    if to_a_pipeline:
        assert started == {PUSH: [{"id": 1}, {"id": 2}]}
    else:
        assert started == {PUSH: [1, 2, 3], PLAIN: None}
