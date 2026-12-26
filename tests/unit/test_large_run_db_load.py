"""What the manager costs the database on a large run (a 200k-record push).

A PushPipeline run holds every pushed record in ``executions.runtime_params``. The
manager read that row about once a second (planner and drive loop state checks, the
count sync), so Postgres served and the manager decoded the whole push each time; it
rewrote every saved job once more to add ``total_batches``, and committed three
statements per job sent. ``scripts/bench_large_push.py`` measures all of it against a
real Postgres; these tests pin each fix.
"""

import asyncio
from typing import Any, Dict, List

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker

from manager_fakes import FakeDispatcher
import reflowfy.reflow_manager.drive_loop as loop_mod
from reflowfy import AbstractPipeline, PushPipeline, RuntimeParams, console_destination
from reflowfy.core import secrets as secrets_mod
from reflowfy.core.secrets import (
    SECRET_MARKER,
    SecretRef,
    _redact,
    encode_secret_refs,
    literal_secret_fields,
)
from reflowfy.core.serialization import to_json_safe
from reflowfy.reflow_manager import lifecycle
from reflowfy.reflow_manager.drive_loop import _with_total_batches
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.sources.static import StaticSource
from reflowfy.store.models import Base, Execution, Job

RECORDS = [{"id": i, "name": f"n{i}"} for i in range(50)]


@pytest.fixture
def engine():
    eng = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(eng)
    with sessionmaker(bind=eng)() as s:
        s.add(
            Execution(
                execution_id="e",
                pipeline_name="p",
                state="running",
                plan_complete=True,
                runtime_params={"records": RECORDS},
            )
        )
        s.commit()
    yield eng
    eng.dispose()


@pytest.fixture
def db(engine) -> Session:
    session = sessionmaker(bind=engine)()
    yield session
    session.close()


@pytest.fixture
def statements(engine) -> List[str]:
    seen: List[str] = []
    event.listen(engine, "before_cursor_execute", lambda c, cur, st, *a: seen.append(st))
    return seen


def _param_loads(statements: List[str]) -> int:
    return sum(1 for s in statements if s.startswith("SELECT") and "runtime_params" in s)


# ----- the execution row ----------------------------------------------------------


def test_state_checks_and_count_syncs_never_read_runtime_params(db, statements):
    manager = ExecutionManager(db)

    assert manager.get_state("e") == "running"
    assert manager.get_state("missing") is None
    assert manager.store_job_counts("e", {"completed": 3, "failed": 1, "dispatched": 2}) == (
        6,
        3,
        1,
    )
    manager.set_total_jobs("e", 10)
    assert manager.update_execution_state("e", "paused") is not None
    assert manager.get_execution("e") is not None

    assert statements and _param_loads(statements) == 0


def test_the_counts_land_on_the_row(db):
    ExecutionManager(db).store_job_counts(
        "e", {"completed": 3, "deduplicated": 2, "failed": 1, "running": 4}
    )
    ExecutionManager(db).set_total_jobs("e", 10)

    db.expire_all()
    row = db.query(Execution).one()
    assert (row.jobs_dispatched, row.jobs_completed, row.jobs_failed) == (10, 5, 1)
    assert (row.deduplicated_jobs, row.total_jobs) == (2, 10)


def test_runtime_params_still_load_when_read(db, statements):
    execution = ExecutionManager(db).get_execution("e")
    assert execution is not None
    assert _param_loads(statements) == 0

    assert execution.runtime_params == {"records": RECORDS}
    assert execution.to_dict()["runtime_params"] == {"records": RECORDS}
    assert _param_loads(statements) == 1


def test_a_reopened_execution_is_read_fresh(db):
    manager = ExecutionManager(db)
    assert manager.update_execution_state("e", "completed") is not None

    reopened = manager.reopen_execution("e")

    assert reopened is not None and reopened.state == "running"
    assert manager.reopen_execution("e") is None  # not terminal any more


def test_the_drive_loops_state_check_is_one_column(db, statements):
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), FakeDispatcher(db))

    assert runner._execution_state("e") == "running"
    assert statements[-1].startswith("SELECT executions.state")


# ----- sending: total_batches and grouped marks ----------------------------------


def _add_jobs(db: Session, batches: List[int]) -> List[str]:
    ids = [f"j{i}" for i in range(len(batches))]
    for job_id, batch in zip(ids, batches):
        db.add(
            Job(
                job_id=job_id,
                execution_id="e",
                job_payload={
                    "job_id": job_id,
                    "metadata": {"batch_number": batch, "total_batches": 0},
                },
                batch_number=batch,
                state="pending",
            )
        )
    db.commit()
    return ids


class _Dispatcher(FakeDispatcher):
    """Sends up to ``fail_after`` jobs, then raises (when set)."""

    def __init__(self, db: Session, fail_after: int = 10**9) -> None:
        super().__init__(db)
        self.fail_after = fail_after
        self.seen: List[Dict[str, Any]] = []

    async def dispatch_jobs_batch(
        self,
        jobs,
        pipeline_name,
        rate_limit=None,
        on_sent=None,
        should_stop=None,
        on_unsendable=None,
    ):
        for n, payload in enumerate(jobs):
            if n == self.fail_after:
                raise RuntimeError("broker gone")
            self.seen.append(payload)
            if on_sent:
                on_sent(payload)
        return len(jobs)

    async def close(self):
        pass


def _send(db: Session, dispatcher: _Dispatcher) -> int:
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), dispatcher)
    assert ExecutionManager(db).claim_driver("e", "me", lease_seconds=120)
    jobs = JobManager(db).get_pending_jobs("e", limit=100)
    sent: int = asyncio.run(runner._send_jobs("e", "p:e", None, "me", jobs))
    return sent


def _states(db: Session) -> Dict[str, str]:
    db.expire_all()
    return {j.job_id: j.state for j in db.query(Job).all()}


def test_each_message_carries_the_plans_batch_count_and_the_rows_stay_as_saved(db):
    _add_jobs(db, [1, 1, 2, 3])
    dispatcher = _Dispatcher(db)

    assert _send(db, dispatcher) == 4

    assert [p["metadata"]["total_batches"] for p in dispatcher.seen] == [3, 3, 3, 3]
    assert [p["metadata"]["batch_number"] for p in dispatcher.seen] == [1, 1, 2, 3]
    db.expire_all()
    # The saved jobs are not rewritten (that cost a second write of the whole plan).
    assert {j.job_payload["metadata"]["total_batches"] for j in db.query(Job).all()} == {0}


def test_sent_jobs_are_marked_in_groups(db, monkeypatch):
    monkeypatch.setattr(loop_mod, "DISPATCH_MARK_JOBS", 2)
    monkeypatch.setattr(loop_mod, "DISPATCH_MARK_SECONDS", 3600.0)
    ids = _add_jobs(db, [1] * 5)
    groups: List[List[str]] = []
    real = JobManager.mark_jobs_dispatched

    def spy(self, job_ids, sent_after=None):
        groups.append(list(job_ids))
        return real(self, job_ids, sent_after=sent_after)

    monkeypatch.setattr(JobManager, "mark_jobs_dispatched", spy)

    assert _send(db, _Dispatcher(db)) == 5

    assert groups == [ids[:2], ids[2:4], ids[4:]]
    assert set(_states(db).values()) == {"dispatched"}


def test_a_slow_send_is_marked_within_a_second(db, monkeypatch):
    monkeypatch.setattr(loop_mod, "DISPATCH_MARK_SECONDS", 0.0)  # every send is "late"
    _add_jobs(db, [1] * 3)
    groups: List[int] = []
    real = JobManager.mark_jobs_dispatched
    monkeypatch.setattr(
        JobManager,
        "mark_jobs_dispatched",
        lambda self, ids, sent_after=None: (groups.append(len(ids)), real(self, ids, sent_after))[
            1
        ],
    )

    _send(db, _Dispatcher(db))

    assert groups == [1, 1, 1]


def test_jobs_sent_before_a_failure_are_still_marked(db):
    ids = _add_jobs(db, [1] * 4)

    with pytest.raises(RuntimeError, match="broker gone"):
        _send(db, _Dispatcher(db, fail_after=2))

    states = _states(db)
    assert [states[i] for i in ids] == ["dispatched", "dispatched", "pending", "pending"]


@pytest.mark.parametrize(
    "payload, total",
    [({"job_id": "x"}, 3), ({"metadata": None}, 3), ({"metadata": {"a": 1}}, 0)],
)
def test_a_message_without_metadata_or_count_is_sent_as_it_is(payload, total):
    assert _with_total_batches(payload, total) is payload


# ----- planning CPU: secrets scan and JSON normalisation -------------------------


CONFIGS: List[Dict[str, Any]] = [
    {"records": RECORDS},
    {"records": [{"password": "hunter2"}]},
    {"records": [{"nested": {"api_key": None}}]},
    {"records": [{"link": "https://u:pw@host/x"}, {"plain": "http://host/x"}]},
    {"records": [("a", "b"), [1, 2.5, True, None]]},
    {"connection_url": "postgresql://u:pw@h/db"},
    {"connection_url": SecretRef("DB_URL", "postgresql://u:pw@h/db")},
    {"auth": ("user", "pw")},
    {"auth": None, "headers": {"Authorization": "Bearer x", "X-Trace": "1"}},
    {"query": {SECRET_MARKER: "ENV"}, "x": [{SECRET_MARKER: "ENV"}]},
    {"items": [{"token": 5}], "url": "s3://bucket/key"},
    {1: "not a str key", "deep": [[[{"secret": "s"}]]]},
]


def _reference(config: Dict[str, Any], fields: Any) -> List[str]:
    """literal_secret_fields as it was: redact every field and compare."""
    return [key for key, value in config.items() if _redact({key: value}, fields) != {key: value}]


@pytest.mark.parametrize("config", CONFIGS)
@pytest.mark.parametrize("fields", [(), ("connection_url",), ("records", "auth")])
def test_literal_secret_fields_answers_as_the_full_comparison_did(config, fields):
    encoded = encode_secret_refs(config)
    assert literal_secret_fields(encoded, fields) == _reference(encoded, fields)


def test_records_with_nothing_to_redact_are_not_redacted(monkeypatch):
    calls: List[Any] = []
    real = secrets_mod._redact
    monkeypatch.setattr(secrets_mod, "_redact", lambda *a: (calls.append(a), real(*a))[1])

    assert literal_secret_fields({"records": RECORDS * 20}, ()) == []

    assert calls == []


def test_the_key_cache_stays_bounded(monkeypatch):
    monkeypatch.setattr(secrets_mod, "_KEY_SENSITIVITY", {})
    monkeypatch.setattr(secrets_mod, "_KEY_SENSITIVITY_MAX", 3)

    # (scanned last to first: the ten keys are seen before the password)
    literal_secret_fields({"records": [{"password": 1}, {f"k{i}": 1 for i in range(10)}]}, ())

    assert len(secrets_mod._KEY_SENSITIVITY) == 3
    # Past the bound a key is still checked, just not remembered.
    assert literal_secret_fields({"r": [{f"k{i}": 1 for i in range(5)} | {"pwd": "x"}]}, ()) == [
        "r"
    ]


class _Str(str):
    pass


def test_plain_values_pass_through_and_subclasses_still_get_their_treatment():
    ref = SecretRef("ENV", "v")
    value = {"a": [1, "s", None, 2.5, True, ref], "b": (ref, _Str("x")), "c": {"d": ref}}

    assert encode_secret_refs(value) == {
        "a": [1, "s", None, 2.5, True, {SECRET_MARKER: "ENV"}],
        "b": [{SECRET_MARKER: "ENV"}, "x"],
        "c": {"d": {SECRET_MARKER: "ENV"}},
    }
    safe = to_json_safe({"a": [1, "s", None, _Str("x"), (2,)], "b": {"c": complex(1, 2)}})
    assert safe["a"] == [1, "s", None, "x", [2]]
    assert safe["b"]["c"] == "(1+2j)"


# ----- a push run's records are not kept on the execution -------------------------------


class _Push(PushPipeline[RuntimeParams]):
    name = "large_run_db_load_push"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


class _HookedPush(_Push):
    name = "large_run_db_load_push_hooked"
    seen: List[Any] = []

    def on_execution_complete(self, summary: Any, params: Any) -> None:
        _HookedPush.seen.append(params.get("records"))


class _Plain(AbstractPipeline[RuntimeParams]):
    """Not a PushPipeline: a parameter it calls ``records`` is an ordinary parameter."""

    name = "large_run_db_load_plain"

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


def _create(db: Session, execution_id: str, pipeline: str, **params: Any) -> Execution:
    return ExecutionManager(db).create_execution(execution_id, pipeline, params)


def test_a_push_runs_records_are_stored_as_their_count(db):
    _create(db, "p1", _Push.name, records=RECORDS, run="x")
    db.expire_all()
    row = db.get(Execution, "p1")

    assert row.runtime_params == {"run": "x"}
    assert row.records_count == len(RECORDS)
    assert row.pushed_records is None


def test_a_pipeline_with_an_end_hook_keeps_them_for_it(db):
    _create(db, "p2", _HookedPush.name, records=RECORDS)
    db.expire_all()
    row = db.get(Execution, "p2")

    assert row.runtime_params == {}
    assert row.records_count == len(RECORDS)
    assert row.pushed_records == RECORDS


@pytest.mark.parametrize(
    "pipeline, params",
    [
        (_Plain.name, {"records": [1, 2]}),  # not a push pipeline
        (_Push.name, {"run": "x"}),  # no records list (validation answers that)
        ("not_registered_anywhere", {"records": [1]}),
    ],
)
def test_other_params_are_stored_as_they_are(db, pipeline, params):
    _create(db, "p3", pipeline, **params)
    db.expire_all()
    row = db.get(Execution, "p3")

    assert row.runtime_params == params
    assert row.records_count is None


def test_the_api_shows_the_count_and_loads_no_records(db, statements):
    _create(db, "p4", _HookedPush.name, records=RECORDS, run="x")
    db.expire_all()
    statements.clear()

    shown = public_row(ExecutionManager(db).get_execution("p4"))
    stats = ReflowManager(db).get_execution_stats("p4")

    assert shown["runtime_params"] == {"run": "x", "records": {"count": len(RECORDS)}}
    assert stats["runtime_params"] == shown["runtime_params"]
    assert not [s for s in statements if "pushed_records" in s]


def test_an_old_row_is_shown_as_it_was_stored(db):
    assert db.get(Execution, "e").public_params() == {"records": RECORDS}


@pytest.fixture
def file_engine(tmp_path):
    eng = create_engine(f"sqlite:///{tmp_path}/hooks.db", connect_args={"check_same_thread": False})
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


def test_the_end_hook_still_gets_the_records(file_engine):
    _HookedPush.seen.clear()
    with sessionmaker(bind=file_engine)() as s:
        _create(s, "p5", _HookedPush.name, records=RECORDS)
        ExecutionManager(s).update_execution_state("p5", "completed")

    assert lifecycle.fire_execution_hooks(file_engine, "p5") is True
    assert _HookedPush.seen == [RECORDS]


class _RateFromRecords(_Push):
    name = "large_run_db_load_push_rate"

    def define_rate_limit(self, runtime_params: Any) -> Any:
        return float(len(runtime_params["records"]))  # gone after planning


@pytest.mark.parametrize("override, expected", [(None, None), (30.0, 30.0)])
def test_resuming_a_push_run_uses_the_rate_its_plan_saved(db, monkeypatch, override, expected):
    _create(db, "p6", _RateFromRecords.name, records=RECORDS)
    manager = ExecutionManager(db)
    manager.update_execution_state("p6", "running")
    db.query(Execution).filter(Execution.execution_id == "p6").update({"plan_complete": True})
    db.add(Job(job_id="j6", execution_id="p6", job_payload={}, state="pending"))
    db.commit()
    runner = PipelineRunner(manager, JobManager(db), object())
    seen: List[Any] = []
    monkeypatch.setattr(
        runner, "_drive_execution", lambda e, p, rate: seen.append(rate) or (0, 0, 0)
    )

    runner.resume_execution("p6", rate_limit_override=override)

    assert seen == [expected]


def test_large_payloads_are_loaded_a_few_jobs_at_a_time(db: Session, monkeypatch):
    from reflowfy.reflow_manager import job_manager

    ExecutionManager(db).create_execution("big", "p", {})
    jobs = JobManager(db)
    jobs.create_jobs(
        [
            {
                "execution_id": "big",
                "job_id": f"b{n}",
                "job_payload": {"rows": "x" * 1000},
                "batch_number": n,
            }
            for n in range(6)
        ]
    )
    monkeypatch.setattr(job_manager, "DISPATCH_FETCH_BYTES", 2500)
    assert [j.job_id for j in jobs.get_pending_jobs("big", limit=10)] == ["b0", "b1"]
    monkeypatch.setattr(job_manager, "DISPATCH_FETCH_BYTES", 10)
    assert [j.job_id for j in jobs.get_pending_jobs("big", limit=10)] == ["b0"]


def test_postgres_is_asked_for_the_stored_size_not_the_payload(monkeypatch):
    from unittest.mock import MagicMock

    session = MagicMock()
    session.get_bind.return_value.dialect.name = "postgresql"
    session.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = (
        []
    )
    assert JobManager(session).get_pending_jobs("e", limit=5) == []
    assert "pg_column_size(jobs.job_payload)" in str(session.query.call_args.args[1])
