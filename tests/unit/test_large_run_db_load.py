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

import reflowfy.reflow_manager.drive_loop as loop_mod
from reflowfy.core import secrets as secrets_mod
from reflowfy.core.secrets import (
    SECRET_MARKER,
    SecretRef,
    _redact,
    encode_secret_refs,
    literal_secret_fields,
)
from reflowfy.core.serialization import to_json_safe
from reflowfy.reflow_manager.drive_loop import _with_total_batches
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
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
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), dispatcher=None)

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


class _Dispatcher:
    """Sends up to ``fail_after`` jobs, then raises (when set)."""

    def __init__(self, fail_after: int = 10**9) -> None:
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
    dispatcher = _Dispatcher()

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

    assert _send(db, _Dispatcher()) == 5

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

    _send(db, _Dispatcher())

    assert groups == [1, 1, 1]


def test_jobs_sent_before_a_failure_are_still_marked(db):
    ids = _add_jobs(db, [1] * 4)

    with pytest.raises(RuntimeError, match="broker gone"):
        _send(db, _Dispatcher(fail_after=2))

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
    return [
        key
        for key, value in config.items()
        if _redact({key: value}, fields) != {key: encode_secret_refs(value)}
    ]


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
