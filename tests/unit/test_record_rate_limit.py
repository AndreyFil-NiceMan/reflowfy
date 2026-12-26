"""record_rate_limit: records per minute, every worker together, applied as records are sent.

Resolution and persistence on the manager, the shared bucket (``store.token_bucket``), the
worker's pacer (``execution.record_rate``), how each destination takes its tokens, and the
worker: stats, logs, the metric, and a job that stops when its execution ends mid-send.
"""

import asyncio
import json
import logging
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.delivery import delivery_scope
from reflowfy.core.exceptions import DestinationError, PipelineError, RecordRateStopped
from reflowfy.core.pipeline_starts import start_pipeline
from reflowfy.core.record_rate import (
    RecordRateNotSupported,
    current_pacer,
    first_attempts,
    pay_once,
    record_rate_scope,
)
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.retry import RetryConfig
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.destinations.api import ApiDestination
from reflowfy.destinations.base import BaseDestination, RequestBudget
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.destinations.fan_out import fan_out
from reflowfy.destinations.kafka import KafkaDestination
from reflowfy.destinations.pipeline import PipelineDestination
from reflowfy.execution import record_rate as record_rate_mod
from reflowfy.execution.record_rate import (
    HeldTokens,
    JobPacer,
    cached_rate_of,
    database_give_back,
    database_rate_of,
    database_take,
    max_poll_seconds,
)
from reflowfy.observability import metrics
from reflowfy.reflow_manager import lifecycle
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.reflow_manager.rate_limiter import (
    RateChangeRefused,
    RateLimiter,
    change_rate_limits,
    resolve_record_rate_limit,
)
from reflowfy.sources.static import StaticSource
from reflowfy.store import token_bucket
from reflowfy.store.models import (
    Base,
    Execution,
    Job,
    PipelineStart,
    ProcessedRecord,
    RateLimitState,
)
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.transformations.base import BaseTransformation
from reflowfy.worker import executor as executor_mod
from reflowfy.execution.record_rate import tokens_for as _tokens_for
from reflowfy.worker.executor import WorkerExecutor, _record_rate_of
from reflowfy.worker.job_stats import JobStats

PIPE = "record_rate_unit_pipeline"


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    """configure_logging() (run by other tests) stops "reflowfy" propagating; caplog
    listens on the root logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


@pytest.fixture
def db_file(tmp_path) -> str:
    return f"{tmp_path}/record_rate.db"


@pytest.fixture
def db(db_file) -> Session:
    engine = create_engine(f"sqlite:///{db_file}", connect_args={"timeout": 30})
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    yield session
    session.close()
    engine.dispose()


# ----- the pipeline's setting: precedence and validation --------------------------------------


class _Dynamic:
    name = "dyn_records"
    record_rate_limit = 12.0

    def __init__(self, dynamic: Any) -> None:
        self.dynamic = dynamic

    def define_record_rate_limit(self, params: Dict[str, Any]) -> Any:
        return self.dynamic(params) if callable(self.dynamic) else self.dynamic


@pytest.mark.parametrize(
    "persisted, dynamic, expected",
    [
        (30.0, 20.0, 30.0),  # the /run override, saved on the execution, wins
        (None, 20.0, 20.0),  # then define_record_rate_limit(params)
        (None, None, 12.0),  # None from the hook -> the attribute
        (None, 0, None),  # 0 means no record limit
        (0, 20.0, None),  # a /run override of 0 turns the pipeline's limit off
    ],
)
def test_precedence(persisted: Any, dynamic: Any, expected: Any) -> None:
    assert resolve_record_rate_limit(_Dynamic(dynamic), {}, persisted) == expected


def test_the_hook_sees_the_params_and_errors_are_in_records() -> None:
    pipeline = _Dynamic(lambda p: 600 if p.get("env") == "prod" else None)
    assert resolve_record_rate_limit(pipeline, {"env": "prod"}) == 600.0
    assert resolve_record_rate_limit(pipeline, {"env": "dev"}) == 12.0
    with pytest.raises(ValueError, match="records per minute"):
        resolve_record_rate_limit(_Dynamic(-1), {})
    with pytest.raises(TypeError, match="number of records per minute"):
        resolve_record_rate_limit(_Dynamic("fast"), {})


def test_a_failing_hook_is_named() -> None:
    def boom(params: Any) -> Any:
        raise KeyError("env")

    with pytest.raises(PipelineError, match="define_record_rate_limit of pipeline 'dyn_records'"):
        resolve_record_rate_limit(_Dynamic(boom), {})


def test_an_async_hook_is_refused_at_class_definition() -> None:
    with pytest.raises(TypeError, match="define_record_rate_limit"):

        class _Async(AbstractPipeline[RuntimeParams]):
            name = "record_rate_async_hook"

            async def define_record_rate_limit(self, runtime_params: Any) -> Any:
                return 5


class _RecordRatePipeline(AbstractPipeline[RuntimeParams]):
    name = "record_rate_planning_pipeline"
    record_rate_limit = 300

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("not sent")


def test_the_attribute_the_init_argument_and_to_dict() -> None:
    assert _RecordRatePipeline().record_rate_limit == 300
    assert _RecordRatePipeline(record_rate_limit=60).record_rate_limit == 60
    assert _RecordRatePipeline().to_dict()["record_rate_limit"] == 300


# ----- planning: saved on the execution, carried by every job ---------------------------------


def _plan(db: Session, monkeypatch, pipeline: Any, **create: Any) -> PipelineRunner:
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipeline)
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), SimpleNamespace())
    monkeypatch.setattr(runner, "_drive_execution", lambda *a: (0, 0, 0))
    runner.execution_manager.create_execution("e", pipeline.name, {}, **create)
    runner.run_pipeline_jobs("e", pipeline.name, {})
    db.expire_all()
    return runner


def test_planning_saves_the_rate_and_every_job_carries_it(db, monkeypatch, caplog) -> None:
    caplog.set_level(logging.INFO)
    runner = _plan(db, monkeypatch, _RecordRatePipeline())
    assert db.query(Execution).one().record_rate_limit == 300.0
    assert db.query(Job).one().job_payload["metadata"]["record_rate_limit"] == 300.0
    assert runner.execution_manager.get_record_rate_limit("e") == 300.0
    (split,) = [r for r in caplog.records if getattr(r, "event", None) == "plan_split"]
    assert getattr(split, "record_rate_limit") == 300.0


def test_the_run_override_saved_at_creation_wins(db, monkeypatch) -> None:
    _plan(db, monkeypatch, _RecordRatePipeline(), record_rate_limit=30.0)
    assert db.query(Execution).one().record_rate_limit == 30.0
    assert db.query(Job).one().job_payload["metadata"]["record_rate_limit"] == 30.0
    assert db.query(Execution).one().to_dict()["record_rate_limit"] == 30.0


@pytest.mark.parametrize("saved, runs_at", [(None, 6000.0), (30.0, 30.0), (0, None)])
def test_the_job_rate_saved_at_creation_wins_too(db, monkeypatch, saved, runs_at) -> None:
    """The DLQ and start_pipeline save their rate on the execution; planning wrote the
    pipeline's own over it."""
    pipeline = _RecordRatePipeline()
    monkeypatch.setattr(pipeline, "rate_limit", 6000)
    _plan(db, monkeypatch, pipeline, rate_limit=saved)
    assert db.query(Execution).one().rate_limit == runs_at


def test_no_record_limit_leaves_the_jobs_as_they_were(db, monkeypatch) -> None:
    _plan(db, monkeypatch, _RecordRatePipeline(), record_rate_limit=0)
    assert db.query(Execution).one().record_rate_limit is None
    assert "record_rate_limit" not in db.query(Job).one().job_payload["metadata"]


# ----- the bucket: created by the drive loop, deleted at the end --------------------------------


def _execution(db: Session, state: str, record_rate_limit: Optional[float] = 120.0) -> None:
    db.add(
        Execution(
            execution_id="e",
            pipeline_name=PIPE,
            state=state,
            plan_complete=True,
            record_rate_limit=record_rate_limit,
        )
    )
    db.commit()


def _buckets(db: Session) -> Dict[str, float]:
    db.expire_all()
    return {s.pipeline_name: s.refill_rate for s in db.query(RateLimitState)}


def test_the_drive_loop_creates_the_record_bucket_before_dispatching(db) -> None:
    _execution(db, "running")
    runner = PipelineRunner(
        ExecutionManager(db), JobManager(db), SimpleNamespace(rate_limiter=RateLimiter(db))
    )
    runner._ensure_record_bucket("e", PIPE)
    assert _buckets(db) == {f"{PIPE}:e:records": 2.0}  # 120 records/min = 2 tokens/s
    # No record limit, or a dispatcher without a limiter (test doubles): nothing.
    db.query(Execution).update({"record_rate_limit": None})
    db.commit()
    db.query(RateLimitState).delete()
    db.commit()
    runner._ensure_record_bucket("e", PIPE)
    PipelineRunner(ExecutionManager(db), JobManager(db), SimpleNamespace())._ensure_record_bucket(
        "e", PIPE
    )
    assert _buckets(db) == {}


def test_the_drive_loop_deletes_both_buckets_once_the_execution_ended(db) -> None:
    _execution(db, "running")  # every job done: the loop settles it, then drops both
    limiter = RateLimiter(db)
    limiter.ensure_bucket(f"{PIPE}:e", 60.0)
    limiter.ensure_bucket(record_bucket_key(PIPE, "e"), 60.0)
    assert len(_buckets(db)) == 2

    class _Dispatcher:
        rate_limiter = limiter

        async def close(self) -> None:
            pass

    runner = PipelineRunner(ExecutionManager(db), JobManager(db), _Dispatcher())
    asyncio.run(runner._drive_async("e", PIPE, 60.0, "me"))
    assert db.get(Execution, "e").state == "completed"
    assert _buckets(db) == {}


@pytest.mark.parametrize("state", ["completed", "paused"])
def test_a_loop_started_for_a_run_not_running_drops_both_buckets_only_once_it_ended(
    db, state: str
) -> None:
    _execution(db, state)
    limiter = RateLimiter(db)
    limiter.ensure_bucket(f"{PIPE}:e", 60.0)
    limiter.ensure_bucket(record_bucket_key(PIPE, "e"), 60.0)

    class _Dispatcher:
        rate_limiter = limiter

        async def close(self) -> None:
            pass

    runner = PipelineRunner(ExecutionManager(db), JobManager(db), _Dispatcher())
    asyncio.run(runner._drive_async("e", PIPE, 60.0, "me"))
    assert len(_buckets(db)) == (2 if state == "paused" else 0)


def test_the_end_of_a_run_deletes_the_record_bucket_unless_it_was_reopened(db) -> None:
    _execution(db, "cancelled")
    limiter = RateLimiter(db)
    limiter.ensure_bucket(record_bucket_key(PIPE, "e"), 60.0)
    lifecycle._drop_rate_bucket(db.get_bind(), "e")
    assert _buckets(db) == {}
    # /retry-failed reopened it before the terminal work ran: its new loop's bucket stays.
    db.query(Execution).update({"state": "running"})
    db.commit()
    limiter.ensure_bucket(record_bucket_key(PIPE, "e"), 60.0)
    lifecycle._drop_rate_bucket(db.get_bind(), "e")
    assert _buckets(db) == {f"{PIPE}:e:records": 1.0}


def test_the_end_of_a_run_no_longer_stored_leaves_the_buckets_alone(db) -> None:
    RateLimiter(db).ensure_bucket(record_bucket_key(PIPE, "gone"), 60.0)
    lifecycle._drop_rate_bucket(db.get_bind(), "gone")  # no such execution
    assert _buckets(db) == {f"{PIPE}:gone:records": 1.0}


def _ended_with_jobs(db: Session, state: str, stats: List[Dict[str, Any]]) -> None:
    _execution(db, state)
    for i, job_stats in enumerate(stats):
        db.add(
            Job(
                job_id=f"j{i}",
                execution_id="e",
                job_payload={},
                batch_number=1,
                state="completed",
                stats=job_stats,
            )
        )
    db.commit()


def _limited(tokens: int, wait: float, **extra: Any) -> Dict[str, Any]:
    return {
        "record_rate_limit": 120.0,
        "record_rate_tokens": tokens,
        "record_rate_wait_seconds": wait,
        **extra,
    }


@pytest.mark.parametrize("state", ["completed", "cancelled"])
def test_every_end_of_a_limited_run_says_what_the_limit_did(db, caplog, state) -> None:
    caplog.set_level(logging.INFO)
    _ended_with_jobs(
        db,
        state,
        [_limited(10, 1.5), _limited(4, 0.0, record_rate_stopped=True), {"records_input": 1}],
    )
    lifecycle.run_terminal_work(db.get_bind(), "e")
    (summary,) = [r for r in caplog.records if getattr(r, "event", None) == "record_rate_summary"]
    assert getattr(summary, "execution_id") == "e"
    assert getattr(summary, "pipeline_name") == PIPE
    assert getattr(summary, "state") == state
    assert getattr(summary, "record_rate_limit") == 120.0
    assert getattr(summary, "record_rate_jobs_limited") == 2
    assert getattr(summary, "record_rate_jobs_waited") == 1
    assert getattr(summary, "record_rate_jobs_stopped") == 1
    assert getattr(summary, "record_rate_records") == 14
    assert getattr(summary, "record_rate_wait_seconds") == 1.5


def test_a_run_with_no_limit_or_no_limited_job_logs_no_summary(db, caplog) -> None:
    caplog.set_level(logging.INFO)
    _ended_with_jobs(db, "completed", [{"records_input": 1}])
    lifecycle.run_terminal_work(db.get_bind(), "e")  # limited, but no job was sent under it
    db.query(Execution).update({"record_rate_limit": None})
    db.commit()
    lifecycle.run_terminal_work(db.get_bind(), "e")  # no limit at all
    lifecycle.run_terminal_work(db.get_bind(), "gone")  # no such execution
    assert not [r for r in caplog.records if getattr(r, "event", None) == "record_rate_summary"]


def test_a_summary_that_cannot_be_read_is_logged_and_the_hooks_still_fire(
    db, monkeypatch, caplog
) -> None:
    _ended_with_jobs(db, "completed", [_limited(1, 0.1)])
    fired: List[str] = []

    def broken(self: Any, execution_id: str) -> None:
        raise RuntimeError("database gone")

    monkeypatch.setattr(JobManager, "record_rate_totals", broken)
    monkeypatch.setattr(lifecycle, "fire_execution_hooks", lambda bind, eid: fired.append(eid))
    lifecycle.run_terminal_work(db.get_bind(), "e")
    assert [r for r in caplog.records if getattr(r, "event", None) == "record_rate_summary_error"]
    assert fired == ["e"]


# ----- store.token_bucket ------------------------------------------------------------------------


def test_refill_accrues_and_is_capped() -> None:
    start = token_bucket.utc_now()
    later = start.replace(microsecond=0)
    assert token_bucket.refill(1.0, later, later, 10.0, 10.0) == 1.0
    assert token_bucket.refill(1.0, later, later + timedelta(seconds=0.5), 10.0, 10.0) == 6.0
    assert token_bucket.refill(1.0, later, later + timedelta(seconds=5), 10.0, 10.0) == 10.0
    assert token_bucket.refill(1.0, later, later - timedelta(seconds=5), 10.0, 10.0) == 1.0


async def test_take_grants_what_it_holds_and_says_when_the_bucket_is_gone(
    db, db_file, monkeypatch
) -> None:
    RateLimiter(db).ensure_bucket("k", 60.0)  # 1 token/s, starts with 1, capacity 1
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    take = database_take(async_sessionmaker(engine, expire_on_commit=False))
    try:
        now = token_bucket.utc_now()
        monkeypatch.setattr(token_bucket, "utc_now", lambda: now)
        assert await take("k", 5) == token_bucket.Grant(1, 1.0)
        assert await take("k", 5) == token_bucket.Grant(0, 1.0)
        now += timedelta(milliseconds=750)
        assert await take("k", 5) == token_bucket.Grant(0, 1.0, 0.75)
        assert await take("missing", 1) is None
        RateLimiter(db).set_bucket_rate("k", 0.0)  # the limit lifted mid-run
        assert await take("k", 500) == token_bucket.Grant(500, 0.0)
        rate_of = database_rate_of(async_sessionmaker(engine, expire_on_commit=False))
        assert await rate_of("k") == 0.0
        assert await rate_of("missing") is None
    finally:
        await engine.dispose()


# ----- the worker's pacer ------------------------------------------------------------------------


class _Bucket:
    """A fake shared bucket: grants from ``grants`` in turn (None: gone; an exception: raised;
    a ``(n, rate_per_second)`` pair: the rate changed). ``rate`` is tokens/s (the pacer's)."""

    def __init__(self, *grants: Any) -> None:
        self.grants: List[Any] = list(grants)
        self.asked: List[int] = []
        self.rate: Optional[float] = None

    async def __call__(self, key: str, want: int) -> Optional[token_bucket.Grant]:
        self.asked.append(want)
        grant = self.grants.pop(0) if self.grants else want
        if isinstance(grant, BaseException):
            raise grant
        if grant is None:
            return None
        if isinstance(grant, tuple):
            n, self.rate = grant
        else:
            n = grant
        assert self.rate is not None
        return token_bucket.Grant(min(n, want), self.rate)


class _Sleeps:
    def __init__(self) -> None:
        self.slept: List[float] = []

    async def __call__(self, seconds: float) -> None:
        self.slept.append(seconds)


def _pacer(bucket: _Bucket, rate: float = 600.0, expected: int = 100) -> "tuple[JobPacer, _Sleeps]":
    sleeps = _Sleeps()
    if bucket.rate is None:
        bucket.rate = rate / 60.0
    return JobPacer("k", rate, bucket, expected, sleep=sleeps), sleeps


async def test_a_pacer_leases_about_a_second_and_reuses_it() -> None:
    bucket = _Bucket()
    pacer, sleeps = _pacer(bucket)  # 600/min = 10/s: leases 10
    assert pacer.slice_size == 10
    for _ in range(10):
        await pacer.acquire(1)
    assert bucket.asked == [10]  # one round trip for ten records
    await pacer.acquire(0)
    assert (pacer.tokens, pacer.wait_seconds, sleeps.slept) == (10, 0.0, [])


async def test_a_pacer_never_leases_more_than_the_job_will_send() -> None:
    bucket = _Bucket()
    pacer, _ = _pacer(bucket, rate=6000.0, expected=3)
    await pacer.acquire(1)
    assert bucket.asked == [3]


async def test_a_short_grant_waits_in_proportion_to_what_is_missing() -> None:
    bucket = _Bucket(2, 0, 10)
    pacer, sleeps = _pacer(bucket)
    await pacer.acquire(6)
    # 4 missing at 10/s = 0.4s, then 0.4s again after an empty grant; never over 5s.
    assert sleeps.slept == [0.4, 0.4]
    assert pacer.wait_seconds == pytest.approx(0.8)
    assert pacer.tokens == 6


async def test_a_long_wait_is_asked_again_every_few_seconds() -> None:
    pacer, sleeps = _pacer(_Bucket(0, 1), rate=6.0, expected=1)  # one token per 10s
    await pacer.acquire(1)
    assert sleeps.slept == [record_rate_mod.MAX_SLEEP_SECONDS]


async def test_a_missing_bucket_stops_the_job() -> None:
    pacer, _ = _pacer(_Bucket(None))
    with pytest.raises(RecordRateStopped, match="execution ended"):
        await pacer.acquire(1)


async def test_a_database_error_is_waited_out_never_skipped(caplog) -> None:
    pacer, sleeps = _pacer(_Bucket(RuntimeError("db down"), RuntimeError("db down"), 1))
    await pacer.acquire(1)
    assert sleeps.slept == [1.0, 2.0]  # backoff, then the token
    assert [r.event for r in caplog.records if hasattr(r, "event")].count(
        "record_rate_db_error"
    ) == 2


async def test_concurrent_sends_of_a_job_share_its_tokens() -> None:
    bucket = _Bucket()
    pacer, _ = _pacer(bucket, rate=600.0, expected=20)
    await asyncio.gather(*(pacer.acquire(1) for _ in range(20)))
    assert pacer.tokens == 20 and sum(bucket.asked) == 20


async def test_a_pacer_follows_a_rate_changed_mid_run() -> None:
    # 600/min, then raised to 60/s, then lifted (0), then put back at 6/s.
    bucket = _Bucket(10, (0, 60.0), 60, (200, 0.0), (0, 6.0), 6)
    pacer, sleeps = _pacer(bucket, expected=1000)
    await pacer.acquire(10)
    assert pacer.slice_size == 10
    await pacer.acquire(60)  # the empty grant says 60/s: waits 1s for 60, not 6s
    assert sleeps.slept == [1.0] and pacer.slice_size == 60
    await pacer.acquire(100)  # lifted: granted at once, leases LEASE_MAX
    assert pacer.slice_size == record_rate_mod.LEASE_MAX and pacer.expected_seconds() == 0.0
    assert sleeps.slept == [1.0]
    await pacer.acquire(6)  # put back at 6/s: the empty grant says so, 1s for 6
    assert sleeps.slept == [1.0, 1.0] and pacer.slice_size == 6
    assert bucket.asked[-2:] == [100, 6]  # asked a lifted lease's worth, then 6
    assert pacer.tokens == 176


async def test_slices_follow_the_pacers_size_as_it_changes() -> None:
    class _Growing(_Recorder):
        async def acquire(self, n: int) -> None:
            await super().acquire(n)
            self.slice_size = 3  # the rate went up after the first slice

    destination = _Collect("slices")
    pacer = _Growing()
    with record_rate_scope(pacer):
        await destination.send_with_retry(list(range(7)))
    assert pacer.acquired == [2, 3, 2]
    assert destination.calls == [[0, 1], [2, 3, 4], [5, 6]]


def test_expected_seconds_and_the_poll_interval(monkeypatch) -> None:
    pacer, _ = _pacer(_Bucket(), rate=60.0, expected=30)
    assert pacer.expected_seconds() == 30.0
    monkeypatch.setenv("KAFKA_MAX_POLL_INTERVAL_MS", "20000")
    assert max_poll_seconds() == 20.0


# ----- core.record_rate: the scope and first attempts --------------------------------------------


class _Recorder:
    """A pacer that hands out tokens at once and records each request."""

    slice_size = 2

    def __init__(self) -> None:
        self.acquired: List[int] = []

    async def acquire_slice(self, n: int) -> int:
        await self.acquire(n)
        return n

    async def acquire(self, n: int) -> None:
        self.acquired.append(n)


async def test_pay_once_charges_a_request_once_per_send() -> None:
    await pay_once(0)  # no pacer: nothing to pay
    recorder = _Recorder()
    with record_rate_scope(recorder):
        assert current_pacer() is recorder
        await pay_once(0)
        await pay_once(0)  # outside first_attempts every call pays
        with first_attempts():
            await pay_once(1)
            await pay_once(1)  # a retry of the same request: free
            await pay_once(2)
    assert current_pacer() is None
    assert recorder.acquired == [1, 1, 1, 1]


# ----- how each destination takes its tokens ----------------------------------------------------


_NO_WAIT = RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0, multiplier=0)


class _Collect(BaseDestination):
    """Records each send; fails the sends listed in ``fail`` (by call number) once."""

    def __init__(
        self, pacing: str = "batch", fail: Optional[List[int]] = None, tag: str = ""
    ) -> None:
        super().__init__({"tag": tag}, _NO_WAIT)
        self.record_pacing = pacing
        self.fail = list(fail or [])
        self.calls: List[List[Any]] = []

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        self.calls.append(list(records))
        if len(self.calls) in self.fail:
            raise DestinationError("collect", "down")

    async def health_check(self) -> bool:
        return True


async def test_without_a_pacer_a_send_is_unchanged() -> None:
    dest = _Collect()
    await dest.send_with_retry([1, 2, 3])
    assert dest.calls == [[1, 2, 3]]


async def test_batch_takes_the_whole_job_then_sends_it_once() -> None:
    recorder, dest = _Recorder(), _Collect("batch", fail=[1])
    with record_rate_scope(recorder):
        await dest.send_with_retry([1, 2, 3])
    assert recorder.acquired == [3]  # the retry took nothing more
    assert dest.calls == [[1, 2, 3], [1, 2, 3]]


async def test_slices_retry_only_the_slice_that_failed() -> None:
    recorder, dest = _Recorder(), _Collect("slices", fail=[2])
    with record_rate_scope(recorder):
        await dest.send_with_retry([1, 2, 3, 4, 5])
    assert recorder.acquired == [2, 2, 1]
    assert dest.calls == [[1, 2], [3, 4], [3, 4], [5]]


async def test_none_takes_nothing_and_empty_sends_take_nothing() -> None:
    recorder, dest = _Recorder(), _Collect("none")
    with record_rate_scope(recorder):
        await dest.send_with_retry([1, 2])
        await _Collect("batch").send_with_retry([])
    assert recorder.acquired == []


def test_each_built_in_destination_says_how_it_is_paced() -> None:
    assert KafkaDestination.record_pacing == "slices"
    assert ConsoleDestination.record_pacing == "slices"
    assert PipelineDestination.record_pacing == "none"
    assert ApiDestination(url="http://x/y", per_record=True).record_pacing == "per_request"
    assert ApiDestination(url="http://x/y").record_pacing == "refuse"


async def test_a_batch_api_destination_is_refused_under_a_record_limit() -> None:
    with record_rate_scope(_Recorder()):
        with pytest.raises(RecordRateNotSupported, match=r"per_record=True"):
            await ApiDestination(url="http://x/y").send_with_retry([{"id": 1}])


async def test_a_per_record_api_destination_pays_each_request_once(monkeypatch) -> None:
    dest = ApiDestination(url="http://x/items", per_record=True, retry_config=_NO_WAIT)
    calls: List[Any] = []

    async def request(built: Any) -> None:
        calls.append(built.body)
        if len(calls) == 2:
            raise DestinationError("api", "HTTP 503")

    monkeypatch.setattr(dest, "_request", request)
    recorder = _Recorder()
    with record_rate_scope(recorder):
        await dest.send_with_retry([{"id": 1}, {"id": 2}, {"id": 3}])
    assert recorder.acquired == [1, 1, 1]  # the retried send re-sent them for free
    assert len(calls) > 3


@pytest.mark.parametrize("error", [RecordRateStopped("ended"), RecordRateNotSupported("no")])
async def test_an_optional_fan_out_target_does_not_hide_the_rate_limit(error) -> None:
    class _Raises(_Collect):
        async def send(self, records: List[Any], metadata: Any = None) -> None:
            raise error

    other, raising = _Collect(), _Raises()
    with pytest.raises(type(error)):
        await fan_out(other, raising, optional=[raising]).send_with_retry([{"id": 1}])


@pytest.mark.parametrize("pacing", ["batch", "slices", "per_request"])
@pytest.mark.parametrize("limited", [False, True])
async def test_a_destination_that_acknowledges_nothing_is_reported_whole(pacing, limited) -> None:
    """With a record rate limit, a ``per_request`` one of a user was never reported."""
    writes: List[int] = []

    async def observe(record: Any, name: str, params: Any) -> None:
        writes.append(record)

    dest = _Collect(pacing, fail=[1])
    pipeline = SimpleNamespace(on_record_sent=observe)
    async with delivery_scope(_Recorder() if limited else None, None, pipeline):
        await dest.send_with_retry([1, 2, 3])
    assert writes == [1, 2, 3]


async def test_a_pipeline_without_a_hook_is_not_told_through_another_ones() -> None:
    writes: List[int] = []
    outer = SimpleNamespace(on_record_sent=lambda record, name, params: writes.append(record))
    async with delivery_scope(None, None, outer):
        async with delivery_scope(None, None, SimpleNamespace(on_record_sent=None)):
            await _Collect().send_with_retry([1])
        await _Collect().send_with_retry([2])
    assert writes == [2]


async def test_a_fan_out_takes_a_token_per_record_and_destination() -> None:
    a, b, recorder = _Collect(tag="a"), _Collect(tag="b"), _Recorder()
    writes = []

    async def observe(record, name, params):
        writes.append(record["id"])

    async with delivery_scope(recorder, None, SimpleNamespace(on_record_sent=observe)):
        await fan_out(a, b).send_with_retry([{"id": 1}, {"id": 2}])
    assert sorted(writes) == [1, 1, 2, 2]
    assert sorted(recorder.acquired) == [2, 2]


# ----- the worker ---------------------------------------------------------------------------------


pytestmark = pytest.mark.real_claim


class _Sent(BaseDestination):
    """A batch destination that keeps what it was sent."""

    def __init__(self) -> None:
        super().__init__({}, _NO_WAIT)
        self.sent: List[Any] = []

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        self.sent.extend(records)

    async def health_check(self) -> bool:
        return True


@pytest.fixture
def worker_db(db) -> Session:
    db.add(Execution(execution_id="e", pipeline_name=PIPE, state="running", plan_complete=True))
    db.add(Job(job_id="j", execution_id="e", job_payload={}, batch_number=1, state="dispatched"))
    db.commit()
    return db


def _register(monkeypatch, destination: Any, steps: Optional[List[Any]] = None) -> None:
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: list(steps or []),
        define_destination=lambda records, params: destination,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )


def _payload(rate: Optional[float], records: int = 3) -> Dict[str, Any]:
    metadata: Dict[str, Any] = {"runtime_params": {}}
    if rate is not None:
        metadata["record_rate_limit"] = rate
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": "j",
        "pipeline_name": PIPE,
        "source": {
            "type": "StaticSource",
            "config": {"records": [{"id": i} for i in range(records)]},
        },
        "metadata": metadata,
    }


async def _run(db_file: str, payload: Dict[str, Any]) -> bool:
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        return await executor.execute_job(payload)
    finally:
        await executor.close()


def _job(db: Session) -> Job:
    db.expire_all()
    return db.query(Job).filter(Job.job_id == "j").one()


def _wait_metric() -> float:
    return metrics.record_rate_wait_seconds_total.labels(pipeline=PIPE)._value.get()


@pytest.mark.parametrize("rate", [None, 0, -5, True, "60"])
def test_only_a_positive_number_is_a_record_limit(rate: Any) -> None:
    assert _record_rate_of({"record_rate_limit": rate}) is None
    assert _record_rate_of(None) is None
    assert _record_rate_of({"record_rate_limit": 60}) == 60.0


async def test_a_limited_job_is_paced_and_says_so(worker_db, db_file, monkeypatch, caplog) -> None:
    caplog.set_level(logging.INFO)
    key = record_bucket_key(PIPE, "e")
    RateLimiter(worker_db).ensure_bucket(key, 6000.0)  # 100 tokens/s
    # Empty, and filling only a second from now: the job has to wait for its tokens.
    worker_db.query(RateLimitState).update(
        {"tokens": 0.0, "last_update": token_bucket.utc_now() + timedelta(seconds=1)}
    )
    worker_db.commit()
    destination = _Sent()
    _register(monkeypatch, destination)
    before = _wait_metric()

    assert await _run(db_file, _payload(6000.0)) is True

    assert destination.sent == [{"id": 0}, {"id": 1}, {"id": 2}]
    job = _job(worker_db)
    assert job.state == "completed"
    assert job.stats["record_rate_limit"] == 6000.0
    assert job.stats["record_rate_tokens"] == 3
    assert job.stats["record_rate_wait_seconds"] > 0
    assert _wait_metric() > before
    (paced,) = [r for r in caplog.records if getattr(r, "event", None) == "record_rate_paced"]
    assert getattr(paced, "record_rate_tokens") == 3
    # Enough on the line to find what the limit held back, and by how much.
    assert getattr(paced, "record_rate_limit") == 6000.0
    assert getattr(paced, "record_rate_sends") == job.stats["record_rate_sends"] >= 1
    assert getattr(paced, "record_rate_carried") == 0
    assert getattr(paced, "send_seconds") >= getattr(paced, "wait_seconds") > 0
    assert 0 < getattr(paced, "records_per_minute") < 6000.0 * 3
    # The execution's stats sum it up.
    assert JobManager(worker_db).record_rate_totals("e") == {
        "jobs_limited": 1,
        "jobs_waited": 1,
        "jobs_stopped": 0,
        "records": 3,
        "wait_seconds": job.stats["record_rate_wait_seconds"],
        "jobs_parked": 0,
        "parks": 0,
    }


async def test_a_job_with_no_record_limit_keeps_its_stats_shape(worker_db, db_file, monkeypatch):
    _register(monkeypatch, _Sent())
    assert await _run(db_file, _payload(None)) is True
    assert "record_rate_limit" not in _job(worker_db).stats
    assert JobStats().to_dict().get("record_rate_tokens") is None


async def test_a_job_whose_execution_ended_stops_and_ends_cancelled(
    worker_db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    destination = _Sent()
    _register(monkeypatch, destination)  # no bucket: /cancel deleted it
    # Counted apart from a job cancelled before it ran: this one stopped part way.
    stopped = metrics.jobs_processed_total.labels(pipeline=PIPE, status="record_rate_stopped")
    cancelled = metrics.jobs_processed_total.labels(pipeline=PIPE, status="cancelled")
    before, cancelled_before = stopped._value.get(), cancelled._value.get()

    assert await _run(db_file, _payload(600.0)) is True

    assert destination.sent == []
    job = _job(worker_db)
    assert job.state == "cancelled"
    assert "execution ended" in (job.error_message or "")
    assert stopped._value.get() == before + 1
    assert cancelled._value.get() == cancelled_before
    assert any(getattr(r, "event", None) == "record_rate_stopped" for r in caplog.records)


async def test_a_job_too_long_for_the_poll_interval_is_warned_about(
    worker_db, db_file, monkeypatch, caplog
) -> None:
    RateLimiter(worker_db).ensure_bucket(record_bucket_key(PIPE, "e"), 600000.0)
    monkeypatch.setenv("KAFKA_MAX_POLL_INTERVAL_MS", "0")
    _register(monkeypatch, _Sent())
    assert await _run(db_file, _payload(600000.0)) is True
    (warning,) = [
        r for r in caplog.records if getattr(r, "event", None) == "record_rate_job_too_long"
    ]
    assert warning.levelno == logging.WARNING


class _AsksForAChild(BaseTransformation):
    """Asks for a run of another pipeline, then passes the records on."""

    name = "record_rate_asks_for_a_child"

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        start_pipeline(_RecordRatePipeline.name, params={})
        return records


def _claims(db: Session) -> int:
    db.expire_all()
    return db.query(ProcessedRecord).count()


async def test_a_stopped_job_releases_its_dedup_claims_and_starts_nothing(
    worker_db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    _register(monkeypatch, _Sent(), steps=[_AsksForAChild()])  # no bucket: the run ended
    dropped = metrics.pipeline_starts_total.labels(
        pipeline=PIPE, target=_RecordRatePipeline.name, status="dropped"
    )
    before = dropped._value.get()

    assert await _run(db_file, {**_payload(600.0), "dedup_check": True}) is True

    job = _job(worker_db)
    assert job.state == "cancelled"
    assert job.stats["record_rate_stopped"] is True
    assert _claims(worker_db) == 0  # claimed before the send, released when it stopped
    assert dropped._value.get() == before + 1
    assert worker_db.query(PipelineStart).count() == 0
    (log,) = [r for r in caplog.records if getattr(r, "event", None) == "pipeline_starts_dropped"]
    assert getattr(log, "reason") == "its execution ended"


async def test_a_limit_set_after_planning_paces_jobs_already_queued(
    worker_db, db_file, monkeypatch
) -> None:
    # Planned with no record limit; PATCH …/rate-limit then made the run's bucket.
    RateLimiter(worker_db).set_bucket_rate(record_bucket_key(PIPE, "e"), 6000.0)
    destination = _Sent()
    _register(monkeypatch, destination)

    assert await _run(db_file, _payload(None)) is True

    stats = _job(worker_db).stats
    assert stats["record_rate_limit"] == 6000.0 and stats["record_rate_tokens"] == 3
    assert "record_rate_stopped" not in stats


class _OneRequest(_Sent):
    """A destination that sends a job in one request (as a batch api_destination does)."""

    record_pacing = "refuse"


async def test_a_lifted_limit_sends_unpaced_even_where_a_limit_is_refused(
    worker_db, db_file, monkeypatch
) -> None:
    # Planned at 600/min, lifted mid-run (bucket at 0): no pacer at all, so a destination
    # that refuses a record limit sends again instead of failing every later job.
    RateLimiter(worker_db).set_bucket_rate(record_bucket_key(PIPE, "e"), 0.0)
    destination = _OneRequest()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload(600.0)) is True
    assert destination.sent == [{"id": 0}, {"id": 1}, {"id": 2}]
    job = _job(worker_db)
    assert job.state == "completed"
    assert "record_rate_limit" not in job.stats


def _broken_rate_of(session_factory: Any) -> Any:
    async def rate_of(key: str) -> Optional[float]:
        raise RuntimeError("db down")

    return rate_of


async def test_a_failed_lookup_sends_at_the_planned_rate(
    worker_db, db_file, monkeypatch, caplog
) -> None:
    RateLimiter(worker_db).set_bucket_rate(record_bucket_key(PIPE, "e"), 600.0)
    monkeypatch.setattr(executor_mod, "database_rate_of", _broken_rate_of)
    destination = _Sent()
    _register(monkeypatch, destination)

    assert await _run(db_file, _payload(600.0)) is True

    assert destination.sent == [{"id": 0}, {"id": 1}, {"id": 2}]
    stats = _job(worker_db).stats
    assert stats["record_rate_limit"] == 600.0
    assert stats["record_rate_tokens"] == 3
    assert any(getattr(r, "event", None) == "record_rate_lookup_failed" for r in caplog.records)


async def test_a_failed_lookup_with_no_planned_limit_sends_unpaced(
    worker_db, db_file, monkeypatch, caplog
) -> None:
    monkeypatch.setattr(executor_mod, "database_rate_of", _broken_rate_of)
    destination = _Sent()
    _register(monkeypatch, destination)

    assert await _run(db_file, _payload(None)) is True  # no planned limit: unpaced

    assert destination.sent == [{"id": 0}, {"id": 1}, {"id": 2}]
    assert "record_rate_limit" not in _job(worker_db).stats
    assert any(getattr(r, "event", None) == "record_rate_lookup_failed" for r in caplog.records)


def test_a_fan_out_job_takes_a_token_per_record_and_destination() -> None:
    a, b = _Collect(tag="a"), _Collect(tag="b")
    out = fan_out(a, b)
    records: List[Any] = [{"id": 1}, {"id": 2}]

    async def route() -> None:
        await out.route(records, {})

    asyncio.run(route())
    assert _tokens_for(out, records) == 4
    assert _tokens_for(a, records) == 2
    # A destination paced "none" (a pipeline_destination) takes none, alone or in a fan_out.
    child = _Collect("none", tag="c")
    assert _tokens_for(child, records) == 0
    with_child = fan_out(a, child)

    async def route_with_child() -> None:
        await with_child.route(records, {})

    asyncio.run(route_with_child())
    assert _tokens_for(with_child, records) == 2


# ----- changing a running execution's rates -------------------------------------------------------


def _run_row(db: Session, state: str = "running", **columns: Any) -> None:
    db.add(
        Execution(execution_id="x", pipeline_name="p", state=state, plan_complete=True, **columns)
    )
    db.commit()


def _rate_rows(db: Session) -> Dict[str, float]:
    db.expire_all()
    return {row.pipeline_name: row.refill_rate for row in db.query(RateLimitState).all()}


def test_changing_both_rates_saves_them_and_moves_the_buckets(db, caplog) -> None:
    caplog.set_level(logging.INFO)
    _run_row(db, rate_limit=60.0)
    RateLimiter(db).set_bucket_rate("p:x", 60.0)

    result = change_rate_limits(db, "x", {"rate_limit": 120.0, "record_rate_limit": 600.0})

    assert result["old"] == {"rate_limit": 60.0, "record_rate_limit": None}
    assert result["new"] == {"rate_limit": 120.0, "record_rate_limit": 600.0}
    assert result["changed"] == ["rate_limit", "record_rate_limit"]
    assert _rate_rows(db) == {"p:x": 2.0, "p:x:records": 10.0}
    row = db.query(Execution).one()
    assert (row.rate_limit, row.record_rate_limit) == (120.0, 600.0)
    assert row.rate_limit_changed_at is not None
    assert row.to_dict()["rate_limit_changed_at"] == row.rate_limit_changed_at.isoformat()
    events = [r for r in caplog.records if getattr(r, "event", None) == "rate_limit_changed"]
    assert [getattr(r, "rate_field") for r in events] == ["rate_limit", "record_rate_limit"]
    assert getattr(events[0], "old_rate") == 60.0 and getattr(events[0], "new_rate") == 120.0


def test_lifting_a_limit_keeps_both_buckets_at_zero(db) -> None:
    _run_row(db, rate_limit=60.0, record_rate_limit=600.0)
    RateLimiter(db).set_bucket_rate("p:x", 60.0)
    RateLimiter(db).set_bucket_rate("p:x:records", 600.0)

    result = change_rate_limits(db, "x", {"rate_limit": 0, "record_rate_limit": None})

    assert result["new"] == {"rate_limit": None, "record_rate_limit": None}
    # Running jobs read a missing record bucket as the run having ended: it stays, at 0.
    # The dispatch loop may be taking from the job bucket: at 0 it grants, it is not gone.
    assert _rate_rows(db) == {"p:x": 0.0, "p:x:records": 0.0}
    assert all(RateLimiter(db).consume_tokens("p:x", 1, 60.0) for _ in range(3))
    row = db.query(Execution).one()
    # Saved as 0, not None: a resume must not fall back to the pipeline's rate.
    assert (row.rate_limit, row.record_rate_limit) == (0.0, 0.0)


def test_lifting_a_limit_there_never_was_writes_no_bucket(db) -> None:
    _run_row(db)
    change_rate_limits(db, "x", {"rate_limit": 0, "record_rate_limit": 0})
    assert _rate_rows(db) == {}


def test_a_rate_change_keeps_the_tokens_accrued_capped_at_the_new_burst(db) -> None:
    limiter = RateLimiter(db)
    limiter.set_bucket_rate("k", 600.0)  # 10/s, holds 1
    db.query(RateLimitState).update(
        {"tokens": 10.0, "last_update": token_bucket.utc_now() + timedelta(seconds=60)}
    )
    db.commit()
    limiter.set_bucket_rate("k", 120.0)  # 2/s: a burst of 2
    db.expire_all()
    state = db.query(RateLimitState).one()
    assert (state.refill_rate, state.max_tokens, state.tokens) == (2.0, 2.0, 2.0)


@pytest.mark.parametrize(
    "state, status_code", [("completed", 409), ("failed", 409), ("cancelled", 409)]
)
def test_an_ended_execution_cannot_change(db, state: str, status_code: int) -> None:
    _run_row(db, state=state)
    with pytest.raises(RateChangeRefused) as refused:
        change_rate_limits(db, "x", {"rate_limit": 10})
    assert refused.value.status_code == status_code
    with pytest.raises(RateChangeRefused) as missing:
        change_rate_limits(db, "nope", {"rate_limit": 10})
    assert missing.value.status_code == 404


def test_the_drive_loop_follows_a_changed_rate(db) -> None:
    _run_row(db, rate_limit=60.0)
    runner = PipelineRunner(ExecutionManager(db), JobManager(db), SimpleNamespace())
    assert runner._rate_now("x", 60.0) == 60.0  # not changed: the planned rate
    assert runner._rate_now("x", 0.0) is None
    change_rate_limits(db, "x", {"rate_limit": 600.0})
    assert runner._rate_now("x", 60.0) == 600.0
    change_rate_limits(db, "x", {"rate_limit": 0})
    assert runner._rate_now("x", 60.0) is None
    assert runner._rate_now("missing", 30.0) == 30.0


def test_planning_does_not_overwrite_a_rate_changed_meanwhile(db) -> None:
    _run_row(db, state="pending")
    change_rate_limits(db, "x", {"rate_limit": 30.0, "record_rate_limit": 90.0})
    manager = ExecutionManager(db)
    manager.set_rate_limit("x", 600.0)
    manager.set_record_rate_limit("x", 6000.0)
    db.expire_all()
    row = db.query(Execution).one()
    assert (row.rate_limit, row.record_rate_limit) == (30.0, 90.0)


def test_planning_still_fills_the_record_rate_a_change_left_out(db) -> None:
    # Only the job rate changed while planning: the pipeline's record rate is still saved,
    # so the loop makes its bucket (else every job, planned with it, finds none and stops).
    _run_row(db, state="pending")
    change_rate_limits(db, "x", {"rate_limit": 30.0})
    manager = ExecutionManager(db)
    manager.set_rate_limit("x", 600.0)
    manager.set_record_rate_limit("x", 60.0)
    db.expire_all()
    row = db.query(Execution).one()
    assert (row.rate_limit, row.record_rate_limit) == (30.0, 60.0)
    assert manager.get_record_rate_limit("x") == 60.0


def test_planning_still_fills_the_job_rate_a_change_left_out(db) -> None:
    # Only the record rate changed while planning: the pipeline's job rate is still saved,
    # and the loop, which follows the column once a rate changed, dispatches at it.
    _run_row(db, state="pending")
    change_rate_limits(db, "x", {"record_rate_limit": 90.0})
    manager = ExecutionManager(db)
    manager.set_rate_limit("x", 120.0)
    manager.set_record_rate_limit("x", 6000.0)
    db.expire_all()
    row = db.query(Execution).one()
    assert (row.rate_limit, row.record_rate_limit) == (120.0, 90.0)
    runner = PipelineRunner(manager, JobManager(db), SimpleNamespace())
    assert runner._rate_now("x", None) == 120.0


def test_the_loop_starts_its_job_bucket_at_its_rate(db) -> None:
    limiter = RateLimiter(db)
    limiter.consume_tokens("p:x", 0, 60.0)  # a bucket from before, at 60/min
    runner = PipelineRunner(
        ExecutionManager(db), JobManager(db), SimpleNamespace(rate_limiter=limiter)
    )
    runner._set_job_bucket("p:x", 600.0)  # a resume with a new override
    runner._set_job_bucket("p:y", None)  # unlimited: no bucket
    db.commit()  # as _start_buckets does
    assert _rate_rows(db) == {"p:x": 10.0}
    # The dispatcher never changes an existing bucket's rate (a PATCH would be undone).
    limiter.consume_tokens("p:x", 0, 60.0)
    assert _rate_rows(db) == {"p:x": 10.0}


def test_a_loop_reads_the_rates_it_starts_at_under_the_executions_lock(db, monkeypatch) -> None:
    """A PATCH that landed between the read and the write lost: the bucket went back to the
    old rate, or (a lifted limit) was gone and the run failed."""
    _run_row(db, rate_limit=60.0, record_rate_limit=600.0)
    manager, order = ExecutionManager(db), []
    for name in ("lock", "changed_rate_limit", "get_record_rate_limit"):
        real = getattr(manager, name)
        monkeypatch.setattr(
            manager, name, lambda key, real=real, name=name: (order.append(name), real(key))[1]
        )
    real_commit = db.commit
    monkeypatch.setattr(db, "commit", lambda: (order.append("commit"), real_commit())[1])
    runner = PipelineRunner(manager, JobManager(db), SimpleNamespace(rate_limiter=RateLimiter(db)))

    assert runner._start_buckets("x", "p", 60.0) == 60.0

    assert order == ["lock", "changed_rate_limit", "get_record_rate_limit", "commit"]
    assert _rate_rows(db) == {"p:x": 1.0, "p:x:records": 10.0}
    change_rate_limits(db, "x", {"rate_limit": 0, "record_rate_limit": 6000})
    assert runner._start_buckets("x", "p", 60.0) is None  # the plan's rate no longer counts
    assert _rate_rows(db) == {"p:x": 0.0, "p:x:records": 100.0}


def test_a_lifted_record_limit_still_gets_its_bucket_when_the_loop_starts_again(db) -> None:
    # Planned at 600/min (every job carries it), lifted mid-run (saved as 0), ended (buckets
    # deleted), then /retry-failed: the new loop must make the bucket, at 0, or every retried
    # job reads the missing bucket as the run having ended.
    _run_row(db, record_rate_limit=600.0)
    change_rate_limits(db, "x", {"record_rate_limit": 0})
    db.query(RateLimitState).delete()
    db.commit()
    runner = PipelineRunner(
        ExecutionManager(db), JobManager(db), SimpleNamespace(rate_limiter=RateLimiter(db))
    )
    runner._ensure_record_bucket("x", "p")
    assert _rate_rows(db) == {"p:x:records": 0.0}


def test_waiting_for_a_job_token_asks_again_at_least_every_second(db, monkeypatch) -> None:
    from reflowfy.reflow_manager import rate_limiter as rate_limiter_mod

    limiter = RateLimiter(db)
    answers = iter([False, False, True])
    monkeypatch.setattr(limiter, "consume_tokens", lambda *a, **k: next(answers))
    slept: List[float] = []
    monkeypatch.setattr(rate_limiter_mod.time, "sleep", slept.append)
    # 6 a minute is one token per 10 s: it still asks every second, so a PATCH that
    # raises the rate is followed at once.
    assert limiter.acquire_token("k", 6.0, max_wait=300) is True
    assert slept == [1.0, 1.0]


def test_a_changed_job_rate_ends_the_send_chunk(db, monkeypatch) -> None:
    from reflowfy.reflow_manager import drive_loop as loop_mod

    db.add(
        Execution(
            execution_id="x", pipeline_name="p", state="running", plan_complete=True, rate_limit=6
        )
    )
    db.add(
        Job(
            job_id="j1",
            execution_id="x",
            job_payload={"job_id": "j1"},
            batch_number=1,
            state="pending",
        )
    )
    db.commit()
    now = [1000.0]
    monkeypatch.setattr(loop_mod.time, "time", lambda: now[0])
    answers: List[bool] = []

    class _Dispatcher:
        async def dispatch_jobs_batch(self, jobs: Any, pipeline_name: str, **kw: Any) -> int:
            should_stop = kw["should_stop"]
            answers.append(should_stop())  # nothing changed: go on
            change_rate_limits(db, "x", {"rate_limit": 600})
            now[0] += 1.5  # the next look at the execution
            answers.append(should_stop(chunk=False))  # a token already spent: still sent
            answers.append(should_stop())  # the next job waits for the next pass
            return 0

    runner = PipelineRunner(ExecutionManager(db), JobManager(db), _Dispatcher())
    assert runner.execution_manager.claim_driver("x", "me", lease_seconds=120)
    jobs = JobManager(db).get_pending_jobs("x", limit=5)
    asyncio.run(runner._send_jobs("x", "p:x", 6.0, "me", jobs))
    assert answers == [False, False, True]


class _Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def _counting_rate_of(answers: Dict[str, Optional[float]], asked: List[str]) -> Any:
    async def rate_of(key: str) -> Optional[float]:
        asked.append(key)
        if key == "broken":
            raise RuntimeError("db down")
        return answers.get(key)

    return rate_of


async def test_a_rate_is_read_at_most_once_a_second_per_run() -> None:
    asked: List[str] = []
    answers: Dict[str, Optional[float]] = {"a": 10.0}
    clock = _Clock()
    rate_of = cached_rate_of(_counting_rate_of(answers, asked), seconds=1.0, clock=clock)

    assert await rate_of("a") == 10.0
    answers["a"] = 0.0  # changed meanwhile: not seen until the second is up
    clock.now += 0.9
    assert await rate_of("a") == 10.0
    assert await rate_of("none") is None  # "no bucket" is kept as well
    assert await rate_of("none") is None
    clock.now += 0.2
    assert await rate_of("a") == 0.0
    assert asked == ["a", "none", "a"]


async def test_a_failed_read_is_not_kept() -> None:
    asked: List[str] = []
    rate_of = cached_rate_of(_counting_rate_of({}, asked), clock=_Clock())
    for _ in range(2):
        with pytest.raises(RuntimeError):
            await rate_of("broken")
    assert asked == ["broken", "broken"]


async def test_expired_runs_are_dropped_once_many_are_remembered(monkeypatch) -> None:
    monkeypatch.setattr(record_rate_mod, "RATE_CACHE_PRUNE_SIZE", 3)
    asked: List[str] = []
    clock = _Clock()
    rate_of = cached_rate_of(_counting_rate_of({}, asked), seconds=1.0, clock=clock)
    for key in ("a", "b", "c"):
        await rate_of(key)
    clock.now += 0.5
    await rate_of("d")  # three remembered, none expired: nothing dropped
    clock.now += 0.6  # a, b, c expired; d not
    await rate_of("e")  # four remembered: the expired three go
    asked.clear()
    await rate_of("d")
    await rate_of("a")
    assert asked == ["a"]


async def test_a_worker_reads_a_runs_rate_once_for_jobs_a_second_apart(monkeypatch) -> None:
    asked: List[str] = []
    monkeypatch.setattr(
        executor_mod, "database_rate_of", lambda factory: _counting_rate_of({}, asked)
    )
    executor = WorkerExecutor(database_url="sqlite+aiosqlite:///:memory:")
    try:
        for _ in range(3):
            assert await executor._pacer_for(JobStats(), PIPE, "e", {}, lambda: 3) is None
        assert executor._record_rates is executor._record_rates
    finally:
        await executor.close()
    assert asked == [record_bucket_key(PIPE, "e")]


# ----- a worker keeps a run's unused tokens for its next job ------------------------------------


class _GivenBack:
    """A fake :data:`GiveBack`: records what came back (an exception in ``fail``: raised)."""

    def __init__(self, fail: Optional[BaseException] = None) -> None:
        self.fail = fail
        self.returned: List[Tuple[str, int]] = []
        self.slow: Dict[str, asyncio.Event] = {}  # a key here waits for its event

    async def __call__(self, key: str, n: int) -> None:
        if self.fail is not None:
            raise self.fail
        if key in self.slow:
            await self.slow[key].wait()
        self.returned.append((key, n))


def _now() -> float:
    return asyncio.get_running_loop().time()


async def test_held_tokens_go_to_the_runs_next_job_and_back_when_unused() -> None:
    given = _GivenBack()
    held = HeldTokens(given, hold_seconds=0.05)
    assert held.take("k", 5) == (0, 0.0)  # nothing kept for this run yet
    since = _now()
    held.keep("k", 7, since)
    held.keep("k", 2, since + 1)  # more of the same run: added, the older time stays
    assert held.take("other", 3) == (0, 0.0)
    assert held.take("k", 4) == (4, since)
    assert held.take("k", 10) == (5, since)  # the rest; nothing left to expire
    held.keep("k", 3, _now())
    await asyncio.sleep(0.1)  # unused past the hold: given back to the bucket
    assert given.returned == [("k", 3)]
    assert held.take("k", 1) == (0, 0.0)
    await held.close()
    assert given.returned == [("k", 3)]


async def test_closing_gives_back_what_is_held_and_waits_for_what_is_on_its_way() -> None:
    given = _GivenBack()
    given.slow["b"] = asyncio.Event()
    held = HeldTokens(given, hold_seconds=60.0)
    held.keep("a", 4, _now())
    held.keep("b", 2, _now() - 61.0)  # already past its hold: expires at once
    await asyncio.sleep(0)  # the expiry starts its give-back, which waits
    await asyncio.sleep(0)
    closing = asyncio.ensure_future(held.close())
    await asyncio.sleep(0)
    assert given.returned == [("a", 4)]  # close waits for b, still on its way
    assert not closing.done()
    given.slow["b"].set()
    await closing
    assert given.returned == [("a", 4), ("b", 2)]


async def test_a_failed_give_back_is_logged_and_the_tokens_dropped(caplog) -> None:
    held = HeldTokens(_GivenBack(fail=RuntimeError("db down")))
    held.keep("k", 3, _now())
    await held.close()
    (failed,) = [
        r for r in caplog.records if getattr(r, "event", None) == "record_rate_give_back_failed"
    ]
    assert getattr(failed, "tokens") == 3


async def test_a_pacer_with_held_tokens_leases_in_full_and_keeps_the_rest() -> None:
    held = HeldTokens(_GivenBack(), hold_seconds=60.0)
    bucket = _Bucket()
    bucket.rate = 10.0  # 600/min
    first = JobPacer("k", 600.0, bucket, 3, held=held, sleep=_Sleeps())
    await first.acquire(3)
    assert bucket.asked == [10]  # a full lease, not just the job's 3
    first.finish()
    second = JobPacer("k", 600.0, bucket, 9, held=held, sleep=_Sleeps())
    await second.acquire(5)
    await second.acquire(4)
    # 7 kept from the first job, then a lease for the 2 still missing.
    assert bucket.asked == [10, 10]
    assert (second.tokens, second.sends, second.carried) == (9, 2, 7)
    second.finish()
    second.finish()  # nothing left in hand: nothing more kept
    assert held.take("k", 100)[0] == 8
    await held.close()


async def test_tokens_granted_while_the_limit_is_lifted_are_not_kept() -> None:
    held = HeldTokens(_GivenBack(), hold_seconds=60.0)
    bucket = _Bucket((100, 0.0))  # the limit was lifted: anything asked is granted
    pacer = JobPacer("k", 600.0, bucket, 3, held=held, sleep=_Sleeps())
    await pacer.acquire(3)
    pacer.finish()
    assert held.take("k", 1000) == (0, 0.0)  # uncounted tokens: nothing to give back
    await held.close()


async def test_a_pacer_with_enough_in_hand_leaves_the_workers_tokens_alone() -> None:
    held = HeldTokens(_GivenBack(), hold_seconds=60.0)
    held.keep("k", 5, _now())
    bucket = _Bucket()
    bucket.rate = 10.0  # 600/min
    pacer = JobPacer("k", 600.0, bucket, 20, held=held, sleep=_Sleeps())
    await pacer.acquire(8)  # 5 kept, then a lease of 10: 7 left in hand
    await pacer.acquire(3)  # from what it holds: the worker's tokens are not touched
    assert bucket.asked == [10]
    assert held.take("k", 100) == (0, 0.0)
    pacer.finish()
    assert held.take("k", 100)[0] == 4
    await held.close()


async def test_a_pacer_without_held_tokens_keeps_nothing() -> None:
    pacer, _ = _pacer(_Bucket(), expected=3)
    await pacer.acquire(1)
    pacer.finish()
    assert (pacer.tokens, pacer.sends) == (1, 1)


async def test_give_back_fills_the_bucket_up_to_what_it_holds(db, db_file) -> None:
    RateLimiter(db).ensure_bucket("k", 600.0)  # capacity 10, starts with 1
    RateLimiter(db).ensure_bucket("lifted", 600.0)
    RateLimiter(db).set_bucket_rate("lifted", 0.0)
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    give_back = database_give_back(async_sessionmaker(engine, expire_on_commit=False))
    try:
        await give_back("k", 4)
        await give_back("lifted", 4)  # unlimited: nothing to count
        await give_back("missing", 4)  # the run ended: nothing to do
        db.expire_all()
        tokens = {r.pipeline_name: r.tokens for r in db.query(RateLimitState)}
        assert tokens["k"] == 5.0
        await give_back("k", 40)
        db.expire_all()
        assert db.query(RateLimitState).filter_by(pipeline_name="k").one().tokens == 10.0
        assert (
            db.query(RateLimitState).filter_by(pipeline_name="lifted").one().tokens
            == tokens["lifted"]
        )
    finally:
        await engine.dispose()


async def test_a_workers_jobs_of_one_run_share_a_lease_and_give_back_the_rest(
    worker_db, db_file, monkeypatch
) -> None:
    key = record_bucket_key(PIPE, "e")
    RateLimiter(worker_db).ensure_bucket(key, 6000.0)  # 100/s: leases 100
    worker_db.query(RateLimitState).update({"tokens": 100.0})
    worker_db.add(
        Job(job_id="j2", execution_id="e", job_payload={}, batch_number=1, state="dispatched")
    )
    worker_db.commit()
    _register(monkeypatch, _Sent())
    takes: List[int] = []
    real_take = executor_mod.database_take

    def counting_take(factory: Any) -> Any:
        take = real_take(factory)

        async def counted(k: str, want: int) -> Any:
            takes.append(want)
            return await take(k, want)

        return counted

    monkeypatch.setattr(executor_mod, "database_take", counting_take)
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        assert await executor.execute_job(_payload(6000.0)) is True
        assert await executor.execute_job({**_payload(6000.0), "job_id": "j2"}) is True
    finally:
        await executor.close()  # gives back the 94 the two jobs did not use

    assert takes == [100]  # the second job sent from what the first left
    worker_db.expire_all()
    stats = [j.stats for j in worker_db.query(Job).order_by(Job.job_id)]
    assert [
        (s["record_rate_tokens"], s["record_rate_sends"], s["record_rate_carried"]) for s in stats
    ] == [(3, 1, 0), (3, 1, 3)]
    assert worker_db.query(RateLimitState).one().tokens == pytest.approx(94.0, abs=1.0)


async def test_closing_a_worker_that_never_paced_reads_nothing() -> None:
    executor = WorkerExecutor(database_url="sqlite+aiosqlite:///:memory:")
    await executor.close()
    assert "_held_tokens" not in executor.__dict__


@pytest.mark.parametrize(
    "rpm, count, elapsed, expected_wait",
    [(60, 1, 0.9, 0.1), (600, 100, 0.0, 10.0), (6, 1, 8.0, 2.0)],
)
async def test_pacer_waits_only_for_available_capacity(rpm, count, elapsed, expected_wait):
    now = 0.0

    async def sleep(seconds: float) -> None:
        nonlocal now
        now += seconds

    bucket = record_rate_mod.LocalBucket(rpm, clock=lambda: now)
    await bucket.take("k", 1)
    now += elapsed
    pacer = JobPacer("k", rpm, bucket.take, count, sleep=sleep)
    await pacer.acquire(count)
    assert pacer.wait_seconds == pytest.approx(expected_wait)
    assert pacer.tokens == count


async def test_expired_tokens_cannot_be_spent_before_the_timer_runs() -> None:
    given = _GivenBack()
    held = HeldTokens(given, hold_seconds=1)
    held.keep("k", 3, _now() - 2)
    assert held.take("k", 1) == (0, 0.0)
    await held.close()
    assert given.returned == [("k", 3)]


async def test_progress_reports_actual_sends_at_five_per_minute(caplog):
    caplog.set_level(logging.INFO)
    now = 0.0
    records = [{"private": "never-print-this", "id": i} for i in range(100)]
    dest = _Collect("slices", fail=[2])

    def events(name):
        return [r for r in caplog.records if getattr(r, "event", None) == name]

    async def sleep(seconds: float) -> None:
        nonlocal now
        assert len(events("record_rate_sent")) == pacer.tokens
        now += seconds

    bucket = record_rate_mod.LocalBucket(5, clock=lambda: now)
    pacer = JobPacer("k", 5, bucket.take, 100, sleep=sleep)
    with record_rate_scope(pacer, pacer.progress(records, 0, 100)):
        assert not events("record_rate_sent")
        await dest.send_with_retry(records)
    assert events("record_rate_waiting")
    assert len(dest.calls) == 101
    assert [r.record_positions for r in events("record_rate_sent")] == [[i] for i in range(1, 101)]
    assert now == pytest.approx(1188)
    assert "never-print-this" not in caplog.text


async def test_api_progress_only_after_success(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    records = [{"id": 1}, {"id": 2}]
    dest = ApiDestination(url="http://x/items", per_record=True, retry_config=_NO_WAIT)
    dest.request_budget = RequestBudget(1)
    attempts = []

    async def request(built):
        attempts.append(json.loads(built.body.content)["id"])
        if len(attempts) == 1:
            raise DestinationError("api", "HTTP 503")

    monkeypatch.setattr(dest, "_request", request)
    pacer, _ = _pacer(_Bucket(), rate=5, expected=2)
    with record_rate_scope(pacer, pacer.progress(records, 0, 2)):
        await dest.send_with_retry(records)
    assert attempts == [1, 1, 2]
    assert [
        getattr(r, "record_positions")
        for r in caplog.records
        if getattr(r, "event", None) == "record_rate_sent"
    ] == [[1], [2]]


async def test_worker_hook_sees_success_and_cannot_retry_a_write(
    worker_db, db_file, monkeypatch, caplog
):
    destination = _Sent()
    _register(monkeypatch, destination)
    observed = []

    async def observe(record, name, params):
        assert record in destination.sent
        observed.append((record["id"], name))
        if record["id"] == 1:
            raise RuntimeError("private value")

    monkeypatch.setattr(pipeline_registry.get(PIPE), "on_record_sent", observe, raising=False)
    RateLimiter(worker_db).ensure_bucket(record_bucket_key(PIPE, "e"), 6000)
    assert await _run(db_file, _payload(6000))
    assert observed == [(0, "_Sent"), (1, "_Sent"), (2, "_Sent")]
    assert len(destination.sent) == 3
    assert "private value" not in caplog.text
    assert any(getattr(r, "event", None) == "record_sent_hook_failed" for r in caplog.records)


async def test_hook_skips_failed_requests_and_does_not_leak(monkeypatch):
    observed = []
    attempts = []
    dest = ApiDestination(url="http://x/items", per_record=True, retry_config=_NO_WAIT)
    dest.request_budget = RequestBudget(1)

    async def request(built):
        attempts.append(json.loads(built.body.content)["id"])
        if len(attempts) == 1:
            raise DestinationError("api", "HTTP 503")

    def observe(record, name, params):
        observed.append((record["id"], name, params["tag"]))

    monkeypatch.setattr(dest, "_request", request)
    async with delivery_scope(None, None, SimpleNamespace(on_record_sent=observe)):
        await dest.send_with_retry([{"id": 1}, {"id": 2}], {"tag": "a"})
    await dest.send_with_retry([{"id": 3}])
    assert attempts == [1, 1, 2, 3]
    assert observed == [(1, "ApiDestination", "a"), (2, "ApiDestination", "a")]


async def test_recovery_error_exposes_driver_sqlstate(caplog):
    class Unavailable(RuntimeError):
        orig = SimpleNamespace(sqlstate="57P03")

    error = Unavailable("database unavailable")
    pacer, sleeps = _pacer(_Bucket(error, 1))
    await pacer.acquire(1)
    assert sleeps.slept == [1]
    assert any(getattr(r, "db_sqlstate", None) == "57P03" for r in caplog.records)


async def test_expired_active_lease_rechecks_deleted_bucket():
    bucket = _Bucket(10, None)
    pacer, _ = _pacer(bucket)
    await pacer.acquire(1)
    pacer._held_since -= record_rate_mod.HOLD_SECONDS + 1
    with pytest.raises(RecordRateStopped):
        await pacer.acquire(1)
    assert pacer.tokens == 1 and len(bucket.asked) == 2


async def test_changed_rate_invalidates_worker_surplus():
    held = HeldTokens(_GivenBack())
    held.keep("k", 7, _now(), rate=10)
    assert held.take("k", 1, rate=0.1) == (0, 0.0)
    assert held.take("k", 1) == (0, 0.0)
    await held.close()


async def test_first_failure_interrupts_pending_payments_but_drains_active_requests(monkeypatch):
    started = []
    finished = []
    blocked = asyncio.Event()
    second_started = asyncio.Event()

    class Slow(_Recorder):
        async def acquire(self, n):
            self.acquired.append(n)
            if len(self.acquired) > 2:
                blocked.set()
                await asyncio.Event().wait()

    async def request(built):
        body = json.loads(built.body.content)
        started.append(body)
        await blocked.wait()
        if body == 1:
            await second_started.wait()
            raise DestinationError("api", "bad")
        second_started.set()
        await asyncio.sleep(0)
        finished.append(body)

    dest = ApiDestination(
        url="http://example.test", per_record=True, retry_config=RetryConfig(max_attempts=1)
    )
    dest.request_budget = RequestBudget(4)
    monkeypatch.setattr(dest, "_request", request)
    with record_rate_scope(Slow()), pytest.raises(DestinationError):
        await asyncio.wait_for(dest.send_with_retry([1, 2, 3, 4]), 1)
    assert started == [1, 2] and finished == [2]


async def test_hook_does_not_hold_up_next_send_and_drains_in_order():
    sent = []
    both = asyncio.Event()

    class Destination(_Collect):
        async def send(self, records, metadata=None):
            await super().send(records, metadata)
            if len(self.calls) == 2:
                both.set()

    async def hook(record, name, params):
        await asyncio.wait_for(both.wait(), 1)
        sent.append(record)

    dest = Destination("slices")
    async with delivery_scope(_Recorder(), None, SimpleNamespace(on_record_sent=hook)):
        await dest.send_with_retry([1, 2, 3])
    assert sent == [1, 2, 3]


@pytest.mark.parametrize("cancel", [True, False])
async def test_hook_timeout_or_self_cancellation_does_not_strand_writes(
    monkeypatch, caplog, cancel
):
    from reflowfy.core import delivery

    monkeypatch.setattr(delivery, "HOOK_TIMEOUT_SECONDS", 0.02)
    monkeypatch.setattr(delivery, "HOOK_QUEUE_SIZE", 2)

    async def hook(record, name, params):
        if cancel:
            raise asyncio.CancelledError()
        await asyncio.Event().wait()

    dest = _Collect()

    async def run():
        async with delivery_scope(None, None, SimpleNamespace(on_record_sent=hook)):
            await dest.send_with_retry(list(range(50)))

    await asyncio.wait_for(run(), 1)
    assert len(dest.calls) == 1
    expected = "record_sent_hook_cancelled" if cancel else "record_sent_hook_timeout"
    assert any(getattr(r, "event", None) == expected for r in caplog.records)


async def test_database_refill_hint_avoids_an_empty_query_without_spending_early():
    start = _now()
    grants = [
        token_bucket.Grant(1, 10, observed_at=record_rate_mod.time.monotonic()),
        token_bucket.Grant(1, 10),
    ]

    async def take(key, want):
        return grants.pop(0)

    pacer = JobPacer("k", 600, take, 2)
    await pacer.acquire(1)
    await pacer.acquire(1)
    assert _now() - start >= 0.09
    assert not grants


async def test_a_rate_cut_shrinks_the_pending_slice():
    pacer, sleeps = _pacer(_Bucket((1, 1.0), 1, 1), rate=600, expected=3)
    dest = _Collect("slices")
    with record_rate_scope(pacer):
        await dest.send_with_retry([1, 2, 3])
    assert dest.calls == [[1], [2], [3]]
    assert not sleeps.slept
