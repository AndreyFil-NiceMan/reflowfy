"""record_rate_limit: records per minute, every worker together, applied as records are sent.

Resolution and persistence on the manager, the shared bucket (``store.token_bucket``), the
worker's pacer (``execution.record_rate``), how each destination takes its tokens, and the
worker: stats, logs, the metric, and a job that stops when its execution ends mid-send.
"""

import asyncio
import logging
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.exceptions import DestinationError, PipelineError
from reflowfy.core.record_rate import (
    RecordRateNotSupported,
    RecordRateStopped,
    current_pacer,
    first_attempts,
    pay_once,
    record_rate_scope,
)
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.retry import RetryConfig
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.destinations.api import ApiDestination
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.destinations.fan_out import fan_out
from reflowfy.destinations.kafka import KafkaDestination
from reflowfy.destinations.pipeline import PipelineDestination
from reflowfy.execution import record_rate as record_rate_mod
from reflowfy.execution.record_rate import JobPacer, database_take, max_poll_seconds
from reflowfy.observability import metrics
from reflowfy.reflow_manager import lifecycle
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.reflow_manager.rate_limiter import RateLimiter, resolve_record_rate_limit
from reflowfy.sources.static import StaticSource
from reflowfy.store import token_bucket
from reflowfy.store.models import Base, Execution, Job, RateLimitState
from reflowfy.store.token_bucket import record_bucket_key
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
    _execution(db, "completed")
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
    assert _buckets(db) == {}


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


# ----- store.token_bucket ------------------------------------------------------------------------


def test_refill_accrues_and_is_capped() -> None:
    start = token_bucket.utc_now()
    later = start.replace(microsecond=0)
    assert token_bucket.refill(1.0, later, later, 10.0, 10.0) == 1.0
    assert token_bucket.refill(1.0, later, later + timedelta(seconds=0.5), 10.0, 10.0) == 6.0
    assert token_bucket.refill(1.0, later, later + timedelta(seconds=5), 10.0, 10.0) == 10.0
    assert token_bucket.refill(1.0, later, later - timedelta(seconds=5), 10.0, 10.0) == 1.0


async def test_take_grants_what_it_holds_and_says_when_the_bucket_is_gone(db, db_file) -> None:
    RateLimiter(db).ensure_bucket("k", 60.0)  # 1 token/s, starts with 1, capacity 1
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    take = database_take(async_sessionmaker(engine, expire_on_commit=False))
    try:
        assert await take("k", 5) == 1  # a partial grant
        assert await take("k", 5) == 0  # empty until a token accrues
        assert await take("missing", 1) is None
    finally:
        await engine.dispose()


# ----- the worker's pacer ------------------------------------------------------------------------


class _Bucket:
    """A fake shared bucket: grants from ``grants`` in turn (None: gone; an exception: raised)."""

    def __init__(self, *grants: Any) -> None:
        self.grants: List[Any] = list(grants)
        self.asked: List[int] = []

    async def __call__(self, key: str, want: int) -> Optional[int]:
        self.asked.append(want)
        grant = self.grants.pop(0) if self.grants else want
        if isinstance(grant, BaseException):
            raise grant
        return grant if grant is None else min(grant, want)


class _Sleeps:
    def __init__(self) -> None:
        self.slept: List[float] = []

    async def __call__(self, seconds: float) -> None:
        self.slept.append(seconds)


def _pacer(bucket: _Bucket, rate: float = 600.0, expected: int = 100) -> "tuple[JobPacer, _Sleeps]":
    sleeps = _Sleeps()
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

    async def request(url: str, body: Any, params: Any, headers: Any = None) -> None:
        calls.append(body)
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


async def test_a_fan_out_takes_a_token_per_record_and_destination() -> None:
    a, b, recorder = _Collect(tag="a"), _Collect(tag="b"), _Recorder()
    with record_rate_scope(recorder):
        await fan_out(a, b).send_with_retry([{"id": 1}, {"id": 2}])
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


def _register(monkeypatch, destination: BaseDestination) -> None:
    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [],
        define_destination=lambda records, params: destination,
    )
    monkeypatch.setattr(pipeline_registry, "get", lambda name: pipe)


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
    cancelled = metrics.jobs_processed_total.labels(pipeline=PIPE, status="cancelled")
    before = cancelled._value.get()

    assert await _run(db_file, _payload(600.0)) is True

    assert destination.sent == []
    job = _job(worker_db)
    assert job.state == "cancelled"
    assert "execution ended" in (job.error_message or "")
    assert cancelled._value.get() == before + 1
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
