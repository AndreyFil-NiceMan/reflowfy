"""Pipeline code that used to hang a worker, kill it, or lose its job's outcome."""

import asyncio
import concurrent.futures
import json
import sys
import threading
import time
import traceback
from types import SimpleNamespace
from typing import Any, List
from unittest.mock import AsyncMock, Mock

import pytest

from reflowfy import transformation
from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.core import async_utils
from reflowfy.core.async_utils import call_hook, run_in_thread
from reflowfy.core.exceptions import (
    ForcedExit,
    JobTimeoutError,
    PipelineError,
    TransformationError,
    UserCodeError,
    failure_type,
)
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.delivery import delivery_scope
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.decorators import destination
from reflowfy.execution.job_runner import run_job_records_async
from reflowfy.observability import process
from reflowfy.observability.metrics import JobOutcome
from reflowfy.sources.base import AsyncSource, BaseSource
from reflowfy.sources.static import StaticSource
from reflowfy.worker import job_store, job_timeout, parking, record_claims
from reflowfy.store.db_errors import is_unreachable
from reflowfy.store.token_bucket import Grant
from reflowfy.worker.consumer import KafkaJobConsumer
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from test_worker_executor_paths import _make_db, _rows


def first_missing(*_: Any) -> Any:
    return next(iter(()))


class Dest(BaseDestination):
    def __init__(self) -> None:
        super().__init__({})
        self.sent: List[Any] = []

    async def send(self, records: Any, metadata: Any = None) -> None:
        self.sent.extend(records)

    async def health_check(self) -> bool:
        return True


class Pipe:
    """A duck-typed pipeline around one step (or none)."""

    name = "never_stuck"

    def __init__(self, *steps: Any, destination: Any = None) -> None:
        self.steps, self.destination = list(steps), destination or Dest()

    def define_transformations(self, records: Any, params: Any) -> Any:
        return self.steps

    def define_destination(self, records: Any, params: Any) -> Any:
        return self.destination


async def run_core(pipeline: Any, source: Any = None) -> Any:
    source = source or StaticSource([{"id": 1}])
    return await asyncio.wait_for(run_job_records_async(source, pipeline, {}), 5)


class TestStopIteration:
    async def test_it_leaves_the_thread_as_an_ordinary_error(self):
        """In the thread, not on the future: Python 3.11 never woke the awaiting job."""
        with pytest.raises(UserCodeError, match="StopIteration") as error:
            await run_in_thread(first_missing)
        assert isinstance(error.value.__cause__, StopIteration)
        assert isinstance(error.value, RuntimeError)
        assert failure_type(error.value) == "StopIteration"
        assert await run_in_thread(int, "7") == 7

    async def test_a_batch_step_fails_naming_the_step(self):
        step = transformation("ns_first")(lambda records, params: first_missing())
        with pytest.raises(TransformationError, match="'ns_first' failed.*StopIteration") as error:
            await run_core(Pipe(step))
        assert failure_type(error.value) == "StopIteration"

    @pytest.mark.parametrize("hook", ["define_transformations", "define_destination"])
    async def test_a_hook_fails_the_job(self, hook, monkeypatch):
        pipeline = Pipe()
        monkeypatch.setattr(pipeline, hook, first_missing)
        with pytest.raises((UserCodeError, PipelineError), match="StopIteration"):
            await run_core(pipeline)
        with pytest.raises(UserCodeError):
            await call_hook(first_missing)

    async def test_a_fetch_fails_the_job(self):
        source = StaticSource([{"id": 1}])
        source.fetch = first_missing
        with pytest.raises(PipelineError, match="source fetch.*StopIteration"):
            await run_core(Pipe(), source)

    async def test_a_per_record_destination_names_the_record(self):
        @destination("ns_route", per_record=True)
        def route(record: Any, params: Any) -> Any:
            return first_missing()

        with pytest.raises(PipelineError, match="ns_route.*record 1 of 1"):
            await run_core(Pipe(destination=route()))


def payload(name: str, records: Any = None, **extra: Any) -> Any:
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": "j",
        "pipeline_name": name,
        "source": {"type": "StaticSource", "config": {"records": records or [{"id": 1}]}},
        "metadata": {"runtime_params": {}},
        **extra,
    }


@pytest.fixture
def worker(monkeypatch) -> Any:
    """A worker whose job row is a list of the stats it would write."""
    ex = WorkerExecutor(database_url="postgresql://x/y")
    ex.saved = []

    async def save(
        execution_id: str, job_id: str, stats: Any, retry_in: Any = None
    ) -> job_store.JobWrite:
        ex.saved.append(stats)
        return job_store.JobWrite.SAVED

    monkeypatch.setattr(ex, "_save_outcome", save)
    return ex


def register(monkeypatch: Any, pipeline: Any) -> Any:
    monkeypatch.setitem(pipeline_registry._pipelines, pipeline.name, pipeline)
    return pipeline


async def leak_cancelled(*_: Any, **__: Any) -> Any:
    helper = asyncio.ensure_future(asyncio.sleep(5))
    await asyncio.sleep(0)
    helper.cancel()
    await helper


def cancelled_lookups(*_: Any) -> Any:
    future: Any = concurrent.futures.Future()
    future.cancel()
    return future.result()


def leave(*_: Any, **__: Any) -> Any:
    sys.exit("bad config")


async def leave_async(*_: Any, **__: Any) -> Any:
    leave()


def interrupt(*_: Any) -> Any:
    raise KeyboardInterrupt


async def leaked_cancel_of_this_task(*_: Any) -> Any:
    asyncio.current_task().cancel()
    await asyncio.sleep(1)


class Unusual(BaseException):
    pass


async def unusual(*_: Any) -> Any:
    raise Unusual("not an Exception")


BATCH = [
    (cancelled_lookups, "CancelledError"),
    (leave, "SystemExit"),
    (interrupt, "KeyboardInterrupt"),
    (leak_cancelled, "CancelledError"),
    (leave_async, "SystemExit"),
    (leaked_cancel_of_this_task, "CancelledError"),
    (unusual, "Unusual"),
]


@pytest.fixture(params=["this Python", "3.10"])
def cancelling(request, monkeypatch) -> None:
    """Python 3.10 has no ``Task.cancelling()``."""
    if request.param == "3.10":
        monkeypatch.setattr(async_utils, "_KNOWS_CANCELLING", False)


@pytest.mark.usefixtures("cancelling")
class TestTheWorkerOutlivesTheCode:
    @pytest.mark.parametrize("fn, error_type", BATCH, ids=lambda v: getattr(v, "__name__", v))
    async def test_a_batch_step_fails_its_job_only(self, worker, monkeypatch, fn, error_type):
        step = transformation(f"ns_batch_{fn.__name__}")(fn)
        good = Pipe()
        good.name = "ns_good"
        register(monkeypatch, good)
        register(monkeypatch, Pipe(step))

        assert await worker.execute_job(payload("never_stuck")) is False
        assert await worker.execute_job(payload("ns_good")) is True

        failed, done = worker.saved
        assert (failed.stored_state, failed.error_type) == ("failed", error_type)
        assert error_type in failed.error and error_type in failed.error_traceback
        assert done.stored_state == "completed"

    @pytest.mark.parametrize("fn", [leak_cancelled, leave_async, leave])
    @pytest.mark.parametrize("on_error", ["fail", "skip"])
    async def test_a_per_record_step(self, worker, monkeypatch, fn, on_error):
        is_async = asyncio.iscoroutinefunction(fn)
        knobs = {"timeout": 5} if is_async and on_error == "fail" else {}
        step = transformation(
            f"ns_rec_{fn.__name__}_{on_error}", per_record=True, on_error=on_error, **knobs
        )(fn)
        register(monkeypatch, Pipe(step))
        kind = "CancelledError" if fn is leak_cancelled else "SystemExit"

        ok = await worker.execute_job(payload("never_stuck"))

        (stats,) = worker.saved
        if on_error == "skip":
            assert ok is True and stats.record_skip_reasons == {kind: 1}
        else:
            assert (ok, stats.error_type) == (False, kind)
            assert "record 1" in stats.error

    @pytest.mark.parametrize("fn", [leak_cancelled, leave_async])
    @pytest.mark.parametrize("where", ["send", "health_check", "close"])
    async def test_a_destination(self, worker, monkeypatch, fn, where):
        """Alone, and as one of several (each sent in a task of its own)."""
        kind = "CancelledError" if fn is leak_cancelled else "SystemExit"

        class Broken(Dest):
            pass

        setattr(Broken, where, fn)
        for target in (Broken(), [Broken(), Dest()]):
            register(monkeypatch, Pipe(destination=target))
            ok = await worker.execute_job(payload("never_stuck"))
            if where == "close":
                assert ok is True and worker.saved[-1].stored_state == "completed"
            else:
                assert (ok, worker.saved[-1].error_type) == (False, kind)

    async def test_a_per_record_destination_and_an_async_fetch(self, worker, monkeypatch):
        for fn, knobs in ((leak_cancelled, {}), (leave_async, {"timeout": 5}), (leave, {})):
            route = destination(f"ns_to_{fn.__name__}", per_record=True, **knobs)(fn)
            register(monkeypatch, Pipe(destination=route()))
            assert await worker.execute_job(payload("never_stuck")) is False
            assert "record 1 of 1" in worker.saved[-1].error

        class Src(AsyncSource):
            async def fetch_async(self, params: Any, limit: Any = None) -> Any:
                return await leak_cancelled()

            def fetch(self, params: Any, limit: Any = None) -> Any:
                raise NotImplementedError

            def health_check(self) -> bool:
                return True

        with pytest.raises(PipelineError, match="source fetch.*CancelledError"):
            await run_core(Pipe(), Src({}))

    async def test_a_hook_that_returns_a_coroutine(self):
        with pytest.raises(UserCodeError, match="CancelledError") as raised:
            await call_hook(lambda: leak_cancelled())
        assert "in leak_cancelled" in "".join(traceback.format_exception(raised.value))
        with pytest.raises(UserCodeError, match="SystemExit"):
            await call_hook(leave_async)


@pytest.mark.usefixtures("cancelling")
class TestARealStop:
    """The worker's own end still leaves the job to another delivery, as it did."""

    async def test_the_worker_cancelled_leaves_the_row(self, worker, monkeypatch):
        slow = Dest()
        closed: List[int] = []
        sending = asyncio.Event()

        async def send(*_: Any) -> None:
            sending.set()
            await asyncio.sleep(30)

        monkeypatch.setattr(slow, "send", send)

        async def close() -> None:
            await asyncio.sleep(0.05)
            closed.append(1)

        monkeypatch.setattr(slow, "close", close)
        register(monkeypatch, Pipe(destination=slow))
        for every_task in (False, True):  # asyncio.run's end cancels them all at once
            before = asyncio.all_tasks()
            job = asyncio.ensure_future(worker.execute_job(payload("never_stuck")))
            await asyncio.wait_for(sending.wait(), 5)  # there is a destination to close
            sending.clear()
            for task in (asyncio.all_tasks() - before) if every_task else {job}:
                task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
        assert worker.saved == [] and len(closed) == 2

    async def test_a_stop_ends_a_sent_callback_that_waits(self, caplog):
        """Told apart from a callback that cancels itself: that only ends the callbacks."""
        waiting = asyncio.Event()

        async def hook(*_: Any) -> None:
            waiting.set()
            await asyncio.Event().wait()

        async def deliver() -> None:
            async with delivery_scope(None, None, SimpleNamespace(on_record_sent=hook)):
                await Dest().send_with_retry([{"id": 1}])

        delivery = asyncio.ensure_future(deliver())
        await asyncio.wait_for(waiting.wait(), 5)
        delivery.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(delivery, 5)
        assert "record_sent_hook_cancelled" not in [getattr(r, "event", "") for r in caplog.records]

    def test_the_second_sigterm_ends_the_process(self, worker, monkeypatch):
        async def second_signal(*_: Any) -> None:
            raise ForcedExit(1)

        register(monkeypatch, Pipe(transformation("ns_forced")(second_signal)))
        with pytest.raises(ForcedExit):
            asyncio.run(worker.execute_job(payload("never_stuck")))
        assert worker.saved == []


@pytest.fixture
async def rows(tmp_path) -> Any:
    """A SQLite database with one dispatched job ``j``: ``(url, read_row)``."""
    url = await _make_db(tmp_path, {"j": "dispatched"})

    async def read() -> Any:
        return (await _rows(url))["j"]

    return url, read


@pytest.fixture
async def on_db(rows) -> Any:
    ex = WorkerExecutor(database_url=rows[0])
    yield ex
    await ex.close()


def outage(worker: Any, monkeypatch: Any) -> Any:
    """``down[0] = n``: the next n sessions the worker opens cannot reach the database."""
    down = [0]
    real = worker._async_session

    def session() -> Any:
        if down[0]:
            down[0] -= 1
            raise ConnectionRefusedError("postgres is restarting")
        return real()

    monkeypatch.setattr(worker, "_async_session", session)
    monkeypatch.setattr(job_store.random, "uniform", lambda low, high: 0.01)
    return down


async def test_a_limited_job_whose_claim_fails_is_left_to_its_lease(worker, monkeypatch):
    """No proof it owns the job, so it does not write a failure on the row either."""
    monkeypatch.setattr(worker, "_claim_job", AsyncMock(side_effect=RuntimeError("no execution")))
    job = payload("never_stuck")
    job["metadata"]["record_rate_limit"] = 60
    assert await worker.execute_job(job) is False
    assert worker.saved == []


def test_a_connect_timeout_is_an_outage_on_every_python():
    assert is_unreachable(asyncio.TimeoutError())
    assert not is_unreachable(ValueError())


@pytest.mark.real_claim
class TestPostgresAway:
    async def test_the_claim_waits_so_the_job_is_sent_once(self, on_db, rows, monkeypatch):
        """It used to run unclaimed: sent, not recorded, sent again an hour later."""
        down = outage(on_db, monkeypatch)
        dest = Dest()
        register(monkeypatch, Pipe(destination=dest))
        down[0] = 3

        assert await on_db.execute_job(payload("never_stuck")) is True
        row = await rows[1]()
        assert (row.state, row.attempts, dest.sent) == ("completed", 1, [{"id": 1}])

        assert await on_db.execute_job(payload("never_stuck")) is True  # delivered again
        assert dest.sent == [{"id": 1}]

    async def test_the_outcome_waits(self, on_db, rows, monkeypatch):
        down = outage(on_db, monkeypatch)
        dest = Dest()

        async def send(records: Any, metadata: Any = None) -> None:
            dest.sent.extend(records)
            down[0] = 9  # longer than the old three retries

        monkeypatch.setattr(dest, "send", send)
        register(monkeypatch, Pipe(destination=dest))

        assert await on_db.execute_job(payload("never_stuck")) is True
        assert (await rows[1]()).state == "completed"

    async def test_a_write_whose_answer_was_lost_counts_as_saved(self, on_db, rows, monkeypatch):
        outage(on_db, monkeypatch)
        real, writes = on_db._write_job_row, []

        async def write(*args: Any, **kwargs: Any) -> Any:
            writes.append(await real(*args, **kwargs))
            if len(writes) == 1:
                raise ConnectionResetError("after the commit")
            return writes[-1]

        monkeypatch.setattr(on_db, "_write_job_row", write)
        register(monkeypatch, Pipe())

        assert await on_db.execute_job(payload("never_stuck")) is True
        assert writes == [job_store.JobWrite.SAVED] * 2

    async def test_a_stopping_worker_leaves_the_message(self, on_db, rows, monkeypatch):
        """SIGTERM while PostgreSQL is away: the job is not run, its message not committed."""
        down = outage(on_db, monkeypatch)
        monkeypatch.setattr(on_db, "_stop_db_wait_seconds", 0.0)
        dest = Dest()
        register(monkeypatch, Pipe(destination=dest))
        consumer = KafkaJobConsumer(KafkaSettings("k:1", "t"), database_url=rows[0])
        consumer.executor, consumer.consumer = on_db, AsyncMock()
        count = Mock()
        monkeypatch.setattr(on_db, "record_job_metrics", count)
        down[0] = 1000

        message = SimpleNamespace(value=json.dumps(payload("never_stuck")).encode())
        delivery = asyncio.ensure_future(consumer._process_message(message))
        await asyncio.sleep(0.1)
        assert not delivery.done()  # waits, for as long as it takes
        consumer.request_stop()
        await asyncio.wait_for(delivery, 5)

        consumer.consumer.commit.assert_not_awaited()
        count.assert_not_called()
        down[0] = 0
        assert dest.sent == [] and (await rows[1]()).state == "dispatched"

    async def test_a_stopping_worker_gives_up_on_an_outcome(self, on_db, monkeypatch):
        down = outage(on_db, monkeypatch)
        monkeypatch.setattr(on_db, "_stop_db_wait_seconds", 0.05)
        on_db.stopping = True
        down[0] = 1000
        stats = JobStats()
        assert await on_db._save_outcome("e", "j", stats) is job_store.JobWrite.UNSAVED


@pytest.mark.real_claim
class TestCharactersPostgresRefuses:
    async def test_a_nul_in_the_error_does_not_lose_the_failure(self, on_db, rows, monkeypatch):
        def bad(records: Any, params: Any) -> Any:
            raise ValueError("bad byte \x00 in 'na\x00me'")

        register(monkeypatch, Pipe(transformation("bad_byte")(bad)))
        assert await on_db.execute_job(payload("never_stuck")) is False
        row = await rows[1]()
        assert row.state == "failed" and "bad byte  in" in row.error_message
        assert "\x00" not in row.error_message + row.error_traceback + json.dumps(row.stats)
        assert "\\u0000" not in json.dumps(row.stats)


def seen_threads(monkeypatch: Any, module: Any, name: str) -> Any:
    """The threads ``module.name`` is called on from here."""
    threads, real = set(), getattr(module, name)

    def spy(*args: Any, **kwargs: Any) -> Any:
        threads.add(threading.current_thread())
        return real(*args, **kwargs)

    monkeypatch.setattr(module, name, spy)
    return threads


@pytest.mark.real_claim
class TestLargeRecordsLeaveTheLoopFree:
    async def test_hashing_runs_in_a_thread(self, on_db, monkeypatch):
        """200 records of 5 MB held up the Kafka heartbeat for 15 s."""
        threads = seen_threads(monkeypatch, record_claims, "compute_record_hash")
        monkeypatch.setattr(
            record_claims,
            "claim_record_hashes",
            AsyncMock(side_effect=lambda _, hashes, __: hashes),
        )
        register(monkeypatch, Pipe())
        assert await on_db.execute_job(payload("never_stuck", dedup_check=True)) is True
        assert threads and threading.main_thread() not in threads

    async def test_a_parked_plan_is_encoded_and_read_in_threads(self, on_db, rows, monkeypatch):
        token = JobStats()
        assert await on_db._claim_job("j", token) is None
        plan = parking.ParkPlan([{"i": (1, 2)}, {"i": 2}], {"p": 1}, [])
        encoded = seen_threads(monkeypatch, parking, "encode_json")
        assert await on_db._save_park_plan("j", token.claim_token, plan) is True
        assert threading.main_thread() not in encoded
        assert (await rows[1]()).parked_records == plan.saved  # once, not as a JSON string
        assert plan.saved["records"] == [{"i": [1, 2]}, {"i": 2}]

        monkeypatch.setattr(job_store, "LARGE_JSON_CHARS", 10)
        decoded = seen_threads(monkeypatch, parking, "decode_json")
        back = await on_db._load_park_plan("j")
        assert back.records == plan.saved["records"] and back.runtime_params == {"p": 1}
        assert decoded and threading.main_thread() not in decoded

    def test_encoding_is_what_json_dumps_writes(self):
        value = {"records": [{"a": 1}, "x"], "none": [], "params": {"é": None}, "n": None}
        text, back = job_store.encode_json(value)
        assert text == json.dumps(value) and back == value
        assert job_store.decode_json(text) == value and job_store.decode_json("{}") == {}
        with pytest.raises(ValueError):
            job_store.encode_json({"records": [float("nan")]})


class TestTheTimeLimit:
    @pytest.mark.parametrize("raw, seconds", [("", 0.0), (" 0 ", 0.0), ("1.5", 1.5)])
    def test_the_setting(self, monkeypatch, raw, seconds):
        monkeypatch.setenv("JOB_TIMEOUT_SECONDS", raw)
        assert job_timeout.job_timeout_seconds() == seconds

    @pytest.mark.parametrize("raw", ["ten", "-1", "nan", "inf"])
    def test_a_bad_setting_is_refused(self, monkeypatch, raw):
        monkeypatch.setenv("JOB_TIMEOUT_SECONDS", raw)
        with pytest.raises(ValueError, match="JOB_TIMEOUT_SECONDS must be a number"):
            job_timeout.job_timeout_seconds()

    def test_the_clock_leaves_overlapping_waits_out(self, monkeypatch):
        now = [100.0]
        monkeypatch.setattr(job_timeout.time, "monotonic", lambda: now[0])
        clock = job_timeout.JobClock()
        now[0] += 1
        with clock.paused():
            now[0] += 10
            with clock.paused():
                now[0] += 10
            now[0] += 10
            assert clock.elapsed() == 1
        now[0] += 2
        assert clock.elapsed() == 3
        with job_timeout.not_counted():  # no job: nothing to stop
            pass

    async def test_no_limit_by_default(self, worker, monkeypatch):
        register(monkeypatch, Pipe())
        assert await worker.execute_job(payload("never_stuck")) is True
        assert worker._job_threads is None and not await worker.is_stuck()


@pytest.fixture
def release() -> Any:
    """Set at the end, so a thread a test left waiting goes away."""
    event = threading.Event()
    yield event
    event.set()


@pytest.fixture
def limit(on_db, monkeypatch) -> Any:
    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "0.3")
    monkeypatch.setattr(job_timeout, "THREAD_GRACE_SECONDS", 0.2)
    monkeypatch.setattr(job_timeout, "CANCEL_GRACE_SECONDS", 0.3)
    return on_db


@pytest.fixture
def hanging(monkeypatch) -> Any:
    """Called by a job's code where it hangs: the limit counts from there. Counted from the
    job's start, a loaded machine used it all up before the job got to that code."""
    since: List[float] = []
    monkeypatch.setattr(
        job_timeout.JobClock,
        "elapsed",
        lambda _: time.monotonic() - since[0] if since else 0.0,
    )
    return lambda: since.append(time.monotonic())


@pytest.mark.real_claim
class TestAJobThatNeverReturns:
    async def test_a_hung_thread_fails_the_job_and_ends_the_worker(
        self, limit, rows, monkeypatch, release, caplog, hanging
    ):
        def hang(*_: Any) -> Any:
            hanging()
            release.wait()

        register(monkeypatch, Pipe(transformation("ns_hang")(hang)))
        exits: List[int] = []
        monkeypatch.setattr(process, "leave", exits.append)
        kafka = AsyncMock()
        message = SimpleNamespace(value=json.dumps(payload("never_stuck")).encode())
        kafka.getmany.return_value = {"p": [message]}
        monkeypatch.setattr("reflowfy.worker.consumer.AIOKafkaConsumer", lambda *_, **__: kafka)
        consumer = KafkaJobConsumer(KafkaSettings("k:1", "t"))
        consumer.executor = limit

        with caplog.at_level("INFO"):
            await asyncio.wait_for(consumer.start(), 10)

        row = await rows[1]()
        assert row.state == "failed" and "more than 0.3s (JOB_TIMEOUT_SECONDS)" in row.error_message
        assert row.stats["error_type"] == "JobTimeoutError"
        kafka.commit.assert_awaited_once()  # recorded, so not to be run again
        kafka.stop.assert_awaited_once()
        assert exits == [1] and kafka.getmany.await_count == 1
        events = {getattr(r, "event", None): r for r in caplog.records}
        assert "worker_stuck_exit" in events
        assert "release.wait()" in events["job_timed_out"].stuck_at

    async def test_a_lookup_that_hangs_in_the_fetch_threads_ends_the_worker(
        self, limit, rows, monkeypatch, release, caplog, hanging
    ):
        """``fetch_async`` of a sync source reads in a pool of its own: each hung lookup kept
        one of its threads for ever, until no job's lookup could start any more."""

        class Hung(BaseSource):
            def fetch(self, params: Any, limit: Any = None) -> Any:
                hanging()
                release.wait()
                return []

            def health_check(self) -> bool:
                return True

        async def look_up(records: Any, params: Any) -> Any:
            return await Hung({}).fetch_async(params)

        register(monkeypatch, Pipe(transformation("ns_hung_lookup")(look_up)))
        with caplog.at_level("ERROR"):
            assert await limit.execute_job(payload("never_stuck")) is False
        assert (await rows[1]()).stats["error_type"] == "JobTimeoutError"
        (timed_out,) = [r for r in caplog.records if getattr(r, "event", "") == "job_timed_out"]
        assert timed_out.busy_threads == 1 and "release.wait()" in timed_out.stuck_at
        assert await limit.is_stuck()
        release.set()
        assert not await limit.is_stuck()  # its thread is idle in the pool again

    async def test_a_dropped_job_that_runs_out_of_time_is_failed(self, limit, monkeypatch):
        """Dropped with SkipJob, then given up while that was being written: it was stored as
        completed, with the timeout as its error, and /retry-failed left it out."""
        stats = JobStats()
        stats.ending = JobOutcome.SKIPPED
        stored: List[str] = []

        async def finish(*_: Any) -> None:
            stored.append(stats.stored_state)

        monkeypatch.setattr(limit, "_finish_failed_job", finish)
        stats.claim_token = "t"
        error = JobTimeoutError("more than 1s")
        await limit._record_failure({}, stats, "e", "j", "never_stuck", error)
        assert stored == ["failed"] and stats.outcome is JobOutcome.FAILED

    async def test_an_async_step_is_cancelled_and_the_worker_goes_on(
        self, limit, rows, monkeypatch, hanging
    ):
        async def hang(*_: Any) -> Any:
            hanging()
            await asyncio.Event().wait()

        dest = Dest()
        register(monkeypatch, Pipe(transformation("ns_hang_async")(hang), destination=dest))
        assert await limit.execute_job(payload("never_stuck")) is False
        assert (await rows[1]()).state == "failed" and dest.sent == []
        assert not await limit.is_stuck()

    async def test_job_retry_decides_as_for_any_error(self, limit, rows, monkeypatch, hanging):
        async def hang(*_: Any) -> Any:
            hanging()
            await asyncio.Event().wait()

        register(monkeypatch, Pipe(transformation("ns_hang_retry")(hang)))
        job = payload("never_stuck")
        job["metadata"]["job_retry"] = JobRetryConfig(max_retries=1).to_dict()
        assert await limit.execute_job(job) is False
        row = await rows[1]()
        assert row.state == "pending" and row.stats["error_history"]

    async def test_a_step_that_ignores_being_cancelled(
        self, limit, rows, monkeypatch, release, hanging
    ):
        async def stubborn(*_: Any) -> Any:
            hanging()
            while not release.is_set():
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    pass

        register(monkeypatch, Pipe(transformation("ns_stubborn")(stubborn)))
        assert await limit.execute_job(payload("never_stuck")) is False
        assert (await rows[1]()).state == "failed"
        assert await limit.is_stuck()

    async def test_a_hung_cleanup_does_not_undo_a_saved_outcome(
        self, limit, rows, monkeypatch, hanging
    ):
        async def close() -> None:
            hanging()
            await asyncio.Event().wait()

        dest = Dest()
        monkeypatch.setattr(dest, "close", close)
        register(monkeypatch, Pipe(destination=dest))
        assert await limit.execute_job(payload("never_stuck")) is True
        assert (await rows[1]()).state == "completed"

    async def test_waiting_for_tokens_does_not_count(self, limit, rows, monkeypatch):
        """The job's clock stands still in its turn for tokens and until there are some."""
        monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "60")
        monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
        monkeypatch.setattr(limit, "_record_rate_now", AsyncMock(return_value=60.0))
        grants = iter([0, 1])
        waits: List[Any] = []
        sleep = asyncio.sleep

        async def timed_sleep(seconds: float) -> None:
            clock = job_timeout.job_clock.get()
            before = clock and clock.elapsed()
            await sleep(seconds)
            if clock:
                waits.append((before, clock.elapsed()))

        async def take(key: str, want: int) -> Grant:
            await asyncio.sleep(0.05)  # its turn in the queue
            return Grant(next(grants), 1.0, 0.0)

        monkeypatch.setattr("reflowfy.worker.executor.database_take", lambda _: take)
        monkeypatch.setattr(asyncio, "sleep", timed_sleep)
        dest = Dest()
        register(monkeypatch, Pipe(destination=dest))
        assert await limit.execute_job(payload("never_stuck")) is True
        assert dest.sent == [{"id": 1}] and (await rows[1]()).state == "completed"
        assert len(waits) == 3  # its turn, the wait for a token, its turn again
        assert all(after == pytest.approx(before, abs=1e-6) for before, after in waits)
