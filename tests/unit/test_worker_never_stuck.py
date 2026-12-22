"""Pipeline code that used to hang a worker, kill it, or lose its job's outcome."""

import asyncio
import concurrent.futures
import sys
from typing import Any, List

import pytest

from reflowfy import transformation
from reflowfy.core import async_utils
from reflowfy.core.async_utils import call_hook, run_in_thread
from reflowfy.core.exceptions import (
    ForcedExit,
    PipelineError,
    TransformationError,
    UserCodeError,
    failure_type,
)
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.decorators import destination
from reflowfy.execution.job_runner import run_job_records_async
from reflowfy.sources.base import AsyncSource
from reflowfy.sources.static import StaticSource
from reflowfy.worker.executor import WorkerExecutor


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
        source.fetch = first_missing  # type: ignore[method-assign]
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
    ex.saved = []  # type: ignore[attr-defined]

    async def save(execution_id: str, job_id: str, stats: Any, retry_in: Any = None) -> bool:
        ex.saved.append(stats)  # type: ignore[attr-defined]
        return True

    monkeypatch.setattr(ex, "_update_job_in_db", save)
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
    asyncio.current_task().cancel()  # type: ignore[union-attr]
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
            assert "record 0" in stats.error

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
        with pytest.raises(UserCodeError, match="CancelledError"):
            await call_hook(lambda: leak_cancelled())
        with pytest.raises(UserCodeError, match="SystemExit"):
            await call_hook(leave_async)

    async def test_python_3_10_cannot_tell_so_the_worker_does(self, worker, monkeypatch):
        """No Task.cancelling() there: the step lets the error through, the job still fails."""
        monkeypatch.setattr(async_utils, "_being_cancelled", lambda: True)
        register(monkeypatch, Pipe(transformation("ns_310")(leak_cancelled)))

        assert await worker.execute_job(payload("never_stuck")) is False

        assert worker.saved[0].error_type == "CancelledError"
        monkeypatch.undo()
        monkeypatch.setattr(asyncio, "current_task", lambda: object())
        assert async_utils._being_cancelled() is True


class TestARealStop:
    """The worker's own end still leaves the job to another delivery, as it did."""

    async def test_the_worker_cancelled_leaves_the_row(self, worker, monkeypatch):
        slow = Dest()
        closed: List[int] = []
        monkeypatch.setattr(slow, "send", lambda *_: asyncio.sleep(30))

        async def close() -> None:
            await asyncio.sleep(0.05)
            closed.append(1)

        monkeypatch.setattr(slow, "close", close)
        register(monkeypatch, Pipe(destination=slow))
        for every_task in (False, True):  # asyncio.run's end cancels them all at once
            before = asyncio.all_tasks()
            job = asyncio.ensure_future(worker.execute_job(payload("never_stuck")))
            await asyncio.sleep(0.2)
            for task in (asyncio.all_tasks() - before) if every_task else {job}:
                task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
        assert worker.saved == [] and len(closed) == 2

    def test_the_second_sigterm_ends_the_process(self, worker, monkeypatch):
        async def second_signal(*_: Any) -> None:
            raise ForcedExit(1)

        register(monkeypatch, Pipe(transformation("ns_forced")(second_signal)))
        with pytest.raises(ForcedExit):
            asyncio.run(worker.execute_job(payload("never_stuck")))
        assert worker.saved == []
