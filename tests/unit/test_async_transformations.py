"""Async transformations: awaited on the caller's loop, per-record steps run concurrently.

Covers the async core (``apply_transformations_iteratively_async`` /
``run_job_records_async``), its sync wrappers, ``AsyncTransformation``,
``@transformation`` on an ``async def``, ``@transformation(per_record=True)`` and the worker
path through ``execute_job``.
"""

import asyncio
import contextvars
import time
from typing import Any, Dict, List

import pytest

from reflowfy import (
    AsyncTransformation,
    BaseTransformation,
    RecordTransformation,
    SkipJob,
    SkipRecord,
    TransformationError,
    transformation,
)
from reflowfy.core.async_utils import run_coroutine_sync
from reflowfy.destinations.console import console_destination
from reflowfy.execution.job_runner import run_job_records, run_job_records_async
from reflowfy.execution.transformation_runner import (
    apply_transformations_iteratively_async,
)
from reflowfy.sources.static import StaticSource
from reflowfy.core.record_steps import (
    MAX_SKIP_REASON_LENGTH,
    MAX_SKIP_REASONS,
    OTHER_SKIP_REASON,
    count_skip_reason,
    default_record_concurrency,
    top_skip_reasons,
)
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats

DESTINATION = console_destination()


def apply_transformations_iteratively(*args, **kwargs):
    return run_coroutine_sync(apply_transformations_iteratively_async(*args, **kwargs))


class _Pipeline:
    """Stand-in pipeline: a fixed (or computed) transformation list."""

    name = "ut_async_pipeline"

    def __init__(self, steps: Any, destination: Any = DESTINATION):
        self._steps = steps
        self._destination = destination or console_destination()

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        return self._steps(params) if callable(self._steps) else self._steps

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        return self._destination


@transformation("ut_async_double")
async def double(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    await asyncio.sleep(0)
    return [{**r, "v": r["v"] * 2} for r in records]


@transformation("ut_async_set_flag")
async def set_flag(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    runtime_params["flag"] = True
    return records


@transformation("ut_sync_tag")
def tag(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    return [{**r, "tag": "t"} for r in records]


class Offset(AsyncTransformation):
    name = "ut_async_offset"

    def __init__(self, by: int):
        self.by = by
        self.validated: List[str] = []

    def validate_input(self, records: List[Any]) -> None:
        self.validated.append("in")

    def validate_output(self, records: List[Any]) -> None:
        self.validated.append("out")

    async def apply_async(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        await asyncio.sleep(0)
        return [{**r, "v": r["v"] + self.by} for r in records]


def _records(n: int) -> List[Dict[str, Any]]:
    return [{"id": i, "v": i} for i in range(n)]


class _InFlight:
    """Counts concurrent calls, so a test can check the cap really held."""

    def __init__(self) -> None:
        self.now = 0
        self.peak = 0

    async def hold(self, seconds: float) -> None:
        self.now += 1
        self.peak = max(self.peak, self.now)
        try:
            await asyncio.sleep(seconds)
        finally:
            self.now -= 1


# --------------------------------------------------------------------------------
# Whole-batch async transformations
# --------------------------------------------------------------------------------


def test_an_async_decorated_function_builds_an_async_transformation():
    step = double()
    assert isinstance(step, AsyncTransformation)
    assert not isinstance(step, RecordTransformation)
    assert step.name == "ut_async_double"


async def test_the_async_core_awaits_an_async_transformation():
    out, applied = await apply_transformations_iteratively_async(
        _Pipeline([double()]), _records(3), {}
    )
    assert [r["v"] for r in out] == [0, 2, 4]
    assert [(s.name, s.mode, s.concurrency) for s in applied] == [
        ("ut_async_double", "async", None)
    ]


def test_the_sync_wrapper_gives_the_same_result():
    out, applied = apply_transformations_iteratively(_Pipeline([double()]), _records(3), {})
    assert [r["v"] for r in out] == [0, 2, 4]
    assert applied[0].mode == "async"


async def test_the_sync_wrapper_works_inside_a_running_loop():
    # LocalExecutor.execute runs inside FastAPI's loop: the wrapper must not deadlock.
    out, _ = apply_transformations_iteratively(_Pipeline([double()]), _records(2), {})
    assert [r["v"] for r in out] == [0, 2]


def test_a_subclass_keeps_its_constructor_state_and_runs_its_validation_hooks():
    step = Offset(by=10)
    out, applied = apply_transformations_iteratively(_Pipeline([step]), _records(2), {})
    assert [r["v"] for r in out] == [10, 11]
    assert step.validated == ["in", "out"]
    assert applied[0].mode == "async"


def test_calling_apply_directly_on_an_async_transformation_still_works():
    assert Offset(by=1).apply([{"v": 1}], {}) == [{"v": 2}]


async def test_sync_and_async_steps_mix_and_re_resolution_sees_async_writes():
    def steps(params: Dict[str, Any]) -> List[Any]:
        chain: List[Any] = [set_flag(), tag()]
        if params.get("flag"):
            chain.append(double())  # only revealed once the async step ran
        return chain

    params: Dict[str, Any] = {}
    out, applied = await apply_transformations_iteratively_async(
        _Pipeline(steps), _records(2), params
    )
    assert [s.name for s in applied] == ["ut_async_set_flag", "ut_sync_tag", "ut_async_double"]
    assert [s.mode for s in applied] == ["async", "sync", "async"]
    assert out == [{"id": 0, "v": 0, "tag": "t"}, {"id": 1, "v": 2, "tag": "t"}]
    assert params["flag"] is True


async def test_an_async_failure_is_a_transformation_error_with_the_chain_so_far():
    @transformation("ut_async_boom")
    async def boom(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise KeyError("user_id")

    with pytest.raises(TransformationError) as info:
        await apply_transformations_iteratively_async(_Pipeline([tag(), boom()]), [{"id": 1}], {})
    err = info.value
    assert err.transformation_name == "ut_async_boom"
    assert err.step_index == 1
    assert [s.name for s in err.applied_steps] == ["ut_sync_tag"]
    assert err.culprit_index == 0  # the KeyError heuristic still applies


async def test_skip_job_from_an_async_transformation_drops_the_job():
    @transformation("ut_async_skip")
    async def skip(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise SkipJob("nothing to score")

    params: Dict[str, Any] = {}
    result = await run_job_records_async(StaticSource(_records(2)), _Pipeline([skip()]), params)
    assert result == ([], [], [], None)
    assert params["skip_reason"] == "nothing to score"


# --------------------------------------------------------------------------------
# Per-record transformations
# --------------------------------------------------------------------------------


def test_a_record_transformation_is_built_from_an_async_function():
    @transformation("ut_rec_identity", per_record=True, concurrency=4, timeout=2.5)
    async def identity(record: Any, runtime_params: Any) -> Any:
        return record

    step = identity()
    assert isinstance(step, RecordTransformation)
    assert step.concurrency == 4 and step.timeout == 2.5
    assert step.effective_concurrency() == 4


async def test_per_record_keeps_input_order_and_none_drops_a_record():
    @transformation("ut_rec_order", per_record=True, concurrency=8)
    async def slow_first(record: Any, runtime_params: Any) -> Any:
        # Earlier records finish last, so completion order is the reverse of input.
        await asyncio.sleep(0.002 * (10 - record["id"]))
        return None if record["id"] == 3 else {**record, "seen": True}

    out, applied = await apply_transformations_iteratively_async(
        _Pipeline([slow_first()]), _records(10), {}
    )
    assert [r["id"] for r in out] == [0, 1, 2, 4, 5, 6, 7, 8, 9]
    assert all(r["seen"] for r in out)
    step = applied[0]
    assert (step.mode, step.concurrency, step.records_in, step.records_out) == (
        "per_record",
        8,
        10,
        9,
    )


@pytest.mark.parametrize("cap", [1, 3])
async def test_per_record_never_exceeds_its_concurrency(cap: int):
    flight = _InFlight()

    @transformation(f"ut_rec_cap_{cap}", per_record=True, concurrency=cap)
    async def held(record: Any, runtime_params: Any) -> Any:
        await flight.hold(0.01)
        return record

    started = time.monotonic()
    out, _ = await apply_transformations_iteratively_async(_Pipeline([held()]), _records(9), {})
    assert len(out) == 9
    assert flight.peak == cap
    # 9 records at `cap` at a time take about 9/cap rounds of 10 ms.
    assert time.monotonic() - started >= 0.01 * (9 // cap)


async def test_per_record_runs_concurrently_rather_than_one_by_one():
    @transformation("ut_rec_fast", per_record=True, concurrency=20)
    async def wait(record: Any, runtime_params: Any) -> Any:
        await asyncio.sleep(0.05)
        return record

    started = time.monotonic()
    await apply_transformations_iteratively_async(_Pipeline([wait()]), _records(20), {})
    assert time.monotonic() - started < 0.5  # one by one would be 1 s


async def test_the_first_failing_record_fails_the_step_naming_it_and_cancels_the_rest():
    cancelled: List[int] = []

    @transformation("ut_rec_fail", per_record=True, concurrency=4)
    async def fail_on_2(record: Any, runtime_params: Any) -> Any:
        await asyncio.sleep(0)  # let the whole first batch start
        if record["id"] == 2:
            raise ValueError("bad payload")
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.append(record["id"])
            raise
        return record

    started = time.monotonic()
    with pytest.raises(TransformationError) as info:
        await apply_transformations_iteratively_async(
            _Pipeline([tag(), fail_on_2()]), _records(8), {}
        )
    assert time.monotonic() - started < 5  # did not wait for the sleepers
    err = info.value
    assert err.transformation_name == "ut_rec_fail"
    assert err.culprit_index == 2
    assert err.culprit_record == {"id": 2, "v": 2, "tag": "t"}
    assert err.step_index == 1
    assert isinstance(err.original_error, ValueError)
    assert "record 3: ValueError: bad payload" in str(err)
    # The other records in flight were cancelled; records 4-7 never started.
    assert sorted(cancelled) == [0, 1, 3]


async def test_skip_job_from_one_record_drops_the_whole_job():
    @transformation("ut_rec_skip", per_record=True, concurrency=2)
    async def skip_on_1(record: Any, runtime_params: Any) -> Any:
        if record["id"] == 1:
            raise SkipJob("record 1 is not ready")
        await asyncio.sleep(0.05)
        return record

    params: Dict[str, Any] = {}
    result = await run_job_records_async(
        StaticSource(_records(4)), _Pipeline([skip_on_1()]), params
    )
    assert result == ([], [], [], None)
    assert params["skip_reason"] == "record 1 is not ready"


@transformation("ut_rec_skip_record", per_record=True, concurrency=4)
async def skip_odd(record: Any, runtime_params: Any) -> Any:
    if record["id"] % 2:
        raise SkipRecord("odd id")
    if record["id"] == 4:
        raise SkipRecord("four")
    return record


async def test_skip_record_drops_only_that_record_and_keeps_why():
    params: Dict[str, Any] = {}
    out, applied = await apply_transformations_iteratively_async(
        _Pipeline([skip_odd(), tag()]), _records(7), params
    )
    assert [r["id"] for r in out] == [0, 2, 6]
    step = applied[0]
    assert step.records_skipped == 4
    assert step.skip_reasons == {"odd id": 3, "four": 1}
    assert (step.records_in, step.records_out) == (7, 3)
    assert applied[1].records_skipped == 0 and applied[1].skip_reasons is None
    assert "skip_reason" not in params  # the job itself was not dropped


async def test_none_still_drops_silently_without_a_reason():
    @transformation("ut_rec_none_drop", per_record=True)
    async def drop_all(record: Any, runtime_params: Any) -> Any:
        return None

    out, applied = await apply_transformations_iteratively_async(
        _Pipeline([drop_all()]), _records(3), {}
    )
    assert out == [] and applied[0].records_skipped == 0 and applied[0].skip_reasons == {}


async def test_apply_async_on_its_own_returns_only_the_kept_records():
    assert [r["id"] for r in await skip_odd().apply_async(_records(4), {})] == [0, 2]


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_skip_record_from_a_batch_step_fails_the_job_saying_why(kind: str):
    @transformation(f"ut_batch_skip_record_{kind}")
    def sync_step(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise SkipRecord("not here")

    @transformation(f"ut_batch_skip_record_async_{kind}")
    async def async_step(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise SkipRecord("not here")

    step = sync_step() if kind == "sync" else async_step()
    with pytest.raises(TransformationError) as info:
        await apply_transformations_iteratively_async(_Pipeline([step]), _records(2), {})
    assert f"raised from a {kind} transformation" in str(info.value)
    assert "@transformation(per_record=True)" in str(info.value)
    assert isinstance(info.value.original_error, SkipRecord)


def test_skip_reasons_stay_bounded():
    reasons: Dict[str, int] = {}
    for n in range(MAX_SKIP_REASONS + 5):
        count_skip_reason(reasons, f"reason {n}")
    count_skip_reason(reasons, "reason 0", times=2)
    count_skip_reason(reasons, "x" * (MAX_SKIP_REASON_LENGTH + 50))
    count_skip_reason(reasons, "")
    assert len(reasons) == MAX_SKIP_REASONS + 1
    assert reasons["reason 0"] == 3
    assert reasons[OTHER_SKIP_REASON] == 7  # 5 overflow + the long one + the empty one


def test_top_reasons_names_the_most_frequent():
    assert top_skip_reasons({"a": 1, "b": 5}) == "'b' x5, 'a' x1"
    assert top_skip_reasons({"a": 4, "b": 3, "c": 2, "d": 1}) == "'a' x4, 'b' x3, 'c' x2, +1 more"


async def test_a_record_that_exceeds_its_timeout_fails_the_job():
    @transformation("ut_rec_timeout", per_record=True, timeout=0.05)
    async def hang_on_2(record: Any, runtime_params: Any) -> Any:
        if record["id"] == 2:
            await asyncio.sleep(10)
        return record

    with pytest.raises(TransformationError) as info:
        await apply_transformations_iteratively_async(_Pipeline([hang_on_2()]), _records(3), {})
    assert info.value.culprit_index == 2
    assert isinstance(info.value.original_error, TimeoutError)
    assert "timed out after 0.05s" in str(info.value)


async def test_a_timeout_raised_by_the_authors_own_code_keeps_its_message():
    @transformation("ut_rec_own_timeout", per_record=True)
    async def own_timeout(record: Any, runtime_params: Any) -> Any:
        raise asyncio.TimeoutError("upstream gave up")

    with pytest.raises(TransformationError) as info:
        await apply_transformations_iteratively_async(_Pipeline([own_timeout()]), _records(1), {})
    assert "upstream gave up" in str(info.value)
    assert "timed out after" not in str(info.value)


async def test_a_record_transformation_with_no_records_does_no_work():
    step = _Pooled()
    assert await step.apply_async([], {}) == []
    assert step.events == []  # no client opened for nothing


class _Pooled(RecordTransformation):
    """Opens one shared resource per step, like an HTTP client."""

    name = "ut_rec_pooled"
    concurrency = 3

    def __init__(self, fail_on: int = -1):
        self.fail_on = fail_on
        self.events: List[str] = []
        self.client: Any = None

    async def setup(self, runtime_params: Dict[str, Any]) -> None:
        self.events.append("setup")
        self.client = object()

    async def teardown(self) -> None:
        self.events.append("teardown")

    async def apply_record(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        assert self.client is not None
        if record["id"] == self.fail_on:
            raise RuntimeError("boom")
        return record


async def test_setup_and_teardown_run_once_per_step():
    step = _Pooled()
    out, _ = await apply_transformations_iteratively_async(_Pipeline([step]), _records(7), {})
    assert len(out) == 7
    assert step.events == ["setup", "teardown"]


async def test_teardown_runs_when_a_record_fails():
    step = _Pooled(fail_on=1)
    with pytest.raises(TransformationError):
        await apply_transformations_iteratively_async(_Pipeline([step]), _records(4), {})
    assert step.events == ["setup", "teardown"]


async def test_the_default_hooks_do_nothing():
    @transformation("ut_rec_hooks", per_record=True)
    async def identity(record: Any, runtime_params: Any) -> Any:
        return record

    step = identity()
    assert isinstance(step, RecordTransformation)
    await step.setup({})
    await step.teardown()


def test_a_sync_per_record_step_rejects_concurrency():
    # A plain `def` per record runs one record at a time in a thread.
    with pytest.raises(TypeError, match="needs an `async def`"):

        @transformation("ut_rec_sync", per_record=True, concurrency=4)
        def not_async(record: Any, runtime_params: Any) -> Any:
            return record


@pytest.mark.parametrize(
    "kwargs, message",
    [({"concurrency": 0}, "concurrency must be >= 1"), ({"timeout": 0}, "timeout must be > 0")],
)
def test_record_transformation_rejects_bad_limits(kwargs: Dict[str, Any], message: str):
    with pytest.raises(ValueError, match=message):
        transformation("ut_rec_bad", per_record=True, **kwargs)


def test_concurrency_defaults_to_the_environment(monkeypatch: pytest.MonkeyPatch):
    @transformation("ut_rec_env", per_record=True)
    async def identity(record: Any, runtime_params: Any) -> Any:
        return record

    monkeypatch.delenv("TRANSFORM_CONCURRENCY", raising=False)
    assert identity().effective_concurrency() == 16
    monkeypatch.setenv("TRANSFORM_CONCURRENCY", "4")
    assert identity().effective_concurrency() == 4


@pytest.mark.parametrize("value, message", [("lots", "must be an integer"), ("0", "must be >= 1")])
def test_a_bad_concurrency_setting_is_rejected(
    monkeypatch: pytest.MonkeyPatch, value: str, message: str
):
    monkeypatch.setenv("TRANSFORM_CONCURRENCY", value)
    with pytest.raises(ValueError, match=message):
        default_record_concurrency()


@pytest.mark.parametrize("concurrency", [0, -1, True, 2.5])
def test_a_subclass_with_a_bad_concurrency_is_refused_when_defined(concurrency: Any):
    # 0 started no worker: every record was dropped and the job completed.
    with pytest.raises(ValueError, match="concurrency must be an integer >= 1"):
        type("NoWorkers", (_Keep,), {"concurrency": concurrency})


async def test_a_bad_concurrency_set_on_the_instance_fails_the_step():
    step = _Keep()
    step.concurrency = 0
    with pytest.raises(ValueError, match="_Keep.concurrency: concurrency must be"):
        await step.apply_records([{"id": 1}, {"id": 2}], {})


class _Keep(RecordTransformation):
    async def apply_record(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        return record


# --------------------------------------------------------------------------------
# The caller's event loop stays free
# --------------------------------------------------------------------------------


async def _ticks_while(coro: Any) -> int:
    ticks = 0
    done = False

    async def ticker() -> None:
        nonlocal ticks
        while not done:
            ticks += 1
            await asyncio.sleep(0.01)

    task = asyncio.ensure_future(ticker())
    try:
        await coro
    finally:
        done = True
        await task
    return ticks


class _SleepySync(BaseTransformation):
    name = "ut_sync_sleepy"

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        time.sleep(0.3)  # blocking, like a sync HTTP client
        return records


async def test_a_blocking_sync_transformation_does_not_stall_the_loop():
    ticks = await _ticks_while(
        apply_transformations_iteratively_async(_Pipeline([_SleepySync()]), _records(1), {})
    )
    assert ticks >= 10  # a stalled loop would tick once


async def test_a_blocking_fetch_does_not_stall_the_loop():
    class _SleepySource:
        def fetch(self, runtime_params: Dict[str, Any]) -> List[Any]:
            time.sleep(0.3)
            return _records(1)

    ticks = await _ticks_while(run_job_records_async(_SleepySource(), _Pipeline([]), {}))
    assert ticks >= 10


def test_the_sync_job_runner_runs_async_steps():
    records, transformed, applied, destination = run_job_records(
        StaticSource(_records(2)), _Pipeline([double()], destination=DESTINATION), {}
    )
    assert [r["v"] for r in transformed] == [0, 2]
    assert len(records) == 2 and destination is DESTINATION
    assert applied[0].mode == "async"


_bound: contextvars.ContextVar[str] = contextvars.ContextVar("ut_bound", default="")


async def test_run_coroutine_sync_inside_a_running_loop_keeps_the_context():
    async def read() -> str:
        return _bound.get()

    _bound.set("job-1")
    assert run_coroutine_sync(read()) == "job-1"


def test_run_coroutine_sync_without_a_loop():
    async def answer() -> int:
        return 42

    assert run_coroutine_sync(answer()) == 42


def test_run_coroutine_sync_does_not_chain_its_loop_probe_to_an_error():
    # The job's error was raised inside the probe's `except RuntimeError`, so its
    # traceback opened with "RuntimeError: no running event loop".
    async def fail() -> int:
        raise ValueError("the job's own error")

    with pytest.raises(ValueError, match="the job's own error") as caught:
        run_coroutine_sync(fail())
    assert caught.value.__context__ is None


# --------------------------------------------------------------------------------
# Worker path
# --------------------------------------------------------------------------------


class _Dest:
    def __init__(self) -> None:
        self.sent: List[Any] = []

    async def health_check(self) -> bool:
        return True

    async def send_with_retry(self, records: List[Any], params: Any = None, **_: Any) -> None:
        self.sent.extend(records)

    async def close(self) -> None:
        pass


def _payload(records: List[Any]) -> Dict[str, Any]:
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": "j",
        "pipeline_name": "ut_async_pipeline",
        "source": {"type": "StaticSource", "config": {"records": records}},
        "metadata": {"runtime_params": {}},
    }


@transformation("ut_rec_worker", per_record=True, concurrency=5)
async def enrich(record: Any, runtime_params: Any) -> Any:
    if record.get("fail"):
        raise RuntimeError("users API answered 500")
    await asyncio.sleep(0.01)
    return {**record, "user": f"user-{record['id']}"}


async def _run_worker(monkeypatch: pytest.MonkeyPatch, records: List[Any]) -> Any:
    from reflowfy.core.registry import pipeline_registry

    dest = _Dest()
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: _Pipeline([enrich(), tag()], destination=dest)
    )
    ex = WorkerExecutor(database_url="postgresql://x/y")
    saved: List[JobStats] = []

    async def save(execution_id: str, job_id: str, stats: JobStats) -> None:
        saved.append(stats)

    monkeypatch.setattr(ex, "_update_job_in_db", save)
    ok = await ex.execute_job(_payload(records))
    return ok, dest, saved[-1]


async def test_the_worker_runs_a_per_record_step_and_records_its_time(
    monkeypatch: pytest.MonkeyPatch,
):
    ok, dest, stats = await _run_worker(monkeypatch, [{"id": i} for i in range(10)])
    assert ok is True
    assert [r["user"] for r in dest.sent] == [f"user-{i}" for i in range(10)]
    assert set(stats.transformation_times) == {"ut_rec_worker", "ut_sync_tag"}
    assert stats.records_output == 10


async def test_a_failing_record_fails_the_worker_job_naming_it(monkeypatch: pytest.MonkeyPatch):
    ok, dest, stats = await _run_worker(monkeypatch, [{"id": 0}, {"id": 1, "fail": True}])
    assert ok is False
    assert dest.sent == []
    # Counted under what the step raised, not the wrapper.
    assert stats.error_type == "RuntimeError"
    assert "record 2: RuntimeError: users API answered 500" in stats.error


async def test_the_worker_stores_and_counts_skipped_records(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    from reflowfy.core.registry import pipeline_registry
    from reflowfy.observability import metrics

    dest = _Dest()
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: _Pipeline([skip_odd()], destination=dest)
    )
    ex = WorkerExecutor(database_url="postgresql://x/y")
    saved: List[JobStats] = []

    async def save(execution_id: str, job_id: str, stats: JobStats) -> None:
        saved.append(stats)

    monkeypatch.setattr(ex, "_update_job_in_db", save)
    counter = metrics.records_skipped_total.labels(
        pipeline="ut_async_pipeline", transformation="ut_rec_skip_record"
    )
    before = counter._value.get()

    with caplog.at_level("DEBUG"):
        assert await ex.execute_job(_payload([{"id": i} for i in range(5)])) is True

    assert [r["id"] for r in dest.sent] == [0, 2]
    stats = saved[-1]
    assert stats.records_skipped == 3
    assert stats.to_dict()["record_skip_reasons"] == {"odd id": 2, "four": 1}
    assert counter._value.get() == before + 3
    (skipped,) = [r for r in caplog.records if getattr(r, "event", None) == "records_skipped"]
    assert (getattr(skipped, "transformation"), getattr(skipped, "records_skipped")) == (
        "ut_rec_skip_record",
        3,
    )
    assert "'odd id' x2" in skipped.getMessage()
    (applied,) = [r for r in caplog.records if getattr(r, "event", None) == "transform_applied"]
    assert (getattr(applied, "mode"), getattr(applied, "concurrency")) == ("per_record", 4)


async def test_a_cancellation_lost_by_a_record_still_stops_the_step():
    """Before Python 3.12 ``asyncio.wait_for`` swallows one that lands with its result: the
    step then went on calling the function for the rest of a job that had failed."""
    called: List[int] = []

    @transformation("ut_rec_lost_cancel", per_record=True, concurrency=2)
    async def loses_it(record: Any, runtime_params: Any) -> Any:
        called.append(record["id"])
        if record["id"] == 0:
            await asyncio.sleep(0)
            raise ValueError("bad payload")
        if record["id"] == 1:
            try:
                await asyncio.Event().wait()  # until the cancellation
            except asyncio.CancelledError:
                pass
        return record

    with pytest.raises(TransformationError, match="record 1: ValueError: bad payload"):
        await apply_transformations_iteratively_async(_Pipeline([loses_it()]), _records(50), {})
    assert called == [0, 1]
