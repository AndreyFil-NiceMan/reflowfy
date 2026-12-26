"""``timeout=`` on a whole-batch ``async def`` step, and the warning for a step that blocks.

A timeout can only stop an ``await``. Code that blocks runs to its end, and the records
waiting beside it time out in its place: the step is named in a warning and in the job's row.
"""

import asyncio
import logging
import time
from typing import Any, Dict, List

import pytest

from reflowfy import (
    AsyncTransformation,
    RetryConfig,
    SkipJob,
    SkipRecord,
    TransformationError,
    transformation,
)
from reflowfy.core import async_utils, start_buffer
from reflowfy.execution.transformation_runner import (
    AppliedStep,
    add_pass,
    apply_transformations_iteratively_async,
)
from reflowfy.worker.job_stats import add_steps, step_entry

LOGGER = "reflowfy.execution.transformation_runner"


class _Pipeline:
    name = "ut_timeout_pipeline"

    def __init__(self, *steps: Any):
        self._steps = list(steps)

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        return self._steps


def _records(count: int) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(1, count + 1)]


async def _apply(step: Any, count: int = 4) -> Any:
    return await apply_transformations_iteratively_async(_Pipeline(step), _records(count), {})


@pytest.fixture
def warnings(monkeypatch, caplog):
    """The blocking warnings logged so far, whatever another test did to the logger."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    caplog.set_level(logging.WARNING)
    return lambda: [
        r for r in caplog.records if getattr(r, "event", None) == "step_blocks_event_loop"
    ]


class TestBatchTimeout:
    async def test_a_batch_past_its_timeout_fails_the_job(self):
        @transformation("ut_to_batch_late", timeout=0.05)
        async def late(records: Any, runtime_params: Any) -> Any:
            await asyncio.sleep(30)
            return records

        started = time.monotonic()
        with pytest.raises(TransformationError, match="TimeoutError: timed out after 0.05s") as e:
            await _apply(late)
        assert time.monotonic() - started < 5
        assert e.value.transformation_name == "ut_to_batch_late"

    async def test_a_batch_within_it_gets_its_options_and_returns(self):
        @transformation("ut_to_batch_ok", timeout=30)
        async def tag(records: Any, runtime_params: Any, *, value: str) -> Any:
            return [{**r, "tag": value} for r in records]

        records, _ = await _apply(tag(value="x"), 1)
        assert records == [{"id": 1, "tag": "x"}]

    async def test_every_attempt_gets_the_full_timeout(self):
        calls: List[int] = []

        @transformation(
            "ut_to_batch_retry",
            timeout=0.2,
            retry=RetryConfig(max_attempts=2, min_wait_seconds=0.01, max_wait_seconds=0.01),
        )
        async def late_once(records: Any, runtime_params: Any) -> Any:
            calls.append(len(records))
            if len(calls) == 1:
                await asyncio.sleep(30)
            return records

        records, _ = await _apply(late_once)
        assert (len(records), calls) == (4, [4, 4])

    async def test_a_job_stopped_while_the_batch_ends_stays_stopped(self):
        """JOB_TIMEOUT_SECONDS ends the job as the step returns: it must not go on to send."""

        @transformation("ut_to_batch_stopped", timeout=30)
        async def ends_as_it_is_stopped(records: Any, runtime_params: Any) -> Any:
            await asyncio.sleep(0)
            time.sleep(0.2)  # the stop is due meanwhile
            await asyncio.sleep(0)
            return records

        job = asyncio.ensure_future(_apply(ends_as_it_is_stopped))
        asyncio.get_running_loop().call_later(0.1, job.cancel)
        with pytest.raises(asyncio.CancelledError):
            await job

    async def test_a_library_that_ends_its_own_wait_by_cancelling_is_no_stop(self):
        """aiohttp before 3.10.6 times out so, without ``uncancel()``; the step goes on."""

        @transformation("ut_to_own_cancel", per_record=True, timeout=30)
        async def falls_back(record: Any, runtime_params: Any) -> Any:
            this = asyncio.current_task()
            assert this is not None
            asyncio.get_running_loop().call_later(0.02, this.cancel)
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                return {**record, "fallback": True}

        records, _ = await _apply(falls_back, 1)
        assert records == [{"id": 1, "fallback": True}]

    @pytest.mark.parametrize("before_3_12", [True, False])
    async def test_a_call_that_answers_its_own_timeout_is_heard(self, monkeypatch, before_3_12):
        monkeypatch.setattr(async_utils, "_WAIT_FOR_DROPS_A_STOP", before_3_12, raising=False)

        async def falls_back() -> str:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                return "fallback"
            return "late"

        async def says_why() -> str:
            try:
                await asyncio.sleep(30)
            finally:
                raise KeyError("closed")

        assert await async_utils.wait_for(falls_back, 0.02) == "fallback"
        with pytest.raises(KeyError):
            await async_utils.wait_for(says_why, 0.02)

    async def test_a_class_that_extends_the_step_sets_its_own(self):
        @transformation("ut_to_batch_base")
        async def base(records: Any, runtime_params: Any) -> Any:
            await asyncio.sleep(30)
            return records

        class Shorter(base):
            name = "ut_to_batch_shorter"
            timeout = 0.05

        with pytest.raises(TransformationError, match="timed out after 0.05s"):
            await _apply(Shorter())

    def test_a_plain_def_is_refused_since_a_thread_cannot_be_stopped(self):
        with pytest.raises(TypeError, match="timeout needs an `async def`.*cannot be stopped"):

            @transformation("ut_to_batch_sync", timeout=1)
            def sync_step(records: Any, runtime_params: Any) -> Any:
                return records

    def test_it_must_be_over_zero(self):
        with pytest.raises(ValueError, match="timeout must be > 0"):
            transformation("ut_to_batch_zero", timeout=0)
        with pytest.raises(ValueError, match="timeout must be > 0"):
            transformation("ut_to_batch_nan", timeout=float("nan"))


@transformation("ut_to_blocks", per_record=True, timeout=0.3, on_error="skip")
async def blocks(record: Any, runtime_params: Any) -> Any:
    await asyncio.sleep(0.02)  # so every record has started
    if record["id"] == 1:
        time.sleep(0.5)
    else:
        await asyncio.sleep(0.05)
    return record


class TestBlockingStep:
    async def test_it_is_named_when_the_other_records_time_out_in_its_place(self, warnings):
        records, (step,) = await _apply(blocks)

        assert [r["id"] for r in records] == [1]
        assert step.skip_reasons == {"TimeoutError": 3}
        (line,) = warnings()
        assert line.transformation == "ut_to_blocks"
        assert line.mode == "per_record"
        assert 0.4 <= line.blocked_seconds == pytest.approx(step.blocked_seconds, abs=0.001)
        assert "httpx.AsyncClient" in line.getMessage()

    async def test_a_step_that_fails_is_named_too(self, warnings):
        """The job fails on a record that did nothing wrong."""

        @transformation("ut_to_blocks_fail", per_record=True, timeout=0.3)
        async def blocks_then_fails(record: Any, runtime_params: Any) -> Any:
            await asyncio.sleep(0.02)
            if record["id"] == 1:
                time.sleep(0.5)
            else:
                await asyncio.sleep(0.05)
            return record

        with pytest.raises(TransformationError, match="record [2-4]: TimeoutError"):
            await _apply(blocks_then_fails)
        assert [w.transformation for w in warnings()] == ["ut_to_blocks_fail"]

    async def test_a_block_shorter_than_the_timeout_that_still_uses_it_up(self, warnings):
        @transformation("ut_to_blocks_part", per_record=True, timeout=0.5, on_error="skip")
        async def blocks_part(record: Any, runtime_params: Any) -> Any:
            await asyncio.sleep(0.1)
            if record["id"] == 1:
                time.sleep(0.45)
            else:
                await asyncio.sleep(0.05)
            return record

        _, (step,) = await _apply(blocks_part)
        assert step.skip_reasons == {"TimeoutError": 3}
        assert len(warnings()) == 1

    async def test_a_job_dropped_by_a_blocking_step_keeps_it(self, warnings):
        @transformation("ut_to_blocks_drop", per_record=True, concurrency=1)
        async def blocks_drop(record: Any, runtime_params: Any) -> Any:
            if record["id"] == 1:
                raise SkipRecord("no")
            time.sleep(1.1)
            raise SkipJob("all")

        with pytest.raises(SkipJob) as dropped:
            await _apply(blocks_drop)
        (step,) = dropped.value.applied_steps
        assert step.blocked_seconds is not None and step.blocked_seconds >= 1

    async def test_so_does_one_dropped_by_a_batch_step(self, warnings):
        @transformation("ut_to_batch_drop", timeout=0.4)
        async def batch_drop(records: Any, runtime_params: Any) -> Any:
            time.sleep(0.35)
            raise SkipJob("all")

        with pytest.raises(SkipJob) as dropped:
            await _apply(batch_drop)
        (step,) = dropped.value.applied_steps
        assert step.blocked_seconds is not None and step.skip_reasons is None

    async def test_a_batch_that_blocks_past_its_own_timeout(self, warnings):
        @transformation("ut_to_batch_blocks", timeout=0.1)
        async def batch_blocks(records: Any, runtime_params: Any) -> Any:
            time.sleep(0.3)
            return records

        records, (step,) = await _apply(batch_blocks)
        assert len(records) == 4  # nothing could stop it
        assert step.blocked_seconds is not None and len(warnings()) == 1

    async def test_without_a_timeout_a_short_block_is_let_be(self, warnings):
        @transformation("ut_to_short_block")
        async def short_block(records: Any, runtime_params: Any) -> Any:
            time.sleep(0.3)
            return records

        _, (step,) = await _apply(short_block)
        assert step.blocked_seconds is None and warnings() == []

    async def test_a_block_of_exactly_a_second_is_named(self, warnings):
        @transformation("ut_to_one_second")
        async def one_second(records: Any, runtime_params: Any) -> Any:
            time.sleep(1)
            return records

        _, (step,) = await _apply(one_second)
        assert step.blocked_seconds is not None and len(warnings()) == 1

    async def test_a_subclass_timeout_that_is_no_number_says_so(self):
        @transformation("ut_to_base_batch")
        async def waits(records: Any, runtime_params: Any) -> Any:
            await asyncio.sleep(0)
            return records

        class Wrong(waits):
            name = "ut_to_wrong_timeout"
            timeout = "5"

        # The step's own error, not one from the report on how long it blocked.
        wrong = r"'ut_to_wrong_timeout' failed: TypeError: (?!unsupported operand)"
        with pytest.raises(TransformationError, match=wrong):
            await _apply(Wrong())

    async def test_a_subclass_keeps_its_own_timeout_attribute(self, warnings):
        class OwnTimeout(AsyncTransformation):
            name = "ut_to_own_timeout"
            timeout = "for my client"

            async def apply_async(self, records: Any, runtime_params: Any) -> Any:
                time.sleep(0.3)
                return records

        _, (step,) = await _apply(OwnTimeout())
        assert step.blocked_seconds is None and warnings() == []

    async def test_a_sync_step_runs_in_a_thread_and_is_never_named(self, warnings, monkeypatch):
        @transformation("ut_to_sync_record", per_record=True)
        def slow(record: Any, runtime_params: Any) -> Any:
            return record

        monkeypatch.setattr(
            async_utils.LoopWatch, "__exit__", lambda self, *exc: setattr(self, "held", 9.0)
        )
        _, (step,) = await _apply(slow, 1)
        assert step.blocked_seconds is None and warnings() == []


class TestLoopWatch:
    async def test_holds_add_up_and_waits_do_not_count(self):
        with async_utils.LoopWatch() as watch:
            for _ in range(2):
                time.sleep(0.2)
                await asyncio.sleep(0.1)
        assert 0.25 <= watch.held < 1

    async def test_a_block_reads_as_long_as_it_was(self):
        """Blocks back to back each lost up to 50 ms, and read as no block at all."""
        blocked = 0.0
        with async_utils.LoopWatch() as watch:
            for _ in range(10):
                started = time.monotonic()
                time.sleep(0.12)
                blocked += time.monotonic() - started
                await asyncio.sleep(0)
        assert blocked - 0.05 <= watch.held <= blocked * 1.5

    async def test_a_task_the_step_started_counts(self):
        async def child() -> None:
            time.sleep(0.3)

        with async_utils.LoopWatch() as watch:
            await asyncio.gather(child())
        assert watch.held >= 0.2

    async def test_a_pipeline_reflowfy_test_follows_does_not(self):
        with start_buffer.collect_starts(), async_utils.LoopWatch() as watch:
            with start_buffer.timed_follow(0):
                time.sleep(0.3)
        assert watch.held < 0.2


class TestOnTheJobRow:
    STEP = AppliedStep("s", 2.0, 3, 1, "per_record", 16, None, 1.25)

    def test_the_step_says_how_long_it_blocked(self):
        assert step_entry(self.STEP)["blocked_ms"] == 1250.0
        assert "blocked_ms" not in step_entry(self.STEP._replace(blocked_seconds=None))

    def test_a_job_sent_in_parts_adds_it_up(self):
        (merged,) = add_steps([step_entry(self.STEP)], [step_entry(self.STEP)])
        assert merged["blocked_ms"] == 2500.0
        free = self.STEP._replace(blocked_seconds=None)
        assert add_pass([free], [free])[0].blocked_seconds is None
