"""Pipeline code that used to hang a worker, kill it, or lose its job's outcome."""

import asyncio
from typing import Any, List

import pytest

from reflowfy import transformation
from reflowfy.core.async_utils import call_hook, run_in_thread
from reflowfy.core.exceptions import (
    PipelineError,
    TransformationError,
    UserCodeError,
    failure_type,
)
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.decorators import destination
from reflowfy.execution.job_runner import run_job_records_async
from reflowfy.sources.static import StaticSource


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
