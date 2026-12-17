"""pipeline_destination: a job's records as the pushed input of another pipeline's run."""

from typing import Any, List

import pytest

from reflowfy import PipelineDestination, PipelineStartError, PushPipeline, pipeline_destination
from reflowfy.core.start_buffer import ORIGIN_DESTINATION, StartRequest, collect_starts
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.destinations.fan_out import FanOut, as_destination
from test_pipeline_starts import PLAIN, PUSH, _PushTarget  # type: ignore[import-not-found]


def test_it_is_checked_when_it_is_built() -> None:
    with pytest.raises(PipelineStartError, match="is not a PushPipeline"):
        pipeline_destination(PLAIN, params={"region": "eu"})
    with pytest.raises(PipelineStartError, match="no pipeline named 'nope_xyz'"):
        pipeline_destination("nope_xyz")
    with pytest.raises(PipelineStartError, match=r"pipeline_destination\('.*'\): invalid params"):
        pipeline_destination(PUSH)  # region is required
    with pytest.raises(PipelineStartError, match=r"'regoin' \(did you mean 'region'\?\)"):
        pipeline_destination(PUSH, params={"regoin": "eu"})
    with pytest.raises(PipelineStartError, match="rate_limit must be >= 0"):
        pipeline_destination(PUSH, params={"region": "eu"}, rate_limit=-1)


async def test_send_asks_for_one_run_with_the_records() -> None:
    destination = pipeline_destination(PUSH, params={"region": "eu"}, rate_limit=5)
    with collect_starts() as buffer:
        await destination.send([{"id": 1}, {"id": 2}])
        await destination.send([])  # nothing to start
    assert buffer.requests == [
        StartRequest(
            PUSH,
            records=[{"id": 1}, {"id": 2}],
            params={"region": "eu"},
            rate_limit=5,
            origin=ORIGIN_DESTINATION,
        )
    ]


async def test_send_outside_a_job_raises() -> None:
    destination = pipeline_destination(PUSH, params={"region": "eu"})
    with pytest.raises(PipelineStartError, match="only be called while a job runs"):
        await destination.send([{"id": 1}])


async def test_health_and_identity() -> None:
    destination = pipeline_destination(PUSH, params={"region": "eu"}, rate_limit=5)
    assert await destination.health_check() is True
    assert destination.health_key() == f"pipeline:{PUSH}"
    assert destination.identity_config() == {"pipeline": PUSH, "params": {"region": "eu"}}
    assert destination.config["rate_limit"] == 5


class _NoParamsTarget(PushPipeline):
    name = "starts_push_no_params"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return ConsoleDestination()


class _Nameless(PushPipeline):
    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return ConsoleDestination()


def test_a_bare_push_pipeline_class_is_a_pipeline_destination() -> None:
    built = as_destination(_NoParamsTarget)
    assert isinstance(built, PipelineDestination)
    assert built.pipeline == _NoParamsTarget.name and built.params == {}


def test_a_push_pipeline_class_in_a_list_too() -> None:
    built = as_destination([ConsoleDestination(), _NoParamsTarget])
    assert isinstance(built, FanOut)
    kinds: List[str] = [type(d).__name__ for d in built._targets]
    assert kinds == ["ConsoleDestination", "PipelineDestination"]


def test_a_bare_class_whose_params_are_required_fails_as_pipeline_destination_would() -> None:
    with pytest.raises(PipelineStartError, match="invalid params"):
        as_destination(_PushTarget)


def test_a_nameless_push_pipeline_class_is_refused() -> None:
    with pytest.raises(TypeError, match="no name"):
        as_destination(_Nameless)


def test_another_class_is_still_refused() -> None:
    with pytest.raises(TypeError, match="call it with its arguments"):
        as_destination(ConsoleDestination)
