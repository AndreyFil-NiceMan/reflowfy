"""start_pipeline: the per-job buffer, the checks made at the call, and retry isolation."""

from typing import Any, Dict, List

import pytest
from typing_extensions import Annotated, Literal, NotRequired, Required

from reflowfy import PipelineStartError, start_pipeline
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.pipeline_starts import (
    DEFAULT_MAX_DEPTH,
    DEFAULT_MAX_RECORDS,
    check_target,
    child_execution_id,
    max_depth,
    max_records,
)
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.retry import RetryConfig, retry_async, retry_sync
from reflowfy.core.runtime_params import Param, RuntimeParams
from reflowfy.core.start_buffer import (
    ORIGIN_CALL,
    ORIGIN_DEFINE_DESTINATION,
    StartBuffer,
    StartRequest,
    attempt_scope,
    collect_starts,
    current_buffer,
    origin_scope,
    summarize,
)
from reflowfy.destinations.console import ConsoleDestination


class _TargetParams(RuntimeParams, total=False):
    region: Required[str]
    mode: Annotated[NotRequired[Literal["fast", "slow"]], Param("Mode", default="fast")]


class _PushTarget(PushPipeline[_TargetParams]):
    name = "starts_push_target"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return ConsoleDestination()


class _PlainTarget(AbstractPipeline[_TargetParams]):
    name = "starts_plain_target"

    def define_source(self, params: Any) -> Any:
        return [{"id": 1}]

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return ConsoleDestination()


PUSH = _PushTarget.name
PLAIN = _PlainTarget.name


def _requests() -> List[StartRequest]:
    buffer = current_buffer()
    assert buffer is not None
    return buffer.requests


# ----- the buffer -----------------------------------------------------------------------


def test_requests_of_one_target_and_params_become_one_run_records_concatenated() -> None:
    buffer = StartBuffer()
    buffer.add(StartRequest(PUSH, records=[1, 2], params={"region": "eu"}))
    buffer.add(StartRequest(PUSH, records=[3], params={"region": "eu"}))
    buffer.add(StartRequest(PUSH, records=[4], params={"region": "us"}))
    buffer.add(StartRequest(PLAIN, params={"region": "eu"}))
    buffer.add(StartRequest(PLAIN, params={"region": "eu"}))

    grouped = buffer.grouped()

    assert [(r.pipeline, r.records, r.params) for r in grouped] == [
        (PUSH, [1, 2, 3], {"region": "eu"}),
        (PUSH, [4], {"region": "us"}),
        (PLAIN, None, {"region": "eu"}),  # the same plain start twice is one run
    ]
    assert buffer.requests[0].records == [1, 2]  # grouping copies, never mutates
    assert summarize(grouped) == {
        PUSH: {"runs": 2, "records": 4},
        PLAIN: {"runs": 1, "records": 0},
    }


def test_rate_limit_is_part_of_the_group_key() -> None:
    a = StartRequest(PLAIN, params={"region": "eu"}, rate_limit=10)
    b = StartRequest(PLAIN, params={"region": "eu"})
    assert a.group_key() != b.group_key()


def test_drop_origin_forgets_only_that_origin() -> None:
    buffer = StartBuffer()
    buffer.add(StartRequest(PLAIN, origin=ORIGIN_CALL))
    buffer.add(StartRequest(PLAIN, origin=ORIGIN_DEFINE_DESTINATION))
    assert buffer.drop_origin(ORIGIN_DEFINE_DESTINATION) == 1
    assert [r.origin for r in buffer.requests] == [ORIGIN_CALL]


def test_attempt_scope_keeps_a_successful_attempt_and_drops_a_failed_one() -> None:
    with collect_starts() as buffer:
        with attempt_scope():
            current_buffer().add(StartRequest(PLAIN))  # type: ignore[union-attr]
        with pytest.raises(RuntimeError):
            with attempt_scope():
                current_buffer().add(StartRequest(PUSH, records=[1]))  # type: ignore[union-attr]
                raise RuntimeError("attempt failed")
        assert current_buffer() is buffer
    assert [r.pipeline for r in buffer.requests] == [PLAIN]
    assert current_buffer() is None


def test_attempt_scope_outside_a_job_does_nothing() -> None:
    with attempt_scope():
        assert current_buffer() is None


def test_records_for_counts_the_enclosing_buffers_too() -> None:
    request = StartRequest(PUSH, records=[1, 2], params={"region": "eu"})
    with collect_starts() as buffer:
        buffer.add(request)
        with attempt_scope():
            inner = current_buffer()
            assert inner is not None and inner is not buffer
            inner.add(StartRequest(PUSH, records=[3], params={"region": "eu"}))
            assert inner.records_for(request.group_key()) == 3


def test_child_execution_id_is_the_same_for_the_same_job_and_request() -> None:
    request = StartRequest(PUSH, records=[1], params={"region": "eu"})
    same = StartRequest(PUSH, records=[1], params={"region": "eu"})
    assert child_execution_id("job-1", request) == child_execution_id("job-1", same)
    assert child_execution_id("job-1", request) != child_execution_id("job-2", request)
    other = StartRequest(PUSH, records=[1], params={"region": "us"})
    assert child_execution_id("job-1", request) != child_execution_id("job-1", other)


# ----- start_pipeline -------------------------------------------------------------------


def test_start_pipeline_adds_a_request_to_the_running_job() -> None:
    with collect_starts():
        start_pipeline(PUSH, records=({"id": 1},), params={"region": "eu"}, rate_limit=60)  # type: ignore[arg-type]
        start_pipeline(PLAIN, params={"region": "us"})
        requests = _requests()
    assert requests == [
        StartRequest(PUSH, records=[{"id": 1}], params={"region": "eu"}, rate_limit=60),
        StartRequest(PLAIN, params={"region": "us"}),
    ]


def test_start_pipeline_tags_the_origin() -> None:
    with collect_starts():
        with origin_scope(ORIGIN_DEFINE_DESTINATION):
            start_pipeline(PLAIN, params={"region": "eu"})
        assert _requests()[0].origin == ORIGIN_DEFINE_DESTINATION


def test_start_pipeline_outside_a_job_raises() -> None:
    with pytest.raises(PipelineStartError, match="can only be called while a job runs"):
        start_pipeline(PLAIN, params={"region": "eu"})


@pytest.mark.parametrize(
    "pipeline, kwargs, match",
    [
        ("no_such_pipeline_xyz", {}, "no pipeline named 'no_such_pipeline_xyz'"),
        (PUSH, {"params": {"region": "eu"}}, "is a PushPipeline and requires records"),
        (PLAIN, {"records": [1], "params": {"region": "eu"}}, "is not a PushPipeline"),
        (PUSH, {"records": [1], "params": {"region": "eu", "records": [2]}}, "as records="),
        (PLAIN, {"params": {}}, "invalid params for 'starts_plain_target'"),
        (PLAIN, {"params": {"region": "eu", "mode": "warp"}}, "invalid params"),
        (PLAIN, {"params": {"region": object()}}, r"param 1 of 1 is not JSON \(object"),
        (PUSH, {"records": [1, {2}], "params": {"region": "eu"}}, "record 2 of 2 is not JSON"),
        (PUSH, {"records": [], "params": {"region": "eu"}}, "records is empty"),
        # list() of a dict is its keys and of a string its characters: refused instead.
        (PUSH, {"records": {"a": 1}, "params": {"region": "eu"}}, r"got dict \(wrap one"),
        (
            PUSH,
            {"records": "abc", "params": {"region": "eu"}},
            "must be a list of records, got str",
        ),
        (PUSH, {"records": 5, "params": {"region": "eu"}}, "got int"),
        # A typo of a declared param used to run the child on the default, silently.
        (
            PLAIN,
            {"params": {"region": "eu", "mdoe": "slow"}},
            r"not declared by starts_plain_target: 'mdoe' \(did you mean 'mode'\?\)",
        ),
        (PUSH, {"records": [1], "params": {"region": "eu", "zone": 1}}, "not declared"),
        # /run refuses a negative rate; the start row kept it and the child ran unlimited.
        (PLAIN, {"params": {"region": "eu"}, "rate_limit": -5}, "rate_limit must be >= 0"),
        (PLAIN, {"params": {"region": "eu"}, "rate_limit": float("nan")}, "got nan"),
    ],
)
def test_a_request_that_can_never_run_fails_at_the_call(
    pipeline: str, kwargs: Dict[str, Any], match: str
) -> None:
    with collect_starts():
        with pytest.raises(PipelineStartError, match=match):
            start_pipeline(pipeline, **kwargs)
        assert _requests() == []


def test_a_target_not_loaded_yet_is_found_by_discovering_the_project(monkeypatch) -> None:
    # reflowfy test on one file, or a pytest importing only the parent's module, has
    # not registered the pipeline it starts: the project is discovered, once.
    from reflowfy.core import pipeline_discovery, pipeline_starts
    from reflowfy.core.registry import pipeline_registry

    monkeypatch.setattr(pipeline_starts, "_discovery_ran", False)
    calls: List[str] = []
    target = pipeline_registry.get(PLAIN)
    monkeypatch.setitem(pipeline_registry._pipelines, "starts_late_target", target)
    del pipeline_registry._pipelines["starts_late_target"]

    def discover(*args: Any, **kwargs: Any) -> int:
        calls.append("discover")
        pipeline_registry._pipelines["starts_late_target"] = target
        return 1

    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", discover)

    assert check_target("starts_late_target", records=None, params={"region": "eu"})
    with pytest.raises(PipelineStartError, match="no pipeline named 'starts_still_missing'"):
        check_target("starts_still_missing", records=None, params={})

    assert calls == ["discover"]  # once per process, not per missing name


def test_reserved_and_internal_keys_are_not_undeclared() -> None:
    given = {"region": "eu", "execution_id": "x", "_internal": 1}
    assert check_target(PLAIN, records=None, params=given) == given
    with collect_starts():
        start_pipeline(PLAIN, params={"region": "eu"}, rate_limit=0)
        assert _requests()[0].rate_limit == 0


def test_the_error_is_a_value_error_so_no_retry_retries_it() -> None:
    assert issubclass(PipelineStartError, ValueError)


def test_check_target_returns_the_params_as_given() -> None:
    assert check_target(PLAIN, records=None, params={"region": "eu"}) == {"region": "eu"}
    with pytest.raises(PipelineStartError, match="invalid params"):
        check_target(PUSH, records=[], params=None)


def test_the_depth_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    assert max_depth() == DEFAULT_MAX_DEPTH
    monkeypatch.setenv("PIPELINE_START_MAX_DEPTH", "2")
    with collect_starts(depth=1):
        start_pipeline(PLAIN, params={"region": "eu"})  # the child is depth 2: allowed
    with collect_starts(depth=2):
        with pytest.raises(PipelineStartError, match=r"already 2 pipelines deep.*\(2\)"):
            start_pipeline(PLAIN, params={"region": "eu"})


def test_the_record_cap_counts_every_call_of_the_job_for_one_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert max_records() == DEFAULT_MAX_RECORDS
    monkeypatch.setenv("PIPELINE_START_MAX_RECORDS", "3")
    with collect_starts():
        start_pipeline(PUSH, records=[1, 2], params={"region": "eu"})
        start_pipeline(PUSH, records=[1, 2, 3], params={"region": "us"})  # another run
        with pytest.raises(PipelineStartError, match=r"hand 4 records to one run.*\(3\)"):
            start_pipeline(PUSH, records=[3, 4], params={"region": "eu"})
        assert len(_requests()) == 2


# ----- retries ask once -----------------------------------------------------------------


def test_a_retried_sync_step_asks_once() -> None:
    calls: List[int] = []

    def step() -> str:
        start_pipeline(PLAIN, params={"region": "eu"})
        calls.append(1)
        if len(calls) == 1:
            raise TimeoutError("first attempt")
        return "ok"

    config = RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0)
    with collect_starts() as buffer:
        assert retry_sync(step, config, step="t") == "ok"
    assert len(calls) == 2
    assert len(buffer.requests) == 1


async def test_a_retried_async_step_asks_once() -> None:
    calls: List[int] = []

    async def step() -> str:
        start_pipeline(PUSH, records=[len(calls)], params={"region": "eu"})
        calls.append(1)
        if len(calls) < 3:
            raise TimeoutError("again")
        return "ok"

    config = RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0)
    with collect_starts() as buffer:
        assert await retry_async(step, config, step="t") == "ok"
    assert [r.records for r in buffer.requests] == [[2]]


def test_a_step_with_no_retry_still_drops_what_a_failed_call_asked() -> None:
    def step() -> None:
        start_pipeline(PLAIN, params={"region": "eu"})
        raise KeyError("bug")

    with collect_starts() as buffer:
        with pytest.raises(KeyError):
            retry_sync(step, None, step="t")
    assert buffer.requests == []


def test_each_call_logs_a_debug_line_without_the_records() -> None:
    import logging

    from reflowfy.core import pipeline_starts

    seen: List[logging.LogRecord] = []

    class _Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record)

    handler = _Keep(level=logging.DEBUG)
    logger = pipeline_starts.logger
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        with collect_starts():
            start_pipeline(PUSH, records=[{"secret": "x"}], params={"region": "eu"})
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
    [line] = [r for r in seen if getattr(r, "event", None) == "pipeline_start_requested"]
    assert line.getMessage() == f"Start of {PUSH} requested (1 records)"
    assert getattr(line, "target_pipeline") == PUSH and getattr(line, "start_origin") == "call"
    # Standard fields include checkout paths, which can themselves contain "eu".
    standard = logging.LogRecord("", logging.DEBUG, "", 0, "", (), None)
    extra = {
        key: value
        for key, value in vars(line).items()
        if key not in vars(standard) and key != "message"
    }
    assert extra == {
        "event": "pipeline_start_requested",
        "target_pipeline": PUSH,
        "records_count": 1,
        "start_origin": "call",
    }
