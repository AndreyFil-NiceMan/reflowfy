"""`reflowfy test` runs the pipelines a job starts, at the call (``--follow-starts``)."""

import asyncio
import json
import threading
import time
from contextvars import ContextVar
from typing import Any, Dict, List, Optional, Tuple

import pytest
from typer.testing import CliRunner
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RuntimeParams,
    SkipJob,
    pipeline_destination,
    start_pipeline,
)
from reflowfy.cli.commands.preview_report import (
    BatchReport,
    ChildRun,
    TestOptions,
    render_start_notes,
    render_starts,
    report_batch,
)
from reflowfy.cli.commands.test import (
    _child_params,
    _started,
    follow_start,
    run_pipeline_test,
    start_notes,
)
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.core.pipeline_starts import PipelineStartError
from reflowfy.core.start_buffer import (
    ORIGIN_DESTINATION,
    StartBuffer,
    StartRequest,
    attempt_scope,
    collect_starts,
    follow_starts,
    following,
)
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.destinations.decorators import destination
from reflowfy.sources.static import StaticSource
from reflowfy.testing import run_pipeline
from reflowfy.testing.cassette import Session, activate
from reflowfy.testing.result import JobResult
from reflowfy.transformations.decorators import transformation

EVENTS: List[str] = []
_active = {"now": 0, "peak": 0}
_active_lock = threading.Lock()


@pytest.fixture
def long_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    """A started run that sleeps 20 ms takes 200 s, by the clock that every timeout reads.

    So a step's 30 s are far less than what its runs take, and far more than what the step
    itself takes on any machine. With real sleeps the two were 40 ms apart, and a machine that
    was busy for that long failed the test."""
    monotonic, ahead = time.monotonic, [0.0]

    def sleep(seconds: float) -> None:
        ahead[0] += seconds * 10_000

    monkeypatch.setattr(time, "sleep", sleep)
    monkeypatch.setattr(time, "monotonic", lambda: monotonic() + ahead[0])


def _quiet() -> ConsoleDestination:
    return ConsoleDestination(max_records_display=0)


# ----- the pipelines started ------------------------------------------------------------


@transformation
def follow_child_records(records: List[Any], params: Any) -> List[Any]:
    with _active_lock:
        _active["now"] += 1
        _active["peak"] = max(_active["peak"], _active["now"])
    EVENTS.append(f"child:{len(records)}")
    time.sleep(0.02)  # long enough for two children running at once to overlap here
    with _active_lock:
        _active["now"] -= 1
    return records


class _Child(PushPipeline[RuntimeParams]):
    name = "follow_child"
    records_per_job = 2

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_child_records]

    def define_destination(self, records: Any, params: Any) -> Any:
        return _quiet()


class _PlainParams(RuntimeParams, total=False):
    region: Annotated[str, Param("Region")]
    count: Annotated[NotRequired[int], Param("How many", default=2)]


class _PlainChild(AbstractPipeline[_PlainParams]):
    name = "follow_plain_child"

    def define_source(self, params: Any) -> Any:
        EVENTS.append(f"plain:{params['region']}:{params['count']}")
        return StaticSource([{"n": i} for i in range(params["count"])])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return _quiet()


@transformation
def follow_child_fails(records: List[Any], params: Any) -> List[Any]:
    raise RuntimeError("child broke")


class _FailingChild(_Child):
    name = "follow_failing_child"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_child_fails]


# ----- the pipelines that start them ----------------------------------------------------


@transformation
def follow_ask(records: List[Any], params: Any) -> List[Any]:
    EVENTS.append("follow_ask")
    start_pipeline(_Child.name, records=[r["id"] for r in records])
    return records


@transformation
def follow_after(records: List[Any], params: Any) -> List[Any]:
    EVENTS.append("follow_after")
    return records


class _Parent(AbstractPipeline[RuntimeParams]):
    name = "follow_parent"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask, follow_after]

    def define_destination(self, records: Any, params: Any) -> Any:
        return _quiet()


@transformation
def follow_ask_plain(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(_PlainChild.name, params={"region": "eu"})
    return records


class _AsksPlain(_Parent):
    name = "follow_asks_plain"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_plain]


@transformation
def follow_ask_failing(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(_FailingChild.name, records=[1])
    return records


class _AsksFailing(_Parent):
    name = "follow_asks_failing"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_failing]


class _ToPush(_Parent):
    name = "follow_to_push"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return pipeline_destination(_Child.name)


@transformation(per_record=True, concurrency=4, timeout=30)
async def follow_ask_per_record(record: Any, params: Any) -> Any:
    start_pipeline(_Child.name, records=[record["id"]])
    await asyncio.sleep(0)
    return record


class _PerRecord(_Parent):
    name = "follow_per_record"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": i} for i in range(8)])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_per_record]


@transformation(per_record=True, concurrency=4)
async def follow_ask_from_threads(record: Any, params: Any) -> Any:
    # Truly concurrent calls: each from a thread of its own, the loop free meanwhile.
    await asyncio.to_thread(start_pipeline, _Child.name, records=[record["id"]])
    return record


class _Threaded(_PerRecord):
    name = "follow_threaded"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_from_threads]


class _PushAsksFailing(PushPipeline[RuntimeParams]):
    name = "follow_push_asks_failing"
    records_per_job = 1

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_failing]

    def define_destination(self, records: Any, params: Any) -> Any:
        return _quiet()


@transformation(per_record=True, on_error="skip")
def follow_ask_then_skip(record: Any, params: Any) -> Any:
    start_pipeline(_Child.name, records=[record["id"]])
    raise ValueError("this record is bad")


class _AsksThenSkips(_Parent):
    name = "follow_asks_then_skips"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_then_skip]


@transformation
def follow_ask_then_fail(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(_Child.name, records=[1])
    raise KeyError("bug")


class _AsksThenFails(_Parent):
    name = "follow_asks_then_fails"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_then_fail]


@transformation
def follow_ask_then_drop(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(_Child.name, records=[1])
    raise SkipJob("nothing to do")


class _AsksThenDrops(_Parent):
    name = "follow_asks_then_drops"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_then_drop]


@transformation
def follow_ask_itself(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(_Loop.name, records=[1])
    return records


class _Loop(PushPipeline[RuntimeParams]):
    name = "follow_loop"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_ask_itself]

    def define_destination(self, records: Any, params: Any) -> Any:
        return _quiet()


@pytest.fixture(autouse=True)
def _reset() -> None:
    EVENTS.clear()
    _active.update(now=0, peak=0)


def _follow(**opts: Any) -> TestOptions:
    return TestOptions(follow_starts=True, **opts)


def _children(reports: List[BatchReport]) -> List[ChildRun]:
    return [child for report in reports for child in report.children]


# ----- at the call ----------------------------------------------------------------------


def test_the_child_runs_at_the_call_before_the_next_step() -> None:
    reports = run_pipeline_test(_Parent(), {}, _follow())

    assert EVENTS == ["follow_ask", "child:2", "child:1", "follow_after"]
    [child] = _children(reports)
    assert (child.request.pipeline, child.depth, child.ok) == (_Child.name, 1, True)
    assert [r.label for r in child.reports] == ["Job 1/2: 2 record(s)", "Job 2/2: 1 record(s)"]
    assert reports[0].tree_ok
    assert reports[0].start_notes == []  # one call, one run: what production does


def test_without_follow_starts_nothing_runs() -> None:
    reports = run_pipeline_test(_Parent(), {}, TestOptions())

    assert EVENTS == ["follow_ask", "follow_after"]
    assert _children(reports) == []
    assert [r.pipeline for r in reports[0].started_pipelines] == [_Child.name]


def test_a_plain_child_gets_its_params_with_defaults() -> None:
    run_pipeline_test(_AsksPlain(), {}, _follow())

    assert EVENTS == ["plain:eu:2"]
    assert _child_params(StartRequest(_PlainChild.name, params={"region": "us"})) == {
        "region": "us",
        "count": 2,
    }
    assert _child_params(StartRequest(_Child.name, records=[1], params={})) == {"records": [1]}


def test_dry_run_reaches_the_child() -> None:
    reports = run_pipeline_test(_Parent(), {}, _follow(dry_run=True))

    [child] = _children(reports)
    assert not reports[0].sent
    assert child.reports and not any(r.sent for r in child.reports)


def test_a_pipeline_destination_runs_the_child_at_the_send() -> None:
    reports = run_pipeline_test(_ToPush(), {}, _follow())

    [child] = _children(reports)
    assert child.request.origin == ORIGIN_DESTINATION
    assert child.request.records == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert EVENTS == ["child:2", "child:1"]


def test_a_failing_child_fails_the_run_not_the_job(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("INFO", logger="reflowfy"):
        reports = run_pipeline_test(_AsksFailing(), {}, _follow())

    [child] = _children(reports)
    assert reports[0].ok  # the job that asked completed
    assert not child.ok and not reports[0].tree_ok
    events = [getattr(r, "event", None) for r in caplog.records]
    assert "pipeline_start_followed" in events and "pipeline_start_follow_failed" in events


def test_fail_fast_stops_at_a_batch_whose_child_failed() -> None:
    records = {"records": [1, 2]}
    assert len(run_pipeline_test(_PushAsksFailing(), records, _follow())) == 2
    assert len(run_pipeline_test(_PushAsksFailing(), records, _follow(fail_fast=True))) == 1


def test_a_pipeline_that_starts_itself_stops_at_the_depth_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PIPELINE_START_MAX_DEPTH", "2")

    reports = run_pipeline_test(_Loop(), {"records": [1]}, _follow())

    [one] = _children(reports)
    [two] = _children(one.reports)
    assert (one.depth, two.depth) == (1, 2)
    assert _children(two.reports) == []
    error = two.reports[0].error
    assert isinstance(error, Exception) and "PIPELINE_START_MAX_DEPTH (2)" in str(error)


def test_concurrent_calls_run_one_child_at_a_time() -> None:
    reports = run_pipeline_test(_Threaded(), {}, _follow())

    assert reports[0].ok, reports[0].error
    assert len(_children(reports)) == 8
    assert _active["peak"] == 1


def test_without_the_lock_the_children_would_overlap(monkeypatch: pytest.MonkeyPatch) -> None:
    """The test above can see an overlap: with a lock per call, they do overlap."""
    import reflowfy.cli.commands.test as test_command

    monkeypatch.setattr(test_command, "_follow_lock", lambda depth: threading.Lock())
    run_pipeline_test(_Threaded(), {}, _follow())

    assert _active["peak"] > 1


@pytest.mark.usefixtures("long_runs")
def test_a_followed_run_does_not_trip_the_timeout_of_the_step_that_asked() -> None:
    reports = run_pipeline_test(_PerRecord(), {}, _follow())

    assert reports[0].ok, reports[0].error
    assert len(_children(reports)) == 8


# ----- where the test and production differ ----------------------------------------------


def test_requests_production_merges_are_noted(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("INFO", logger="reflowfy"):
        reports = run_pipeline_test(_PerRecord(), {}, _follow())

    logged = [r.getMessage() for r in caplog.records if getattr(r, "event", None)]
    assert reports[0].start_notes[0] in logged

    assert reports[0].start_notes == [
        f"{_Child.name}: ran 8 run(s) with 8 records at the calls; production starts 1 run "
        "with 8 records (it merges requests with the same "
        "params, and drops those of a failed attempt)"
    ]


@pytest.mark.parametrize(
    "pipeline, why",
    [
        (_AsksThenFails, "the job failed"),
        (_AsksThenDrops, "the job was dropped"),
        (_AsksThenSkips, "the attempt that asked failed"),
    ],
)
def test_a_run_production_would_not_start_is_noted(pipeline: type, why: str) -> None:
    reports = run_pipeline_test(pipeline(), {}, _follow())

    assert _children(reports)  # it did run, at the call
    assert reports[0].started_pipelines == []
    assert reports[0].start_notes[0].endswith(f"production starts none ({why})")


def test_start_notes_of_a_job_that_asked_nothing() -> None:
    assert start_notes(JobResult(index=0)) == []


# ----- reflowfy test --------------------------------------------------------------------


def _invoke(*args: str) -> Any:
    return CliRunner().invoke(app, ["test", *args, "--no-input"])


def test_the_command_follows_by_default() -> None:
    result = _invoke(_Parent.name)

    assert result.exit_code == 0, result.output
    assert f"↳ start_pipeline → {_Child.name} (depth 1, 3 records)" in result.output
    assert f"→ production would start {_Child.name} (3 records)" in result.output
    assert EVENTS == ["follow_ask", "child:2", "child:1", "follow_after"]


def test_no_follow_starts_only_lists_them() -> None:
    result = _invoke(_Parent.name, "--no-follow-starts")

    assert result.exit_code == 0, result.output
    assert f"→ would start {_Child.name} (3 records)" in result.output
    assert "↳" not in result.output


def test_a_failing_child_fails_the_command() -> None:
    result = _invoke(_AsksFailing.name)

    assert result.exit_code == 1, result.output
    assert "child broke" in result.output
    # Said again under the batch that asked, which itself sent fine.
    out = " ".join(result.output.split())
    assert f"✗ started pipeline {_FailingChild.name} failed (depth 1); see above" in out


def test_a_failing_child_in_json_is_tree_ok_false() -> None:
    result = _invoke(_AsksFailing.name, "--json")

    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)
    [batch] = payload["batches"]
    assert batch["ok"] is True  # the batch that asked
    assert batch["tree_ok"] is False  # and a run it started
    assert payload["ok"] is False


def _note_count(output: str) -> int:
    return " ".join(output.split()).count("Pipelines it starts run at the call;")


def test_the_follow_note_is_said_once_and_only_when_a_start_is_followed() -> None:
    for _ in range(2):  # once per command, not once per process
        many = _invoke(_PerRecord.name)  # 8 runs followed at depth 1
        assert many.exit_code == 0, many.output
        assert _note_count(many.output) == 1

    starts_nothing = _invoke(_PlainChild.name, "-p", "region=eu")
    assert starts_nothing.exit_code == 0, starts_nothing.output
    assert _note_count(starts_nothing.output) == 0

    listed = _invoke(_Parent.name, "--no-follow-starts")
    assert listed.exit_code == 0, listed.output
    assert _note_count(listed.output) == 0


def test_the_follow_note_is_not_repeated_at_depth_2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PIPELINE_START_MAX_DEPTH", "3")

    result = _invoke(_Loop.name, "-p", "records=1")

    out = " ".join(result.output.split())
    assert f"↳ start_pipeline → {_Loop.name} (depth 2, 1 records)" in out
    assert _note_count(result.output) == 1


def test_report_batch_names_a_started_pipeline_that_failed() -> None:
    failed = ChildRun(
        request=StartRequest(_FailingChild.name, records=[1]),
        depth=2,
        reports=[BatchReport(error=RuntimeError("child broke"))],
    )
    fine = ChildRun(request=StartRequest(_Child.name, records=[1]), depth=1)
    report = BatchReport(fetched=1, transformed=[{"id": 1}], children=[fine, failed])
    with console.capture() as captured:
        report_batch(report, TestOptions())
    out = " ".join(captured.get().split())
    assert f"✗ started pipeline {_FailingChild.name} failed (depth 2); see above" in out
    assert f"started pipeline {_Child.name}" not in out


def test_the_json_report_nests_the_children() -> None:
    result = _invoke(_PerRecord.name, "--json", "--dry-run")

    assert result.exit_code == 0, result.output
    [batch] = json.loads(result.stdout)["batches"]
    assert len(batch["children"]) == 8
    child = batch["children"][0]
    assert {k: child[k] for k in ("pipeline", "depth", "origin", "records", "ok")} == {
        "pipeline": _Child.name,
        "depth": 1,
        "origin": "call",
        "records": 1,
        "ok": True,
    }
    assert child["batches"][0]["records_out"] == 1
    assert batch["start_notes"][0].startswith(f"{_Child.name}: ran 8 run(s)")


def test_json_uses_typers_context_not_the_click_package(monkeypatch: Any) -> None:
    """typer 0.29+ vendors click: the separate click package then has no context, and
    `--json` crashed with "There is no active click context" (a clean pip install)."""
    import sys

    import click

    real = click.get_current_context

    def no_context(silent: bool = False) -> Any:  # only for reflowfy: typer's own calls work
        if sys._getframe(1).f_globals.get("__name__", "").startswith("reflowfy."):
            raise RuntimeError("There is no active click context.")
        return real(silent)

    monkeypatch.setattr(click, "get_current_context", no_context)

    result = _invoke(_Parent.name, "--json", "--dry-run")

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["batches"][0]["ok"] is True


def test_fixtures_say_they_do_not_follow(tmp_path: Any) -> None:
    result = _invoke(_Parent.name, "--save-fixture", str(tmp_path / "f.json"))

    assert "event=pipeline_start_follow_skipped" in result.output  # the CLI's log line

    assert result.exit_code == 0, result.output
    assert "Fixtures do not run the pipelines a job starts." in result.output
    assert "↳" not in result.output


# ----- the pieces -----------------------------------------------------------------------


def test_follow_start_outside_a_batch_and_for_an_unknown_pipeline() -> None:
    with activate(Session("passthrough")), console.capture() as captured:
        follow_start(StartRequest("follow_no_such_pipeline"), 1, _follow())
    assert "no pipeline named 'follow_no_such_pipeline'" in captured.get()
    with pytest.raises(LookupError):
        _started(StartRequest("follow_no_such_pipeline"))


def test_a_nested_run_gives_the_session_back() -> None:
    session = Session("passthrough")
    session.in_job, session.current_step = True, "outer"
    with session.nested():
        session.in_job, session.current_step = False, None
    assert (session.in_job, session.current_step) == (True, "outer")


def test_the_follower_sees_each_checked_request_and_the_job_keeps_it() -> None:
    seen: List[Any] = []
    buffer = StartBuffer(depth=3)
    assert not following()
    with follow_starts(lambda request, depth: seen.append((request.pipeline, depth))):
        assert following()
        with collect_starts(buffer=buffer) as starts, attempt_scope():
            assert starts is buffer
            start_pipeline(_Child.name, records=[1])
    assert seen == [(_Child.name, 4)]
    assert [r.pipeline for r in buffer.followed] == [_Child.name]
    assert not following()


def test_without_a_follower_nothing_is_followed() -> None:
    with collect_starts() as buffer:
        start_pipeline(_Child.name, records=[1])
    assert buffer.followed == [] and len(buffer.requests) == 1


def test_run_pipeline_never_follows() -> None:
    result = run_pipeline(_Parent.name)

    assert EVENTS == ["follow_ask", "follow_after"]
    assert result.jobs[0].followed == []


def test_render_the_notes_and_the_verb() -> None:
    request = StartRequest(_Child.name, records=[1])
    report = BatchReport(started_pipelines=[request], start_notes=["something differs"])
    with console.capture() as captured:
        render_starts(report)
        report.children.append(ChildRun(request=request, depth=1))
        render_starts(report)
        render_start_notes(report)
    out = captured.get()
    assert f"→ would start {_Child.name}" in out
    assert f"→ production would start {_Child.name}" in out
    assert "⚠️  something differs" in out


# ----- per-record timeouts: a followed run's time does not count ---------------------------


def _slow_follower(request: StartRequest, depth: int) -> None:
    time.sleep(0.2)
    if turns := _loop_turns.get():
        ran, seen = turns
        ran.set()
        seen.wait()


#: Set around a start asked off the loop: the run lasts until the loop has seen its time pass.
_loop_turns: ContextVar[Optional[Tuple[threading.Event, threading.Event]]] = ContextVar(
    "loop_turns", default=None
)


async def _ask_off_the_loop(record: Any) -> None:
    """Start the child from a thread, the loop free to fire the step's timer while it runs."""
    ran, seen = threading.Event(), threading.Event()
    _loop_turns.set((ran, seen))
    asking = asyncio.ensure_future(
        asyncio.to_thread(start_pipeline, _Child.name, records=[record["id"]])
    )
    try:
        while not (ran.is_set() or asking.done()):
            await asyncio.sleep(0)
        for _ in range(10):  # the timer fires, the step's wait wakes, and would cancel this
            await asyncio.sleep(0)
    finally:
        seen.set()
    await asking


@transformation(per_record=True)
async def follow_timed_step(record: Any, params: Any) -> Any:
    start_pipeline(_Child.name, records=[record["id"]])
    await asyncio.sleep(params.get("own_s", 0))
    return record


@transformation(per_record=True)
async def follow_timed_threaded(record: Any, params: Any) -> Any:
    # Off the loop: the timer can fire while the child runs, so only leaving the
    # followed time out (async_utils.wait_for) keeps this record from timing out.
    await _ask_off_the_loop(record)
    return record


@transformation(per_record=True, on_error="skip")
async def follow_timed_skip(record: Any, params: Any) -> Any:
    await asyncio.sleep(params.get("own_s", 0))
    return record


@destination(per_record=True)
async def follow_timed_route(record: Any, params: Any) -> Any:
    await _ask_off_the_loop(record)
    await asyncio.sleep(params.get("own_s", 0))
    return _quiet()


def _within(step: Any, params: Any) -> Any:
    """``step`` with the timeout a test asks for: a short one only where it must run out."""
    step.timeout = params.get("timeout", 30)
    return step


class _Timed(_Parent):
    name = "follow_timed"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [_within(follow_timed_step(), params)]

    def define_destination(self, records: Any, params: Any) -> Any:
        return _quiet()


class _TimedThreaded(_Timed):
    name = "follow_timed_threaded"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [_within(follow_timed_threaded(), params)]


class _TimedSkip(_Timed):
    name = "follow_timed_skip"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [_within(follow_timed_skip(), params)]


def _timed(pipeline: str, **params: Any) -> Any:
    with follow_starts(_slow_follower):
        return run_pipeline(pipeline, params=params, wrap=False)


@pytest.mark.usefixtures("long_runs")
def test_a_followed_run_does_not_count_toward_the_steps_timeout() -> None:
    result = _timed(_Timed.name)

    assert result.ok, result.error


@pytest.mark.usefixtures("long_runs")
def test_a_followed_run_off_the_loop_does_not_trip_the_timeout() -> None:
    # Plain asyncio.wait_for would fire here: the loop is free while the child runs.
    result = _timed(_TimedThreaded.name)

    assert result.ok, result.error


def test_the_steps_own_time_still_times_out_while_following() -> None:
    started = time.monotonic()
    result = _timed(_Timed.name, own_s=10, timeout=0.05)  # interrupted, not waited for

    assert "timed out after 0.05s" in str(result.error)
    assert time.monotonic() - started < 2


def test_on_error_skip_still_skips_a_timed_out_record_while_following() -> None:
    result = _timed(_TimedSkip.name, own_s=10, timeout=0.05)

    assert result.ok, result.error
    assert result.skip_reasons == {"TimeoutError": 1}


def test_not_following_the_timeout_is_asyncio_wait_for() -> None:
    result = run_pipeline(_Timed.name, params={"own_s": 10, "timeout": 0.05}, wrap=False)

    assert "timed out after 0.05s" in str(result.error)


@pytest.mark.usefixtures("long_runs")
@pytest.mark.parametrize("own_s, timeout, timed_out", [(0, 30, False), (10, 0.05, True)])
def test_a_record_destination_route_while_following(
    own_s: float, timeout: float, timed_out: bool
) -> None:
    from reflowfy.core.async_utils import run_coroutine_sync

    async def route() -> Any:
        return await _within(follow_timed_route(), {"timeout": timeout}).route(
            [{"id": 1}], {"own_s": own_s}
        )

    with follow_starts(_slow_follower), collect_starts():
        if timed_out:
            with pytest.raises(Exception, match="TimeoutError"):
                run_coroutine_sync(route())
        else:
            assert run_coroutine_sync(route()).skip_reasons == {}


def test_a_start_request_error_still_propagates_when_following() -> None:
    with follow_starts(lambda request, depth: None):
        with collect_starts():
            with pytest.raises(PipelineStartError):
                start_pipeline("follow_no_such_pipeline")


def test_child_run_dict_without_reports() -> None:
    child = ChildRun(request=StartRequest(_Child.name, records=[1, 2]), depth=2)
    assert child.ok
    assert child.to_dict() == {
        "pipeline": _Child.name,
        "depth": 2,
        "origin": "call",
        "records": 2,
        "params": {},
        "rate_limit": None,
        "batches": [],
        "ok": True,
    }


def test_records_in_a_child_dict() -> None:
    data: Dict[str, Any] = BatchReport(children=[]).to_dict()
    assert "children" not in data and "start_notes" not in data


def test_the_follow_clock_counts_overlapping_runs_once() -> None:
    from reflowfy.core.start_buffer import FollowClock

    clock = FollowClock()
    assert clock.seconds() == 0.0
    clock.enter()
    clock.enter()  # a second run starts while the first is still going
    time.sleep(0.05)
    clock.leave()
    assert clock.seconds() >= 0.05  # still running: counted up to now
    clock.leave()
    total = clock.seconds()
    time.sleep(0.02)
    assert 0.05 <= clock.seconds() == total < 1  # stopped: no longer grows


def test_cancelling_a_timed_call_while_following_cancels_its_work() -> None:
    from reflowfy.core.async_utils import run_coroutine_sync, wait_for

    cancelled: List[str] = []

    async def work() -> None:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.append("inner")
            raise

    async def main() -> None:
        outer = asyncio.ensure_future(wait_for(work, 5))
        await asyncio.sleep(0.01)
        outer.cancel()
        await asyncio.gather(outer, return_exceptions=True)

    with follow_starts(lambda request, depth: None):
        run_coroutine_sync(main())
    assert cancelled == ["inner"]


@transformation(per_record=True, concurrency=2, timeout=30)
async def follow_one_asks_one_waits(record: Any, params: Any) -> Any:
    if record["id"] == 0:
        start_pipeline(_Child.name, records=[0])  # blocks the loop for the child's run
    else:
        await asyncio.sleep(0.05)  # real async work, in flight while the loop is blocked
    return record


class _Siblings(_Parent):
    name = "follow_siblings"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": 0}, {"id": 1}])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [follow_one_asks_one_waits]


@pytest.mark.usefixtures("long_runs")
def test_a_sibling_record_is_not_timed_out_by_a_run_that_blocks_the_loop() -> None:
    with follow_starts(lambda request, depth: time.sleep(0.5)):
        result = run_pipeline(_Siblings.name, wrap=False)

    assert result.ok, result.error
    assert len(result.jobs[0].records) == 2


def test_runs_followed_from_another_depth_do_not_pause_this_one() -> None:
    from reflowfy.core.start_buffer import follow_seconds, timed_follow

    assert follow_seconds() == 0.0  # outside a job
    with collect_starts(depth=7):
        before = follow_seconds()
        with timed_follow(8):
            time.sleep(0.02)
        assert follow_seconds() == before
        with timed_follow(7):
            time.sleep(0.02)
        assert follow_seconds() >= before + 0.02
