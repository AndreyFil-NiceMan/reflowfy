"""The spans of a job, a plan and a child run: their tree, what they carry, and which
jobs' traces are kept (``core/spans.py``, ``observability/tracing.py``).

The worker runs a real job row (SQLite) with a real SDK tracer whose exporter is a list.
"""

from types import SimpleNamespace
from typing import Any, Dict, List, Literal, Optional

from typing_extensions import TypedDict

import asyncio
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanContext, StatusCode, TraceFlags

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from manager_fakes import FakeDispatcher
from reflowfy import (
    AbstractPipeline,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    destination,
    fan_out,
    job,
    transformation,
)
from reflowfy.core import spans
from reflowfy.core.exceptions import DestinationError
from reflowfy.core.record_rate import RecordRateStopped
from reflowfy.destinations.api import api_destination
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.kafka import kafka_destination
from reflowfy.destinations.pipeline import PipelineDestination
from reflowfy.observability import tracing
from reflowfy.observability.tracing import JobSpanBuffer, TraceSettings
import reflowfy.reflow_manager.pipeline_runner as pipeline_runner_mod
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner
from reflowfy.store.models import Base, Execution, Job, PipelineStart
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats, merge_parked_stats
from reflowfy.worker.record_claims import RecordClaims
from test_worker_executor_paths import (
    _make_db,
    _payload,
    _rows,
    capture_logs,
)
from test_worker_executor_paths import register as _register_fixture

register = _register_fixture  # the fixture, under its name

KEEP_ALL = TraceSettings(sample_ratio=1.0)
KEEP_FAILURES = TraceSettings(sample_ratio=0.0)


class Traces:
    """The exported spans, with the buffer that decides about them."""

    def __init__(self) -> None:
        self.exporter = InMemorySpanExporter()
        self.buffer = JobSpanBuffer(SimpleSpanProcessor(self.exporter), KEEP_ALL)
        self.provider = TracerProvider(sampler=tracing.sampler())
        self.provider.add_span_processor(self.buffer)

    def keep(self, settings: TraceSettings) -> None:
        self.buffer.settings = settings

    @property
    def spans(self) -> List[ReadableSpan]:
        return list(self.exporter.get_finished_spans())

    def names(self) -> List[str]:
        return [s.name for s in self.spans]

    def one(self, name: str) -> ReadableSpan:
        [span] = [s for s in self.spans if s.name == name]
        return span

    def children(self, name: str) -> List[str]:
        parent = self.one(name).context.span_id
        found = [s for s in self.spans if s.parent is not None and s.parent.span_id == parent]
        return [s.name for s in sorted(found, key=lambda s: s.start_time or 0)]


def attrs(span: ReadableSpan) -> Dict[str, Any]:
    """A span's attributes without the ``reflowfy.`` prefix."""
    return {k.removeprefix("reflowfy."): v for k, v in (span.attributes or {}).items()}


@pytest.fixture
def traces(monkeypatch: pytest.MonkeyPatch) -> Traces:
    kept = Traces()
    monkeypatch.setattr(spans, "_tracer", lambda: kept.provider.get_tracer("t"))
    monkeypatch.setattr(tracing, "_buffer", kept.buffer)
    return kept


class Sink(BaseDestination):
    """Sends into a list, failing the first ``failures`` times."""

    def __init__(self, name: str, failures: int = 0, permanent: bool = False) -> None:
        super().__init__(
            {"name": name}, RetryConfig(max_attempts=2, min_wait_seconds=0, max_wait_seconds=0)
        )
        self.failures = failures

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        if self.failures:
            self.failures -= 1
            raise DestinationError("sink", "secret-value is down")

    async def health_check(self) -> bool:
        return self.config["name"] != "unhealthy"

    def span_target(self) -> Dict[str, Any]:
        return {"topic": self.config["name"]}


class Pipe:
    """A pipeline as the worker reads one."""

    def __init__(self, name: str, destination: Any, steps: Any = (), **attributes: Any) -> None:
        self.name, self.destination, self.steps = name, destination, list(steps)
        self.__dict__.update(attributes)

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        return self.steps

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        return self.destination


class Known(TypedDict):
    id: Literal[1, 2, 3]


class Picky(Pipe):
    def should_apply_transformation(self, step: Any, params: Any, records: Any) -> bool:
        return step.name != "spans_batch"


@transformation(
    "spans_flaky", per_record=True, retry=RetryConfig(min_wait_seconds=0), concurrency=1
)
async def flaky(record: Any, params: Any, *, seen: List[Any]) -> Any:
    if record["id"] == 1 and not seen:
        seen.append(1)
        raise ConnectionError("secret-value")
    if record["id"] == 2:
        raise SkipRecord("no price")
    return record


@transformation("spans_lenient", per_record=True, on_error="skip")
def lenient(record: Any, params: Any) -> Any:
    if record["id"] == 3:
        raise KeyError("secret-value")
    return record


@transformation("spans_batch")
def batch(records: Any, params: Any) -> Any:
    return records


@transformation("spans_boom")
def boom(records: Any, params: Any) -> Any:
    raise ValueError("secret-value")


@transformation("spans_drop")
def drop(records: Any, params: Any) -> Any:
    raise SkipJob("not today")


async def run_job(tmp_path: Any, pipe: Pipe, register: Any, **payload: Any) -> Any:
    url = await _make_db(tmp_path, {"j": "dispatched"})
    register(pipe)
    worker = WorkerExecutor(database_url=url)
    try:
        await worker.execute_job(
            _payload(pipe.name, records=[{"id": i} for i in range(1, 5)], **payload)
        )
    finally:
        await worker.close()
    return (await _rows(url))["j"]


@pytest.mark.real_claim
class TestAJobsTrace:
    async def test_the_tree_from_the_fetch_to_each_destination(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        down = Sink("down", failures=9)
        pipe = Picky(
            "spans_all",
            fan_out(Sink("eu", failures=1), down, optional=[down]),
            [flaky(seen=[]), batch(), lenient()],
            record_type=Dict[str, Any],
        )
        row = await run_job(tmp_path, pipe, register)

        assert row.state == "completed", row.error_message
        assert traces.children("process_job") == [
            "source.fetch",
            "record_type.validate",
            "transform spans_flaky",
            "transform spans_batch",
            "transform spans_lenient",
            "route fan_out",
            "destination.health_check",
            "destination.send",
        ]
        assert traces.children("destination.send") == ["send Sink", "send Sink"]

        fetch = attrs(traces.one("source.fetch"))
        assert fetch == {"source": "StaticSource", "records_out": 4}
        assert attrs(traces.one("record_type.validate"))["records_out"] == 4
        step = traces.one("transform spans_flaky")
        assert attrs(step) == {
            "mode": "per_record",
            "concurrency": 1,
            "records_in": 4,
            "records_out": 3,
            "records_skipped": 1,
        }
        [retry] = step.events
        assert retry.name == "retry" and dict(retry.attributes or {}) == {
            "step": "spans_flaky",
            "attempt": 1,
            "max_attempts": 3,
            "error_type": "ConnectionError",
        }
        assert attrs(traces.one("transform spans_batch"))["mode"] == "skipped"
        [failure] = traces.one("transform spans_lenient").events
        assert dict(failure.attributes or {}) == {"record_index": 1, "error_type": "KeyError"}
        assert attrs(traces.one("route fan_out"))["destinations"] == 2

        sends = {attrs(s)["topic"]: s for s in traces.spans if s.name == "send Sink"}
        assert [e.name for e in sends["eu"].events] == ["retry"]
        assert sends["eu"].status.status_code is StatusCode.UNSET
        # The optional destination that failed is a failed span in a job that completed.
        assert sends["down"].status.status_code is StatusCode.ERROR
        assert attrs(sends["down"])["optional"] is True
        assert attrs(sends["down"])["exception.type"] == "DestinationError"
        root = traces.one("process_job")
        assert root.status.status_code is StatusCode.UNSET and root.parent is None
        assert attrs(root)["outcome"] == "completed"
        assert "secret-value" not in " ".join(s.to_json() for s in traces.spans)

        assert row.stats["trace_id"] == format(root.context.trace_id, "032x")
        assert row.stats["trace_kept"] is True

    async def test_a_failed_job_is_kept_whatever_the_sample(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        traces.keep(KEEP_FAILURES)
        row = await run_job(tmp_path, Pipe("spans_failed", Sink("eu"), [boom()]), register)

        assert row.state == "failed" and row.stats["trace_kept"] is True
        for name in ("transform spans_boom", "process_job"):
            assert traces.one(name).status.status_code is StatusCode.ERROR, name
            assert attrs(traces.one(name))["exception.type"] == "ValueError", name
        assert "secret-value" not in " ".join(s.to_json() for s in traces.spans)

    @pytest.mark.parametrize("steps", ["true", "false"])
    async def test_an_error_without_a_message_still_fails_the_job_span(
        self,
        tmp_path: Any,
        register: Any,
        traces: Traces,
        monkeypatch: pytest.MonkeyPatch,
        steps: str,
    ) -> None:
        async def silent(*_: Any, **__: Any) -> None:
            raise TimeoutError()

        monkeypatch.setenv("REFLOWFY_TRACE_STEPS", steps)
        sink = Sink("eu")
        monkeypatch.setattr(sink, "send_with_retry", silent)
        row = await run_job(tmp_path, Pipe("spans_silent", sink), register)
        root = traces.one("process_job")
        assert row.state == "failed" and root.status.status_code is StatusCode.ERROR
        assert attrs(root)["exception.type"] == "TimeoutError"

    async def test_every_span_counts_its_records(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        sink = Sink("eu")

        @destination(name="spans_counted", per_record=True, concurrency=2)
        async def router(record: Any, runtime_params: Any) -> Any:
            if record["id"] == 2:
                raise SkipRecord("no region")
            return sink

        pipe = Picky(
            "spans_counts", router(), [batch()], record_type=Known, on_invalid_record="skip"
        )
        await run_job(tmp_path, pipe, register)
        found = {s.name: attrs(s) for s in traces.spans}
        found["process_job"].pop("batch", None)
        assert found == {
            "source.fetch": {"source": "StaticSource", "records_out": 4},
            "record_type.validate": {"records_in": 4, "records_out": 3, "records_skipped": 1},
            "transform spans_batch": {"mode": "skipped", "records_in": 3},
            "route spans_counted": {
                "records_in": 3,
                "records_out": 2,
                "records_skipped": 1,
                "destinations": 1,
                "concurrency": 2,
            },
            "destination.health_check": {},
            "destination.send": {"destination": "Sink", "records": 2},
            "send Sink": {"records": 2, "optional": False, "topic": "eu"},
            "process_job": {
                "kind": "job",
                "job_id": "j",
                "execution_id": "e",
                "pipeline": "spans_counts",
                "outcome": "completed",
                "records_in": 4,
                "records_out": 2,
                "records_skipped": 2,
            },
        }

    async def test_a_job_left_out_of_the_sample_exports_nothing_and_says_so(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        traces.keep(KEEP_FAILURES)
        row = await run_job(tmp_path, Pipe("spans_unkept", Sink("eu")), register)

        assert row.state == "completed" and traces.names() == []
        assert row.stats["trace_kept"] is False and len(row.stats["trace_id"]) == 32

    async def test_an_unhealthy_destination_is_a_destination_error(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        await run_job(tmp_path, Pipe("spans_sick", Sink("unhealthy")), register)
        assert attrs(traces.one("process_job"))["exception.type"] == "DestinationUnhealthy"
        assert (
            attrs(traces.one("destination.health_check"))["exception.type"]
            == "DestinationUnhealthy"
        )

    async def test_a_dropped_job_does_not_read_as_a_success_or_a_failure(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        await run_job(tmp_path, Pipe("spans_dropped", Sink("eu"), [drop()]), register)

        root, step = traces.one("process_job"), traces.one("transform spans_drop")
        assert (attrs(root)["outcome"], attrs(root).get("skip_reason")) == ("skipped", None)
        # The pipeline's own words may quote a record: on the row and in the log only.
        assert "not today" not in " ".join(s.to_json() for s in traces.spans)
        assert attrs(step)["stopped_by"] == "SkipJob"
        assert {root.status.status_code, step.status.status_code} == {StatusCode.UNSET}

    async def test_a_job_stopped_by_a_cancel_did_not_fail(
        self,
        tmp_path: Any,
        register: Any,
        traces: Traces,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def stopped(*_: Any, **__: Any) -> None:
            raise RecordRateStopped("the execution ended")

        sink = Sink("eu")
        monkeypatch.setattr(sink, "send_with_retry", stopped)
        row = await run_job(tmp_path, Pipe("spans_stopped", sink), register)
        root, send = traces.one("process_job"), traces.one("destination.send")
        assert attrs(root)["outcome"] == "record_rate_stopped"
        assert attrs(send)["stopped_by"] == "RecordRateStopped"
        assert {root.status.status_code, send.status.status_code} == {StatusCode.UNSET}

        traces.exporter.clear()
        traces.keep(KEEP_FAILURES)
        again = tmp_path / "again"
        again.mkdir()
        row = await run_job(again, Pipe("spans_stopped", sink), register)
        assert row.stats["trace_kept"] is False and traces.names() == []

    async def test_a_send_cut_short_by_anothers_failure_is_not_a_failure(
        self, tmp_path: Any, register: Any, traces: Traces, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def endless(*_: Any, **__: Any) -> None:
            await asyncio.sleep(60)

        waiting = Sink("eu")
        monkeypatch.setattr(waiting, "send_with_retry", endless)
        both = fan_out(waiting, Sink("down", failures=9))
        row = await run_job(tmp_path, Pipe("spans_cut_short", both), register)
        assert row.state == "failed"
        ended = sorted(
            (s.status.status_code is StatusCode.ERROR, attrs(s).get("stopped_by"))
            for s in traces.spans
            if s.name == "send Sink"
        )
        assert ended == [(False, "CancelledError"), (True, None)]

    @pytest.mark.parametrize("on_error", ["skip", "fail"])
    async def test_a_record_whose_router_raised_is_an_event_on_the_route(
        self, tmp_path: Any, register: Any, traces: Traces, on_error: Any
    ) -> None:
        sink = Sink("eu")

        @destination(name="spans_router", per_record=True, on_error=on_error)
        def router(record: Any, runtime_params: Any) -> Any:
            if record["id"] == 3:
                raise KeyError("secret-value")
            return sink

        row = await run_job(tmp_path, Pipe(f"spans_route_{on_error}", router()), register)
        assert row.state == ("completed" if on_error == "skip" else "failed")
        [failure] = traces.one("route spans_router").events
        assert (failure.name, dict(failure.attributes or {})) == (
            "record_failed",
            {"record_index": 2, "error_type": "KeyError"},
        )
        assert "secret-value" not in " ".join(s.to_json() for s in traces.spans)

    async def test_a_target_that_cannot_be_read_does_not_fail_the_job(
        self, tmp_path: Any, register: Any, traces: Traces, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sink = Sink("eu")

        def broken() -> Dict[str, Any]:
            raise ValueError("no such setting")

        monkeypatch.setattr(sink, "span_target", broken)
        with capture_logs("reflowfy.core.spans") as logs:
            row = await run_job(tmp_path, Pipe("spans_broken", sink), register)
        assert row.state == "completed" and logs == ["Span not described"]

    async def test_dedup_is_a_step(
        self,
        tmp_path: Any,
        register: Any,
        traces: Traces,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async def claim(self: Any, pipeline: Any, name: str, records: Any, *_: Any):
            return records[:1], False

        monkeypatch.setattr(RecordClaims, "claim", claim)
        await run_job(tmp_path, Pipe("spans_dedup", Sink("eu")), register, dedup_check=True)
        assert attrs(traces.one("dedup")) == {
            "records_in": 4,
            "records_out": 1,
            "records_deduplicated": 3,
        }

    async def test_the_job_links_to_its_plan_in_a_trace_of_its_own(
        self, tmp_path: Any, register: Any, traces: Traces
    ) -> None:
        metadata: Dict[str, Any] = {"runtime_params": {}, "batch_number": 3}
        with spans.open_step("plan"):
            tracing.inject_trace_context(metadata)
        plan = traces.one("plan").context
        await run_job(tmp_path, Pipe("spans_link", Sink("eu")), register, metadata=metadata)

        root = traces.one("process_job")
        [link] = root.links
        assert (link.context.trace_id, link.context.span_id) == (plan.trace_id, plan.span_id)
        assert root.context.trace_id != plan.trace_id and attrs(root)["batch"] == 3

    async def test_steps_can_be_turned_off(
        self,
        tmp_path: Any,
        register: Any,
        traces: Traces,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("REFLOWFY_TRACE_STEPS", "false")
        inside: List[Any] = []
        sink = Sink("eu")

        async def send(*_: Any, **__: Any) -> None:
            inside.append(trace.get_current_span().get_span_context().span_id)

        monkeypatch.setattr(sink, "send_with_retry", send)
        await run_job(tmp_path, Pipe("spans_rootonly", sink, [batch()]), register)
        assert traces.names() == ["process_job"]
        # A log line written inside a step still carries the job's ids.
        assert inside == [traces.one("process_job").context.span_id]


class Planned(AbstractPipeline[RuntimeParams]):
    """Two jobs, planned by the manager."""

    name = "spans_planned"
    rate_limit = 60
    record_rate_limit = 900

    def define_jobs(self, runtime_params: Any) -> Any:
        if runtime_params.get("broken"):
            raise ValueError("secret-value")
        yield job([{"id": 1}])
        yield job([{"id": 2}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return Sink("eu")


class TestAPlansTrace:
    @pytest.fixture
    def plan(self, tmp_path: Any, traces: Traces, monkeypatch: pytest.MonkeyPatch) -> Any:
        engine = create_engine(f"sqlite:///{tmp_path}/plan.db", connect_args={"timeout": 30})
        Base.metadata.create_all(engine)
        monkeypatch.setattr(PipelineRunner, "_drive_execution", lambda *a, **k: (0, 0, 0))

        def run(
            params: Dict[str, Any],
            depth: int = 0,
            traceparent: Optional[str] = None,
            state: str = "pending",
        ) -> Any:
            with sessionmaker(bind=engine)() as db:
                db.add(
                    Execution(
                        execution_id="e",
                        pipeline_name=Planned.name,
                        state=state,
                        plan_complete=False,
                        depth=depth,
                    )
                )
                if depth:
                    db.add(
                        PipelineStart(
                            execution_id="e",
                            parent_execution_id="parent",
                            parent_job_id="asker",
                            pipeline_name=Planned.name,
                            params={},
                            traceparent=traceparent,
                        )
                    )
                db.commit()
                runner = PipelineRunner(ExecutionManager(db), JobManager(db), FakeDispatcher(db))
                runner.run_pipeline_jobs("e", Planned.name, params)
                return [row.job_payload for row in db.query(Job).all()]

        yield run
        engine.dispose()

    def test_one_span_per_run_that_every_job_names(self, plan: Any, traces: Traces) -> None:
        payloads = plan({})
        span = traces.one("plan")
        assert attrs(span) == {
            "kind": "plan",
            "pipeline": Planned.name,
            "execution_id": "e",
            "jobs_planned": 2,
            "rate_limit": 60,
            "record_rate_limit": 900,
        }
        linked = [tracing.linked_span(p["metadata"]) for p in payloads]
        assert [c is not None and c.span_id for c in linked] == [span.context.span_id] * 2

    @pytest.mark.parametrize("state", ["cancelled", "pending"])
    def test_a_plan_cut_short_by_a_cancel_says_so(
        self, plan: Any, traces: Traces, monkeypatch: pytest.MonkeyPatch, state: str
    ) -> None:
        """Cancelled before planning began, or while it went on."""
        if state == "pending":
            monkeypatch.setattr(PipelineRunner, "_execution_state", lambda *_: "cancelled")
            clock = iter(range(0, 10_000, 5))
            monkeypatch.setattr(
                pipeline_runner_mod, "time", SimpleNamespace(time=lambda: next(clock))
            )
        plan({}, state=state)
        span = traces.one("plan")
        assert attrs(span)["aborted"] is True and "jobs_planned" not in attrs(span)
        assert span.status.status_code is StatusCode.UNSET

    def test_a_run_nobody_asked_for_does_not_look_up_who_asked(
        self, plan: Any, traces: Traces, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        asked: List[str] = []
        monkeypatch.setattr(pipeline_runner_mod, "_asking_job_span", lambda _, e: asked.append(e))
        plan({})
        assert asked == []

    def test_an_untraced_child_does_not_look_up_who_asked(
        self, plan: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        asked: List[str] = []
        monkeypatch.setattr(pipeline_runner_mod, "_asking_job_span", lambda _, e: asked.append(e))
        monkeypatch.setattr(spans, "_tracer", lambda: trace.NoOpTracer())
        plan({}, depth=1)
        assert asked == []

    def test_a_plan_that_failed_is_a_failed_span(self, plan: Any, traces: Traces) -> None:
        with pytest.raises(Exception):
            plan({"broken": True})
        assert traces.one("plan").status.status_code is StatusCode.ERROR

    def test_a_child_runs_plan_links_to_the_job_that_asked(self, plan: Any, traces: Traces) -> None:
        plan({}, depth=1, traceparent=f"00-{'a' * 32}-{'b' * 16}-01")
        [link] = traces.one("plan").links
        assert format(link.context.trace_id, "032x") == "a" * 32
        assert format(link.context.span_id, "016x") == "b" * 16

    def test_a_child_asked_for_without_tracing_links_to_nothing(
        self, plan: Any, traces: Traces
    ) -> None:
        plan({}, depth=1)
        assert list(traces.one("plan").links) == []


class TestOpenSpan:
    def test_an_error_the_caller_is_handling_is_not_the_spans(self, traces: Traces) -> None:
        try:
            raise ValueError("outer")
        except ValueError:
            with spans.open_step("inside"):
                pass
        assert traces.one("inside").status.status_code is StatusCode.UNSET

    def test_close_ends_once_and_restores_the_span_around_it(self, traces: Traces) -> None:
        before = trace.get_current_span()
        span = spans.open_root("plan", spans.PLAN_KIND)
        assert trace.get_current_span() is span.span
        span.follows(None)
        span.close(jobs_planned=2)
        span.close(jobs_planned=9)
        assert trace.get_current_span() is before
        assert attrs(traces.one("plan")) == {"kind": "plan", "jobs_planned": 2}

    def test_a_root_joins_no_trace_whatever_span_is_current(self, traces: Traces) -> None:
        with spans.open_step("GET /run") as request:
            with spans.open_root("plan", spans.PLAN_KIND):
                pass
        plan = traces.one("plan")
        assert plan.parent is None
        assert plan.context.trace_id != request.span.get_span_context().trace_id

    @pytest.mark.parametrize(
        "value, on", [("true", True), ("", True), ("false", False), ("0", False), ("no", False)]
    )
    def test_steps_enabled(self, monkeypatch: pytest.MonkeyPatch, value: str, on: bool) -> None:
        monkeypatch.setenv("REFLOWFY_TRACE_STEPS", value)
        assert spans.steps_enabled() is on

    def test_events_are_capped_and_the_rest_counted(self, traces: Traces) -> None:
        with spans.open_step("busy"):
            for i in range(spans.MAX_EVENTS + 3):
                spans.add_event("retry", record_index=i)
        busy = traces.one("busy")
        assert len(busy.events) == spans.MAX_EVENTS and attrs(busy)["events_dropped"] == 3

    def test_a_destination_is_not_asked_for_a_span_nobody_records(self) -> None:
        asked: List[str] = []
        spans.annotate(lambda: asked.append("target") or {})
        assert asked == []


class TestWhichTracesAreKept:
    def test_failed_slow_or_sampled(self) -> None:
        settings = TraceSettings(sample_ratio=0.5, slow_job_seconds=10)
        low, high = 1, (1 << 64) - 1
        assert settings.keeps(low, failed=False, seconds=1)
        assert not settings.keeps(high, failed=False, seconds=1)
        assert settings.keeps(high, failed=True, seconds=1)
        assert settings.keeps(high, failed=False, seconds=10)
        assert not settings._replace(keep_errors=False).keeps(high, failed=True, seconds=1)

    def test_settings_from_the_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in ("OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG"):
            monkeypatch.delenv(name, raising=False)
        assert TraceSettings.from_env() == TraceSettings(sample_ratio=1.0)
        # Unset, jobs are sampled as the standard variables say.
        monkeypatch.setenv("OTEL_TRACES_SAMPLER", "parentbased_traceidratio")
        monkeypatch.setenv("OTEL_TRACES_SAMPLER_ARG", "0.2")
        assert TraceSettings.from_env().sample_ratio == 0.2
        monkeypatch.setenv("OTEL_TRACES_SAMPLER", "always_off")
        assert TraceSettings.from_env().sample_ratio == 0.0

        monkeypatch.setenv("REFLOWFY_TRACE_SAMPLE_RATIO", "7")
        monkeypatch.setenv("REFLOWFY_TRACE_KEEP_ERRORS", "false")
        monkeypatch.setenv("REFLOWFY_TRACE_SLOW_JOB_SECONDS", "30")
        monkeypatch.setenv("REFLOWFY_TRACE_MAX_BUFFERED_SPANS", "50")
        assert TraceSettings.from_env() == TraceSettings(1.0, False, 30.0, 50)

    def test_a_setting_that_is_no_number_is_said_and_left_out(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("REFLOWFY_TRACE_SLOW_JOB_SECONDS", "soon")
        monkeypatch.setenv("REFLOWFY_TRACE_MAX_BUFFERED_SPANS", "inf")
        with capture_logs("reflowfy.observability.tracing") as logs:
            settings = TraceSettings.from_env()
        assert (settings.slow_job_seconds, settings.max_buffered_spans) == (None, 500)
        assert logs == [
            "REFLOWFY_TRACE_SLOW_JOB_SECONDS is not a number; using 0.0",
            "REFLOWFY_TRACE_MAX_BUFFERED_SPANS is not a number; using 500",
        ]

    def test_a_jobs_spans_past_the_cap_are_counted_on_its_root(self, traces: Traces) -> None:
        traces.keep(KEEP_ALL._replace(max_buffered_spans=2))
        with spans.open_root("process_job", spans.JOB_KIND) as root:
            with spans.open_step("step"):
                for i in range(5):
                    with spans.open_step(f"s{i}"):
                        pass
            root.set(spans_dropped=tracing.job_spans_dropped())
        assert traces.names() == ["s0", "s1", "step", "process_job"]
        assert attrs(traces.one("process_job"))["spans_dropped"] == 3

    def test_past_the_cap_the_steps_and_the_failure_are_still_there(self, traces: Traces) -> None:
        """They end last: the step after all its sends, the failed one after the others."""
        traces.keep(KEEP_ALL._replace(max_buffered_spans=3))
        with pytest.raises(ValueError):
            with spans.open_root("process_job", spans.JOB_KIND) as root:
                with spans.open_step("destination.send"):
                    for i in range(10):
                        with spans.open_step(f"send {i}"):
                            pass
                    for i in range(3):
                        with pytest.raises(KeyError), spans.open_step(f"optional {i}"):
                            raise KeyError("x")
                    root.set(spans_dropped=tracing.job_spans_dropped())
                    with spans.open_step("send 10"):
                        raise ValueError("x")
        assert traces.names() == [
            *(f"send {i}" for i in range(3)),
            *(f"optional {i}" for i in range(3)),
            "destination.send",
            "process_job",
        ]
        assert attrs(traces.one("process_job"))["spans_dropped"] == 7

    def test_undecided_a_job_is_kept_by_how_its_span_ended(self, traces: Traces) -> None:
        traces.keep(KEEP_FAILURES)
        with spans.open_root("redelivered", spans.JOB_KIND):
            pass
        with pytest.raises(KeyboardInterrupt):
            with spans.open_root("shut_down", spans.JOB_KIND):
                raise KeyboardInterrupt
        assert traces.names() == ["shut_down"]
        assert traces.buffer._jobs == {}  # kept or not, nothing of an ended job stays

    def test_once_kept_a_trace_stays_kept(self, traces: Traces) -> None:
        traces.keep(KEEP_FAILURES)
        with spans.open_root("process_job", spans.JOB_KIND):
            decided = [tracing.decide_job_trace(f, seconds=1) for f in (False, True, False)]
        assert [d is not None and d[1] for d in decided] == [False, True, True]
        assert traces.names() == ["process_job"]

    def test_outside_a_job_there_is_nothing_to_decide(self, traces: Traces) -> None:
        assert tracing.decide_job_trace(failed=True, seconds=1) is None
        with spans.open_step("request"):
            assert tracing.decide_job_trace(failed=True, seconds=1) is None
        assert traces.names() == ["request"]  # no job's: straight through

    def test_without_tracing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(tracing, "_buffer", None)
        assert tracing.decide_job_trace(failed=True, seconds=1) is None
        assert tracing.job_spans_dropped() == 0

    def test_flush_and_shutdown_reach_the_exporter(self, traces: Traces) -> None:
        reached: List[str] = []
        behind: Any = traces.buffer._export
        behind.force_flush = lambda timeout_millis: reached.append(f"flush {timeout_millis}") or 7
        behind.shutdown = lambda: reached.append("shutdown")
        assert traces.buffer.force_flush(50) == 7
        traces.buffer.shutdown()
        assert reached == ["flush 50", "shutdown"]

    def test_requests_follow_the_standard_sampler_and_jobs_do_not(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("OTEL_TRACES_SAMPLER", "always_off")
        tracer = TracerProvider(sampler=tracing.sampler()).get_tracer("t")
        assert not tracer.start_span("GET /executions").is_recording()
        assert tracer.start_span("plan", attributes={spans.ROOT_KIND: "plan"}).is_recording()
        # A caller's own trace goes on: a request with a sampled parent is recorded.
        caller = SpanContext(1, 2, is_remote=True, trace_flags=TraceFlags(1))
        joined = trace.set_span_in_context(trace.NonRecordingSpan(caller))
        assert tracer.start_span("GET /executions", context=joined).is_recording()
        assert "ReflowfyRoots" in tracing.sampler().get_description()

    def test_a_parked_job_points_at_a_trace_that_was_kept(self) -> None:
        kept = {"trace_id": "a", "trace_kept": True}
        unkept = {"trace_id": "b", "trace_kept": False, "success": True}
        last = {"trace_id": "c", "trace_kept": True, "success": True}
        found = [
            merge_parked_stats(before, now)
            for before, now in ((kept, unkept), (unkept, last), (kept, last))
        ]
        assert [(m["trace_id"], m["trace_kept"]) for m in found] == [
            ("a", True),
            ("c", True),
            ("c", True),
        ]

    def test_without_tracing_the_row_names_no_trace(self) -> None:
        assert not {"trace_id", "trace_kept"} & set(JobStats().to_dict())


def test_where_a_destination_writes_never_holds_a_credential() -> None:
    url = "https://user:pw@{region}.crm.internal/items/{id}?token=t"
    assert api_destination(url=url, per_record=True).span_target() == {
        "host": "{region}.crm.internal"
    }
    kafka = kafka_destination(bootstrap_servers="b:9092", topic="orders")
    assert kafka.span_target() == {"topic": "orders"}
    pipeline = PipelineDestination.__new__(PipelineDestination)
    pipeline.pipeline = "child"
    assert pipeline.span_target() == {"target_pipeline": "child"}
    assert BaseDestination.span_target(kafka) == {}
