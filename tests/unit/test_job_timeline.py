"""``stats["timeline"]``: when each step of a job ran and which one failed, without a trace
(``core.spans.record_timeline``)."""

import asyncio
import logging
from typing import Any, Dict, List

import pytest

from reflowfy import SkipJob, fan_out, transformation
from reflowfy.contracts.jobs import JobStats as StatsAnswer
from reflowfy.core import spans
from reflowfy.core.record_rate import RecordRateStopped
from reflowfy.core.spans import MAX_TIMELINE, open_step, record_timeline
from reflowfy.worker import job_timeout
from reflowfy.worker.job_stats import JobStats, merge_parked_stats
from test_job_spans import Picky, Pipe, Sink, batch, boom, drop, run_job
from test_worker_executor_paths import register as _register_fixture

register = _register_fixture  # the fixture, under its name


def names(timeline: List[Dict[str, Any]]) -> List[str]:
    return [step["step"] for step in timeline]


def failed(timeline: List[Dict[str, Any]]) -> List[str]:
    return [step["step"] for step in timeline if step.get("failed")]


@pytest.mark.real_claim
class TestOnTheJobRow:
    async def test_every_step_from_the_fetch_to_the_send(
        self, tmp_path: Any, register: Any
    ) -> None:
        pipe = Pipe("line_all", fan_out(Sink("eu"), Sink("us")), [batch()], record_type=dict)
        row = await run_job(tmp_path, pipe, register, dedup_check=True)

        assert row.state == "completed", row.error_message
        timeline = row.stats["timeline"]
        # The two sends are parts of destination.send, not steps.
        assert names(timeline) == [
            "source.fetch",
            "record_type.validate",
            "transform spans_batch",
            "route fan_out",
            "dedup",
            "destination.health_check",
            "destination.send",
        ]
        assert timeline[0]["records_out"] == 4
        assert (timeline[4]["records_in"], timeline[4]["records_out"]) == (4, 4)
        ends = [s["start_ms"] + s["duration_ms"] for s in timeline]
        starts = [s["start_ms"] for s in timeline]
        assert all(end <= start + 0.2 for end, start in zip(ends, starts[1:], strict=False))
        assert failed(timeline) == []
        assert StatsAnswer.model_validate(row.stats).timeline is not None

    async def test_the_transformation_that_raised(
        self, tmp_path: Any, register: Any, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.ERROR, logger="reflowfy"):
            row = await run_job(
                tmp_path, Pipe("line_boom", Sink("eu"), [batch(), boom()]), register
            )
        assert row.state == "failed"
        assert names(row.stats["timeline"])[-1:] == failed(row.stats["timeline"])
        assert failed(row.stats["timeline"]) == ["transform spans_boom"]
        assert "secret-value" not in str(row.stats["timeline"])
        [line] = [r for r in caplog.records if getattr(r, "event", "") == "job_failed"]
        assert getattr(line, "failed_step") == "transform spans_boom"

    async def test_a_declined_step_does_not_look_like_one_that_ran(
        self, tmp_path: Any, register: Any
    ) -> None:
        # The failed job has no stats["steps"]: its timeline is all there is.
        row = await run_job(tmp_path, Picky("line_no", Sink("eu"), [batch(), boom()]), register)
        _, declined, broke = row.stats["timeline"]
        assert (declined["step"], declined["mode"]) == ("transform spans_batch", "skipped")
        assert broke["failed"] and broke.get("mode") != "skipped"

    async def test_a_send_that_failed_is_timed(self, tmp_path: Any, register: Any) -> None:
        row = await run_job(tmp_path, Pipe("line_send", Sink("eu", failures=9)), register)
        last = row.stats["timeline"][-1]
        assert (last["step"], last["failed"]) == ("destination.send", True)
        assert last["duration_ms"] >= 0

    async def test_an_unhealthy_destination(
        self, tmp_path: Any, register: Any, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.ERROR, logger="reflowfy"):
            row = await run_job(tmp_path, Pipe("line_sick", Sink("unhealthy")), register)
        [line] = [r for r in caplog.records if getattr(r, "event", "") == "destination_unhealthy"]
        assert getattr(line, "failed_step") == "destination.health_check"
        assert getattr(line, "error_type") == "DestinationError"
        assert row.state == "failed"
        assert failed(row.stats["timeline"]) == ["destination.health_check"]
        assert row.stats["records_output"] == 0  # nothing was sent
        assert row.stats["error_type"] == "DestinationError"

    async def test_a_dropped_job_failed_nowhere(self, tmp_path: Any, register: Any) -> None:
        row = await run_job(tmp_path, Pipe("line_drop", Sink("eu"), [drop()]), register)
        assert row.state == "completed"
        assert names(row.stats["timeline"]) == ["source.fetch", "transform spans_drop"]
        assert failed(row.stats["timeline"]) == []

    async def test_the_step_a_time_limit_ended(
        self, tmp_path: Any, register: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        @transformation("line_hangs")
        async def hangs(records: Any, params: Any) -> Any:
            await asyncio.sleep(60)

        monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "0.3")
        row = await run_job(tmp_path, Pipe("line_timeout", Sink("eu"), [hangs()]), register)
        assert row.stats["error_type"] == "JobTimeoutError"
        assert failed(row.stats["timeline"]) == ["transform line_hangs"]

    async def test_a_step_that_ignores_the_time_limit(
        self, tmp_path: Any, register: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        let_go = asyncio.Event()

        @transformation("line_stuck")
        async def stuck(records: Any, params: Any) -> Any:
            while not let_go.is_set():
                try:
                    await let_go.wait()
                except asyncio.CancelledError:
                    pass
            return records

        monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "0.3")
        monkeypatch.setattr(job_timeout, "CANCEL_GRACE_SECONDS", 0.2)
        row = await run_job(tmp_path, Pipe("line_stuck", Sink("eu"), [stuck()]), register)
        let_go.set()
        assert row.stats["error_type"] == "JobTimeoutError"
        last = row.stats["timeline"][-1]
        assert (last["step"], last["failed"]) == ("transform line_stuck", True)
        assert last["duration_ms"] >= 200


class TestRecordTimeline:
    def test_nothing_is_kept_outside_a_job(self) -> None:
        timeline: List[Dict[str, Any]] = []
        with record_timeline(timeline):
            pass
        with open_step("source.fetch"):
            pass
        assert timeline == []

    @pytest.mark.parametrize("stop", [SkipJob("why"), RecordRateStopped("ended")])
    def test_a_stop_is_not_a_failure(self, stop: Exception) -> None:
        timeline: List[Dict[str, Any]] = []
        with record_timeline(timeline), pytest.raises(type(stop)):
            with open_step("destination.send"):
                raise stop
        assert failed(timeline) == []

    def test_past_the_cap_the_last_step_is_kept(self) -> None:
        timeline: List[Dict[str, Any]] = []
        with record_timeline(timeline):
            for n in range(MAX_TIMELINE + 5):
                open_step(f"transform {n}").close()
            open_step("destination.send").close()
        assert len(timeline) == MAX_TIMELINE
        assert names(timeline)[-2:] == [f"transform {MAX_TIMELINE - 2}", "destination.send"]

    def test_with_the_steps_of_traces_off(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("REFLOWFY_TRACE_STEPS", "false")
        timeline: List[Dict[str, Any]] = []
        with record_timeline(timeline), open_step("source.fetch") as step:
            step.set(records_out=2)
        assert not spans.steps_enabled()
        assert (names(timeline), timeline[0]["records_out"]) == (["source.fetch"], 2)


class TestOnTheStats:
    def test_a_step_still_running_is_the_failed_one(self) -> None:
        stats = JobStats()
        with record_timeline(stats.timeline):
            open_step("source.fetch").close()
            assert stats.failed_step is None
            hung = open_step("transform hangs")
            assert stats.failed_step == "transform hangs"
            stats.end_time = stats.start_time + 5
            saved = stats.to_dict()["timeline"]
            hung.close()
        # It ends where the job did, and what was saved does not change afterwards.
        assert saved[1]["start_ms"] + saved[1]["duration_ms"] == pytest.approx(5000, abs=0.2)
        assert failed(saved) == ["transform hangs"]

    def test_a_step_the_job_waits_in_did_not_fail(self) -> None:
        stats = JobStats()
        stats.success = True  # back in the queue: another job holds its records
        with record_timeline(stats.timeline), open_step("dedup"):
            [step] = stats.to_dict()["timeline"]
        assert step["duration_ms"] >= 0 and "failed" not in step

    def test_a_job_that_ran_no_step_has_none(self) -> None:
        assert "timeline" not in JobStats().to_dict()

    def test_a_parked_jobs_is_the_last_deliverys(self) -> None:
        first, last = ({"success": True, "timeline": [{"step": s}]} for s in ("a", "b"))
        assert merge_parked_stats(first, last)["timeline"] == [{"step": "b"}]
