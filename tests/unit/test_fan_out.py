"""Several destinations: a list or fan_out(...) from define_destination, and a
@destination(per_record=True) function that returns several (a per-record multicast).

Built on RecordDestination: every record joins each of its destinations' groups, each
group is sent and retried on its own, an optional one may fail without failing the job
(logged, ``destinations_failed_optional`` in the job's stats), and content dedup hashes
every (record, destination) pair.
"""

from reflowfy.destinations.decorators import destination
from typing import Any, Dict, List, Optional, cast

import pytest

from reflowfy.core.record_steps import default_record_concurrency
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.fan_out import FanOut, as_destination, fan_out
from reflowfy.destinations.record import RecordDestination, RecordDestinationError
from reflowfy.execution.job_runner import ROUTE_MODE, run_job_records_async
from reflowfy.sources.static import StaticSource
from reflowfy.worker.job_stats import JobStats
from test_record_destination import (  # type: ignore[import-not-found]
    Sink,
    _records,
    by_topic,
    by_topic_serial,
    by_topic_skip,
    dedup_worker,  # noqa: F401  (fixture)
    reset_sink,  # noqa: F401  (autouse fixture)
)
from test_worker_executor_paths import (  # type: ignore[import-not-found]
    _payload,
    capture_logs,
    processed,
    register,  # noqa: F401  (fixture)
    stub_worker,  # noqa: F401  (fixture)
)


class _Multi:
    """A pipeline whose define_destination returns whatever ``build()`` makes."""

    def __init__(self, name: str, build: Any):
        self.name = name
        self.build = build
        self.calls = 0

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        self.calls += 1
        return self.build()


async def _route_and_send(dest: RecordDestination, records: List[Any]) -> None:
    result = await dest.route(records, {})
    await dest.send_with_retry(result.records, {})


# ---------------------------------------------------------------- fan_out itself


class TestFanOut:
    async def test_every_record_goes_to_each_destination(self):
        dest = fan_out(Sink("a"), Sink("b"))
        records = _records("x", "y")
        await _route_and_send(dest, records)
        assert Sink.ledger == {"a": records, "b": records}
        assert len(dest.destinations) == 2 and dest.failed_optional == []

    def test_a_list_argument_is_unpacked(self):
        a, b = Sink("a"), Sink("b")
        assert [d for d, _ in fan_out([a, b]).fixed_targets()] == [a, b]
        assert [d for d, _ in fan_out((a,), b).fixed_targets()] == [a, b]

    def test_as_destination_turns_a_list_into_a_fan_out(self):
        a = Sink("a")
        assert isinstance(as_destination([a, Sink("b")]), FanOut)
        assert isinstance(as_destination((a,)), FanOut)
        assert as_destination(a) is a

    def test_bad_arguments_fail_at_construction(self):
        with pytest.raises(ValueError, match="at least one"):
            fan_out()
        with pytest.raises(TypeError, match="str is not a destination"):
            fan_out(Sink("a"), "topic")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="FanOut is not a destination.*not another fan_out"):
            fan_out(fan_out(Sink("a")))
        with pytest.raises(ValueError, match="optional= destination must also be passed"):
            fan_out(Sink("a"), optional=[Sink("b")])

    async def test_identical_destinations_are_one_group(self):
        dest = fan_out(Sink("a"), Sink("a"))
        await _route_and_send(dest, _records("x"))
        assert len(dest.destinations) == 1 and Sink.ledger == {"a": _records("x")}

    async def test_each_destination_retries_on_its_own(self):
        Sink.fail_topics = {"b": 1}  # b fails once, then succeeds
        await _route_and_send(fan_out(Sink("a"), Sink("b")), _records("x"))
        assert Sink.send_calls == {"a": 1, "b": 2}  # a was not written twice

    async def test_a_required_destination_failing_fails_the_send(self):
        Sink.fail_topics = {"b": 9}
        with pytest.raises(Exception, match="broker down"):
            await _route_and_send(fan_out(Sink("a"), Sink("b")), _records("x"))

    async def test_an_optional_destination_failing_is_logged_and_counted(self):
        Sink.fail_topics = {"b": 9}
        b = Sink("b")
        dest = fan_out(Sink("a"), b, optional=[b])
        with capture_logs("reflowfy.destinations.record") as logs:
            await _route_and_send(dest, _records("x", "y"))
        assert Sink.ledger == {"a": _records("x", "y")}
        assert dest.failed_optional == ["Sink"]
        assert dest._group_required == [True, False]  # a required, b optional
        assert any(
            "optional destination Sink failed, 2 records not written there" in m
            and "broker down" in m
            for m in logs
        )

    async def test_one_instance_used_for_two_jobs_starts_each_job_afresh(self):
        # A fan_out built once (in __init__) and returned by every define_destination:
        # the second job used to report the first job's failure as well, and keep its
        # records alive.
        class Broken(Sink):
            async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None):
                raise RuntimeError("down")

        b = Broken("b")
        dest = fan_out(Sink("a"), b, optional=[b])
        for job in ("x", "y"):
            await _route_and_send(dest, _records(job))
            assert dest.failed_optional == ["Broken"]
            assert len(dest.destinations) == 2

    async def test_an_optional_failure_that_is_not_a_destination_error_logs_its_type(self):
        class Broken(Sink):
            async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None):
                raise RuntimeError("secret record value")

        b = Broken("b")
        dest = fan_out(Sink("a"), b, optional=[b])
        with capture_logs("reflowfy.destinations.record") as logs:
            result = await dest.route(_records("x"), {})
            await dest.send(result.records, {})  # plain send: same rule
        assert dest.failed_optional == ["Broken"]
        assert not any("secret record value" in m for m in logs)
        assert any(m.endswith(": RuntimeError") for m in logs)

    async def test_an_unhealthy_optional_destination_does_not_fail_the_health_check(self):
        Sink.unhealthy = {"b"}
        b = Sink("b")
        dest = fan_out(Sink("a"), b, optional=[b])
        await dest.route(_records("x"), {})
        with capture_logs("reflowfy.destinations.record") as logs:
            assert await dest.health_check()
        assert any("optional destination Sink is unhealthy" in m for m in logs)

        Sink.unhealthy = {"a"}
        assert not await dest.health_check()  # a required one still fails it

    async def test_an_unhealthy_optional_destination_is_not_sent_to(self):
        # It used to be sent to anyway, and its retries cost every job seconds to reach
        # the same failure.
        Sink.unhealthy = {"b"}
        b = Sink("b")
        dest = fan_out(Sink("a"), b, optional=[b])
        records = _records("x", "y")
        await dest.route(records, {})
        with capture_logs("reflowfy.destinations.record") as logs:
            assert await dest.health_check()
            await dest.send_with_retry(records, {})
        assert Sink.ledger == {"a": records}
        assert "b" not in Sink.send_calls
        assert dest.failed_optional == ["Sink"]
        assert any("is unhealthy; not sending to it" in m for m in logs)
        assert any(
            "optional destination Sink failed, 2 records not written there" in m
            and "its health check failed" in m
            for m in logs
        )

    async def test_a_destination_healthy_again_is_sent_to(self):
        Sink.unhealthy = {"b"}
        b = Sink("b")
        dest = fan_out(Sink("a"), b, optional=[b])
        records = _records("x")
        await dest.route(records, {})
        assert await dest.health_check()
        Sink.unhealthy = set()
        assert await dest.health_check()
        await dest.send_with_retry(records, {})
        assert Sink.ledger == {"a": records, "b": records}


# ---------------------------------------------------------------- multicast per record


@destination("fo_multicast", per_record=True)
def multicast(record: Any, params: Any) -> Any:
    if record["region"] == "both":
        return [Sink("t.a"), Sink("t.b")]
    if record["region"] == "maybe":
        audit = Sink("t.audit")
        return fan_out(Sink("t.a"), audit, optional=[audit])
    return Sink(f"t.{record['region']}")


class TestMulticast:
    async def test_a_record_function_may_return_several(self):
        dest = multicast()
        records = _records("both", "a", "b")
        await _route_and_send(dest, records)
        assert [r["id"] for r in Sink.ledger["t.a"]] == [1, 2]
        assert [r["id"] for r in Sink.ledger["t.b"]] == [1, 3]
        assert [d.config["topic"] for d in dest.destinations_for(records[0])] == ["t.a", "t.b"]

    async def test_a_group_is_required_once_any_record_requires_it(self):
        Sink.fail_topics = {"t.audit": 9}
        dest = multicast()
        await _route_and_send(dest, _records("maybe", "a"))
        assert dest.failed_optional == ["Sink"] and "t.audit" not in Sink.ledger

        @destination("fo_audit_required", per_record=True)
        def audit_required(record: Any, params: Any) -> Any:
            if record["region"] == "maybe":
                audit = Sink("t.audit")
                return fan_out(Sink("t.a"), audit, optional=[audit])
            return [Sink("t.a"), Sink("t.audit")]  # this record needs the audit

        Sink.fail_topics = {"t.audit": 9}
        with pytest.raises(Exception, match="broker down"):
            await _route_and_send(audit_required(), _records("maybe", "x"))

    @pytest.mark.parametrize("produced", [[], [Sink("a"), "x"], ["x"]])
    async def test_a_bad_list_fails_the_job(self, produced: Any):
        @destination("fo_bad_list", per_record=True)
        def bad(record: Any, params: Any) -> Any:
            return produced

        with pytest.raises(RecordDestinationError, match="returned list for record 1 of 1"):
            await bad().route(_records("x"), {})

    async def test_keep_only_narrows_a_records_destinations(self):
        dest = multicast()
        records = _records("both")
        result = await dest.route(records, {})
        b = dest.destinations_for(records[0])[1]
        dest.keep_only(records[0], [b])
        await dest.send_with_retry(result.records, {})
        assert set(Sink.ledger) == {"t.b"}


# ---------------------------------------------------------------- the job runner


class TestJobRunner:
    async def test_a_list_from_define_destination_is_routed_as_a_fan_out(self):
        pipe = _Multi("fo-runner", lambda: [Sink("a"), Sink("b")])
        records, sent, applied, dest = await run_job_records_async(
            StaticSource(_records("x", "y")), pipe, {}
        )
        assert isinstance(dest, FanOut) and len(dest.destinations) == 2
        assert (applied[-1].name, applied[-1].mode) == ("fan_out", ROUTE_MODE)
        assert sent == records


# ---------------------------------------------------------------- the worker


class TestWorker:
    async def test_an_optional_failure_completes_the_job_and_is_in_its_stats(
        self, register, stub_worker  # noqa: F811
    ):
        Sink.fail_topics = {"b": 9}

        def build() -> Any:
            b = Sink("b")
            return fan_out(Sink("a"), b, optional=[b])

        register(_Multi("fo-worker", build))
        before = processed("fo-worker", "completed")
        with capture_logs("reflowfy.destinations.record") as logs:
            ok = await stub_worker.execute_job(_payload("fo-worker", records=_records("x")))
        stats: JobStats = stub_worker.updates[-1]
        assert ok and stats.success
        assert stats.destinations == 2 and stats.destinations_failed_optional == 1
        assert stats.to_dict()["destinations_failed_optional"] == 1
        assert processed("fo-worker", "completed") == before + 1
        assert any("optional destination Sink failed" in m for m in logs)

    async def test_no_failures_reports_zero(self, register, stub_worker):  # noqa: F811
        register(_Multi("fo-worker-ok", lambda: [Sink("a"), Sink("b")]))
        assert await stub_worker.execute_job(_payload("fo-worker-ok", records=_records("x")))
        assert stub_worker.updates[-1].to_dict()["destinations_failed_optional"] == 0

    def test_other_jobs_have_no_optional_key(self):
        assert "destinations_failed_optional" not in JobStats().to_dict()

    async def test_a_required_failure_fails_the_job(self, register, stub_worker):  # noqa: F811
        Sink.fail_topics = {"b": 9}
        register(_Multi("fo-worker-fail", lambda: [Sink("a"), Sink("b")]))
        ok = await stub_worker.execute_job(_payload("fo-worker-fail", records=_records("x")))
        assert not ok and stub_worker.updates[-1].error_type == "DestinationError"


class TestWorkerDedup:
    async def _run(self, worker: Any, pipeline: str, job_id: str, records: List[Any]) -> JobStats:
        await worker.execute_job(
            _payload(pipeline, job_id=job_id, records=records, dedup_check=True)
        )
        return worker.updates[-1]

    async def test_each_record_destination_pair_is_claimed(
        self, register, dedup_worker  # noqa: F811
    ):
        build: Dict[str, Any] = {"targets": lambda: [Sink("a")]}
        register(_Multi("fo-dedup", lambda: build["targets"]()))
        first = await self._run(dedup_worker, "fo-dedup", "j1", _records("x", "y"))
        assert first.records_output == 2

        # Now to a and b: the records are already in a, so they go to b only.
        build["targets"] = lambda: [Sink("a"), Sink("b")]
        second = await self._run(dedup_worker, "fo-dedup", "j2", _records("x", "y"))
        assert second.records_output == 2 and second.records_deduplicated == 0
        assert len(Sink.ledger["a"]) == 2 and len(Sink.ledger["b"]) == 2

        third = await self._run(dedup_worker, "fo-dedup", "j3", _records("x", "y"))
        assert third.outcome == "deduplicated" and third.records_deduplicated == 2
        assert len(Sink.ledger["a"]) == 2 and len(Sink.ledger["b"]) == 2

    async def test_a_failed_optional_destination_gets_the_records_on_the_next_run(
        self, register: Any, dedup_worker: Any
    ):
        add_pipeline, worker = register, dedup_worker
        # Its claims were kept: once it recovered, the records were "deduplicated" and
        # never written there.

        def build() -> Any:
            b = Sink("b")
            return fan_out(Sink("a"), b, optional=[b])

        add_pipeline(_Multi("fo-dedup-optional", build))
        Sink.fail_topics = {"b": 99}
        first = await self._run(worker, "fo-dedup-optional", "j1", _records("x", "y"))
        assert first.success and first.destinations_failed_optional == 1
        assert len(Sink.ledger["a"]) == 2 and "b" not in Sink.ledger

        Sink.fail_topics = {}  # b is back
        second = await self._run(worker, "fo-dedup-optional", "j2", _records("x", "y"))
        assert second.records_output == 2 and second.records_deduplicated == 0
        assert len(Sink.ledger["a"]) == 2 and len(Sink.ledger["b"]) == 2


# ---------------------------------------------------------------- a per-record destination inside


class TestPerRecordInside:
    """``[by_topic, Sink("b")]``: each record goes where by_topic chooses, and to b."""

    async def test_a_bare_one_in_a_list_routes_each_record_and_sends_to_the_rest(self):
        dest = as_destination([by_topic, Sink("b")])
        assert isinstance(dest, FanOut)
        records = _records("eu", "us", "eu")
        await _route_and_send(dest, records)
        assert [r["id"] for r in Sink.ledger["dev.eu"]] == [1, 3]
        assert [r["id"] for r in Sink.ledger["dev.us"]] == [2]
        assert Sink.ledger["b"] == records
        assert [d.config["topic"] for d in dest.destinations_for(records[1])] == ["dev.us", "b"]

    async def test_called_in_fan_out_it_sees_the_runtime_params(self):
        dest = fan_out(Sink("b"), by_topic())
        result = await dest.route(_records("eu"), {"env": "prod"})
        await dest.send_with_retry(result.records, {})
        assert set(Sink.ledger) == {"b", "prod.eu"}
        assert dest.fixed_targets() is None  # targets depend on the record

    async def test_a_record_it_skips_is_skipped_by_the_whole_fan_out(self):
        dest = as_destination([by_topic_skip, Sink("b")])
        result = await dest.route(_records("eu", "ignored", "nowhere"), {})
        assert [r["id"] for r in result.records] == [1]
        assert result.skip_reasons == {
            "rd_by_topic_skip: region ignored": 1,
            "rd_by_topic_skip: KeyError": 1,
        }
        await dest.send_with_retry(result.records, {})
        assert set(Sink.ledger) == {"t.eu", "b"} and len(Sink.ledger["b"]) == 1

    async def test_two_that_skip_one_record_count_it_once(self):
        result = await fan_out(by_topic_skip(), by_topic_skip()).route(_records("ignored"), {})
        assert result.records == [] and result.skip_reasons == {
            "rd_by_topic_skip: region ignored": 1
        }

    async def test_its_failure_fails_the_route_naming_it(self):
        with pytest.raises(RecordDestinationError, match="'rd_by_topic' failed on record 2 of 2"):
            await as_destination([Sink("b"), by_topic]).route(
                [{"id": 1, "region": "eu"}, {"id": 2}], {}
            )

    async def test_a_later_one_never_sees_a_record_an_earlier_one_skipped(self):
        # by_topic fails on a record with no region; by_topic_skip already dropped it.
        dest = as_destination([by_topic_skip, by_topic, Sink("b")])
        records = [{"id": 1, "region": "eu"}, {"id": 2, "region": "ignored"}, {"id": 3}]
        result = await dest.route(records, {})
        assert [r["id"] for r in result.records] == [1]
        assert result.skip_reasons == {
            "rd_by_topic_skip: region ignored": 1,
            "rd_by_topic_skip: KeyError": 1,
        }

    async def test_a_later_ones_failure_names_the_records_place_in_the_job(self):
        @destination("fo_fails_on_bad", per_record=True)
        def fails_on_bad(record: Any, params: Any) -> Sink:
            if record.get("bad"):
                raise RuntimeError("bad record")
            return Sink("t.ok")

        # by_topic_skip drops record 1, so fails_on_bad sees records 2 and 3 only;
        # the message still counts in the job: record 3 of 3, not 2 of 2.
        records = [
            {"id": 1, "region": "ignored"},
            {"id": 2, "region": "eu"},
            {"id": 3, "region": "us", "bad": True},
        ]
        with pytest.raises(
            RecordDestinationError, match="'fo_fails_on_bad' failed on record 3 of 3"
        ):
            await fan_out(by_topic_skip(), fails_on_bad()).route(records, {})

    async def test_given_positions_it_passes_them_on(self):
        # How a caller routing part of a job names the records: by their place in it.
        dest = fan_out(by_topic(), Sink("b"))
        with pytest.raises(RecordDestinationError, match="failed on record 8 of 9"):
            await dest._targets_of([{"id": 1}], {}, positions=[7], total=9)

    async def test_an_async_one_is_awaited(self):
        @destination("fo_async_route", per_record=True)
        async def lookup(record: Any, params: Any) -> Sink:
            return Sink(f"a.{record['region']}")

        await _route_and_send(as_destination([lookup, Sink("b")]), _records("eu"))
        assert set(Sink.ledger) == {"a.eu", "b"}

    async def test_optional_makes_everything_it_chooses_optional(self):
        Sink.fail_topics = {"dev.eu": 9}
        router = by_topic()
        dest = fan_out(router, Sink("b"), optional=[router])
        await _route_and_send(dest, _records("eu"))
        assert dest.failed_optional == ["Sink"] and set(Sink.ledger) == {"b"}

    async def test_optional_may_name_the_bare_class(self):
        Sink.fail_topics = {"dev.eu": 9}
        dest = fan_out(by_topic, Sink("b"), optional=[by_topic])
        await _route_and_send(dest, _records("eu"))
        assert dest.failed_optional == ["Sink"] and set(Sink.ledger) == {"b"}
        with pytest.raises(ValueError, match="optional= destination must also be passed"):
            fan_out(Sink("b"), optional=[by_topic])

    def test_a_class_that_is_not_a_destination_says_so(self):
        with pytest.raises(TypeError, match="is a class, not a destination: call it"):
            fan_out(Sink("b"), cast(Any, dict))

    def test_its_concurrency_is_the_jobs_limit(self):
        assert fan_out(by_topic_serial(), Sink("b")).effective_concurrency() == 1
        default = default_record_concurrency()
        assert fan_out(by_topic(), Sink("b")).effective_concurrency() == default
        assert fan_out(Sink("b")).effective_concurrency() == default

    async def test_a_record_function_may_not_return_one_holding_a_router(self):
        @destination("fo_returns_router_fan_out", per_record=True)
        def nested(record: Any, params: Any) -> Any:
            return fan_out(by_topic(), Sink("b"))

        with pytest.raises(
            RecordDestinationError,
            match="returned FanOut for record 1 of 1, which chooses destinations per record",
        ):
            await nested().route(_records("eu"), {})

    async def test_the_job_runner_reports_it_as_the_fan_out_route_step(self):
        pipe = _Multi("fo-runner-router", lambda: [by_topic_skip, Sink("b")])
        records, sent, applied, dest = await run_job_records_async(
            StaticSource(_records("eu", "ignored")), pipe, {}
        )
        assert isinstance(dest, FanOut) and len(dest.destinations) == 2
        step = applied[-1]
        assert (step.name, step.mode, step.records_in, step.records_out) == (
            "fan_out",
            ROUTE_MODE,
            2,
            1,
        )
        assert step.skip_reasons == {"rd_by_topic_skip: region ignored": 1}
        assert [r["region"] for r in sent] == ["eu"]

    async def test_the_worker_sends_and_counts_both(self, request: pytest.FixtureRequest):
        register = request.getfixturevalue("register")
        stub_worker = request.getfixturevalue("stub_worker")
        register(_Multi("fo-worker-router", lambda: [by_topic_skip, Sink("b")]))
        with capture_logs("reflowfy.destinations.record") as logs:
            ok = await stub_worker.execute_job(
                _payload("fo-worker-router", records=_records("eu", "us", "ignored"))
            )
        stats: JobStats = stub_worker.updates[-1]
        assert ok and stats.success
        assert stats.destinations == 3 and stats.records_output == 2
        assert stats.record_skip_reasons == {"rd_by_topic_skip: region ignored": 1}
        assert set(Sink.ledger) == {"t.eu", "t.us", "b"} and len(Sink.ledger["b"]) == 2
        assert any("fan_out routed 2 records to 3 destinations" in m for m in logs)


def test_fan_out_is_a_record_destination_named_fan_out():
    assert issubclass(FanOut, RecordDestination) and FanOut.name == "fan_out"
    assert isinstance(fan_out(Sink("a")), BaseDestination)
