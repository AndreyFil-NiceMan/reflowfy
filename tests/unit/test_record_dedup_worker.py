"""Per-record dedup through the real WorkerExecutor and a real (SQLite) claim table.

enable_duplicate_records=False claims one hash per record about to be sent; records
another job already sent are dropped before the send. Checked on all three
observability channels: the log line, JobStats on the job row, and metrics.
"""

import asyncio
import json
from typing import Any, Dict, List, Optional, cast
from unittest.mock import patch

import pytest
from prometheus_client import REGISTRY
from sqlalchemy.ext.asyncio import create_async_engine

from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError, SkipRecord
from reflowfy.core.delivery import report_sent
from reflowfy.destinations.api import ApiDestination, api_destination
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.destinations.decorators import destination
from reflowfy.destinations.fan_out import fan_out
from reflowfy.destinations.kafka import KafkaDestination
from reflowfy.execution import content_dedup
from reflowfy.transformations.base import BaseTransformation
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.record_claims import RecordClaims
from reflowfy.store.models import Base
from test_worker_executor_paths import (  # type: ignore[import-not-found]
    FakeDest,
    FakePipeline,
    _payload,
    capture_logs,
    processed,
    register,  # noqa: F401  (fixture)
)


def deduplicated_records(pipeline: str) -> float:
    return (
        REGISTRY.get_sample_value("reflowfy_records_deduplicated_total", {"pipeline": pipeline})
        or 0.0
    )


class KeyedPipeline(FakePipeline):
    def __init__(self, name: str, dest: FakeDest, dedup_key: Any = None, **kw: Any):
        super().__init__(name, dest, **kw)
        self.dedup_key = dedup_key


class StampTime(BaseTransformation):
    """Makes every run's output differ, the way a processed_at stamp does."""

    name = "rd_stamp"
    calls = 0

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        StampTime.calls += 1
        return [{**r, "processed_at": StampTime.calls} for r in records]


class DropAll(BaseTransformation):
    name = "rd_drop_all"

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        return []


@pytest.fixture
async def worker(tmp_path):
    url = f"sqlite+aiosqlite:///{tmp_path}/dedup.db"
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()

    w = WorkerExecutor(database_url=url)
    updates: List[JobStats] = []

    async def record(execution_id: str, job_id: str, stats: JobStats) -> None:
        updates.append(stats)

    w._save_outcome = record
    w.updates = updates  # type: ignore[attr-defined]
    yield w
    await w.close()


@pytest.fixture
def add(request: pytest.FixtureRequest) -> Any:
    return request.getfixturevalue("register")


def _ids(n_from: int, n_to: int) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(n_from, n_to + 1)]


async def _run(worker, pipeline: str, job_id: str, records: List[Any], **extra: Any) -> JobStats:
    await worker.execute_job(
        _payload(pipeline, job_id=job_id, records=records, dedup_check=True, **extra)
    )
    return worker.updates[-1]


async def test_overlapping_jobs_send_each_record_once(register, worker):  # noqa: F811
    dest = FakeDest()
    register(FakePipeline("rd-overlap", dest))
    before = deduplicated_records("rd-overlap")

    first = await _run(worker, "rd-overlap", "a", _ids(1, 100))
    with capture_logs() as logs:
        second = await _run(worker, "rd-overlap", "b", _ids(50, 150))

    assert [r["id"] for r in dest.sent] == list(range(1, 151))
    assert (first.records_output, first.records_deduplicated) == (100, 0)
    assert (second.records_output, second.records_deduplicated) == (50, 51)
    assert second.success and second.outcome != "deduplicated"  # partly new: a completed job
    assert second.to_dict()["records_deduplicated"] == 51
    assert "51 of 101 records already processed — dropped" in logs
    assert deduplicated_records("rd-overlap") == before + 51


async def test_a_job_with_nothing_new_is_deduplicated(register, worker):  # noqa: F811
    dest = FakeDest()
    register(FakePipeline("rd-full", dest))
    before = processed("rd-full", "deduplicated")

    await _run(worker, "rd-full", "a", _ids(1, 3))
    again = await _run(worker, "rd-full", "b", list(reversed(_ids(1, 3))))  # order is irrelevant

    assert len(dest.sent) == 3
    assert (
        again.outcome == "deduplicated"
        and again.records_output == 0
        and again.records_deduplicated == 3
    )
    # It sent to nothing, so it names no destination; the job that sent names its class.
    assert "destination_type" not in again.to_dict()
    assert worker.updates[0].to_dict()["destination_type"] == "FakeDest"
    assert processed("rd-full", "deduplicated") == before + 1


async def test_a_rerun_of_the_same_job_is_not_its_own_duplicate(register, worker):  # noqa: F811
    """Claims left by a SIGKILL'd worker belong to the job; its re-run sends again."""
    dest = FakeDest()
    register(FakePipeline("rd-rerun", dest))
    await _run(worker, "rd-rerun", "a", _ids(1, 2))
    rerun = await _run(worker, "rd-rerun", "a", _ids(1, 2))
    assert rerun.records_output == 2 and len(dest.sent) == 4


async def test_duplicates_within_one_job_are_sent_once(register, worker):  # noqa: F811
    dest = FakeDest()
    register(FakePipeline("rd-within", dest))
    stats = await _run(worker, "rd-within", "a", [{"id": 1}, {"id": 1}, {"id": 2}])
    assert dest.sent == [{"id": 1}, {"id": 2}]
    assert stats.records_deduplicated == 1


async def test_a_failed_send_releases_the_claims_for_the_retry(register, worker):  # noqa: F811
    from reflowfy.core.exceptions import DestinationError

    failing = FakeDest(send_error=DestinationError("x", "down"))
    register(FakePipeline("rd-retry", failing))
    assert not (await _run(worker, "rd-retry", "a", _ids(1, 2))).success

    failing.send_error = None
    retried = await _run(worker, "rd-retry", "b", _ids(1, 2))
    assert retried.records_output == 2 and failing.sent == _ids(1, 2)


async def test_a_stamped_field_defeats_whole_record_dedup(register, worker):  # noqa: F811
    dest = FakeDest()
    register(FakePipeline("rd-stamped", dest, transformations=[StampTime()]))
    await _run(worker, "rd-stamped", "a", _ids(1, 2))
    await _run(worker, "rd-stamped", "b", _ids(1, 2))
    assert len(dest.sent) == 4  # what is sent differs, so it is new work


async def test_a_field_key_dedups_records_whose_other_fields_differ(register, worker):  # noqa: F811
    dest = FakeDest()
    register(KeyedPipeline("rd-key", dest, dedup_key="id", transformations=[StampTime()]))
    await _run(worker, "rd-key", "a", _ids(1, 2))
    second = await _run(worker, "rd-key", "b", _ids(1, 3))
    assert [r["id"] for r in dest.sent] == [1, 2, 3]
    assert second.records_deduplicated == 2


async def test_a_key_function_sees_runtime_params(register, worker):  # noqa: F811
    dest = FakeDest()
    register(KeyedPipeline("rd-tenant", dest, dedup_key=lambda r, p: (p.get("tenant"), r["id"])))

    def tenant(t: str) -> Dict[str, Any]:
        return {"metadata": {"runtime_params": {"tenant": t}}}

    await _run(worker, "rd-tenant", "a", _ids(1, 2), **tenant("x"))
    await _run(worker, "rd-tenant", "b", _ids(1, 2), **tenant("y"))
    again = await _run(worker, "rd-tenant", "c", _ids(1, 2), **tenant("x"))
    assert len(dest.sent) == 4
    assert again.outcome == "deduplicated"


async def test_jobs_tagged_for_another_tenant_are_new_work(register, worker):  # noqa: F811
    """reflowfy.job(rows, tenant=...) params count; slice params do not."""
    dest = FakeDest()
    register(FakePipeline("rd-jobparams", dest))
    await _run(
        worker, "rd-jobparams", "a", _ids(1, 1), job_params={"tenant": "x", "pushed_records": [1]}
    )
    await _run(
        worker, "rd-jobparams", "b", _ids(1, 1), job_params={"tenant": "y", "pushed_records": [2]}
    )
    same = await _run(
        worker, "rd-jobparams", "c", _ids(1, 1), job_params={"tenant": "x", "pushed_records": [3]}
    )
    assert len(dest.sent) == 2
    assert same.outcome == "deduplicated"


async def test_a_job_whose_transformations_drop_everything_is_not_a_duplicate(
    register, worker  # noqa: F811
):
    dest = FakeDest()
    register(FakePipeline("rd-empty", dest, transformations=[DropAll()]))
    stats = await _run(worker, "rd-empty", "a", _ids(1, 2))
    assert stats.success and stats.outcome != "deduplicated" and stats.records_deduplicated == 0


async def test_a_job_whose_transformations_drop_everything_sends_nothing(
    register, worker, caplog, monkeypatch
):
    """A batch api_destination used to POST its body built from no records; reflowfy
    test and the docs already said such a job sends nothing."""

    class Counting(FakeDest):
        def __init__(self) -> None:
            super().__init__(healthy=False)  # not even health-checked
            self.calls = 0

        async def send_with_retry(self, records: List[Any], params: Dict[str, Any]) -> None:
            self.calls += 1

    # Parameters, not request.getfixturevalue: an async fixture cannot be set up from
    # inside a running test.
    add, executor = register, worker
    dest = Counting()
    add(FakePipeline("rd-none-sent", dest, transformations=[DropAll()]))
    import logging

    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    with caplog.at_level("INFO"):
        stats = await _run(executor, "rd-none-sent", "a", _ids(1, 3))

    assert stats.success and stats.records_input == 3 and stats.records_output == 0
    assert dest.calls == 0
    assert any(getattr(r, "event", None) == "job_sent_nothing" for r in caplog.records)


class _Keyed(AbstractPipeline[RuntimeParams]):
    def define_source(self, params):  # pragma: no cover - never planned
        raise NotImplementedError

    def define_transformations(self, records, params):  # pragma: no cover
        return []

    def define_destination(self, records, params):  # pragma: no cover
        raise NotImplementedError


def _pipeline(**attrs: Any) -> Any:
    return type("RdPipe", (_Keyed,), {"name": None, **attrs})


def test_dedup_key_without_dedup_enabled_is_rejected():
    with pytest.raises(ValueError, match="enable_duplicate_records"):
        _pipeline()(dedup_key="id")


def test_dedup_key_must_be_a_field_or_a_function():
    with pytest.raises(ValueError, match="field name or a function"):
        _pipeline()(enable_duplicate_records=False, dedup_key=3)


def test_a_staticmethod_key_resolves_to_a_function_of_record_and_params():
    cls = _pipeline(
        name="rd_staticmethod_key",
        enable_duplicate_records=False,
        dedup_key=staticmethod(lambda r, p: (p["tenant"], r["id"])),
    )
    pipe = cls()
    assert pipe.dedup_key({"id": 1}, {"tenant": "t"}) == ("t", 1)
    assert pipe.to_dict()["dedup_key"] == "<callable>"
    assert cls(enable_duplicate_records=False, dedup_key="id").to_dict()["dedup_key"] == "id"


async def test_the_destination_is_rebuilt_from_the_records_kept(register, worker):  # noqa: F811
    """A destination that bakes the records in (an api_destination body is sent
    verbatim) must not carry the dropped ones."""

    class BodyDest(FakeDest):
        async def send_with_retry(self, records: List[Any], params: Dict[str, Any]) -> None:
            self.sent.extend(self.config["body"])

    built: List[BodyDest] = []

    class BodyPipeline(FakePipeline):
        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            dest = BodyDest()
            dest.config = {"url": "http://x"}  # identity, without the body
            dest.dedup_identity = {"url": "http://x"}
            dest.config["body"] = list(records)
            built.append(dest)
            return dest

    register(BodyPipeline("rd-body", FakeDest()))
    await _run(worker, "rd-body", "a", _ids(1, 2))
    await _run(worker, "rd-body", "b", _ids(2, 3))

    assert [r["id"] for d in built for r in d.sent] == [1, 2, 3]
    assert len(built) == 3 and built[1].closed  # resolved again for job b, first one closed


async def test_the_destination_is_rebuilt_off_the_event_loop(register, worker):  # noqa: F811
    """define_destination is user code: after dedup it runs in a thread, like the first
    call, so a slow one does not stall the loop (and the worker's Kafka heartbeat)."""
    import threading

    loop_thread = threading.get_ident()
    threads: List[int] = []

    class ThreadPipeline(FakePipeline):
        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            threads.append(threading.get_ident())
            return FakeDest()

    register(ThreadPipeline("rd-thread", FakeDest()))
    await _run(worker, "rd-thread", "a", _ids(1, 2))
    await _run(worker, "rd-thread", "b", _ids(2, 3))  # partly new: rebuilt after dedup

    assert len(threads) == 3
    assert loop_thread not in threads


async def test_a_job_claims_what_no_other_job_holds(worker):
    pipeline = FakePipeline("rd-direct", FakeDest())
    a, b = (RecordClaims(worker.sessions, worker._retry_db_operation, j, None) for j in "ab")
    first, _ = await a.claim(pipeline, "rd-direct", _ids(1, 2), None, pipeline.dest, {})
    second, sent_before = await b.claim(pipeline, "rd-direct", _ids(1, 3), None, pipeline.dest, {})
    assert len(first) == 2 and len(a.hashes) == 2 and len(b.hashes) == 1
    assert second == [{"id": 3}] and not sent_before


class _Kept(BaseDestination):
    """Keeps what it is sent (a real destination, so a fan-out can route to it)."""

    def __init__(self, topic: str) -> None:
        super().__init__({"topic": topic})
        self.sent: List[Any] = []

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        self.sent.extend(records)

    async def health_check(self) -> bool:
        return True


class _KeptElsewhere(_Kept):
    pass


async def test_a_fan_out_job_names_the_classes_it_sent_to(request, worker):
    add_pipeline = request.getfixturevalue("register")
    first, second = _Kept("a"), _KeptElsewhere("b")
    add_pipeline(FakePipeline("rd-fan-out", cast(Any, fan_out(second, first))))

    stats = await _run(worker, "rd-fan-out", "a", _ids(1, 2))

    assert first.sent == second.sent == _ids(1, 2)
    # The classes the fan-out chose, sorted and comma-separated, on the row's stats.
    assert stats.to_dict()["destination_type"] == "_Kept, _KeptElsewhere"


# ----- a job that failed after part of its records were acknowledged ------------------


class _Partial(_Kept):
    """Acknowledges record by record (as Kafka and the per-record API do) and fails on
    ``broken`` ids until they are cleared."""

    def __init__(self, topic: str, broken: Any = ()) -> None:
        super().__init__(topic)
        self.retry_config = RetryConfig(max_attempts=1)
        self.broken = set(broken)

    async def refuse(self) -> None:
        raise DestinationError("partial", "refused")

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        for record in records:
            if record["id"] in self.broken:
                await self.refuse()
            self.sent.append(record)
            await report_sent(self, [record], metadata)


class _Stalled(_Partial):
    """Never gets past a ``broken`` record: the worker is stopped meanwhile."""

    async def refuse(self) -> None:
        self.stalled.set()
        await asyncio.Event().wait()


async def _run_until_stopped(worker: Any, dest: _Stalled, pipeline: str, records: Any) -> None:
    """Run job ``a``, and cancel the worker's task once ``dest`` stalls."""
    dest.stalled = asyncio.Event()
    running = asyncio.create_task(_run(worker, pipeline, "a", records))
    await dest.stalled.wait()
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running


def _sent_ids(dest: _Kept) -> List[int]:
    return [r["id"] for r in dest.sent]


async def test_a_retry_leaves_out_the_records_already_acknowledged(add, worker):
    """/retry-failed promises it; every claim was given back, so all were sent again."""
    dest = _Partial("a", broken=[4])
    add(FakePipeline("rd-partial", cast(Any, dest)))
    with capture_logs() as logs:
        failed = await _run(worker, "rd-partial", "a", _ids(1, 5))
    assert not failed.success and _sent_ids(dest) == [1, 2, 3]
    assert "3 records were sent before the job stopped; a retry leaves them out" in logs

    dest.broken.clear()
    retried = await _run(worker, "rd-partial", "a", _ids(1, 5))

    assert _sent_ids(dest) == [1, 2, 3, 4, 5]
    assert retried.success and retried.outcome != "deduplicated"
    assert (retried.records_output, retried.records_deduplicated) == (2, 3)
    other = await _run(worker, "rd-partial", "b", _ids(1, 5))  # and another job's run too
    assert other.outcome == "deduplicated"


async def test_a_fan_out_retry_sends_each_destination_what_it_misses(add, worker):
    """The same record goes to both: an acknowledgement counts for that one only."""
    whole, partial = _Partial("a"), _Partial("b", broken=[3])
    add(FakePipeline("rd-fan-partial", cast(Any, fan_out(whole, partial))))
    await _run(worker, "rd-fan-partial", "a", _ids(1, 3))
    partial.broken.clear()
    # A run builds its destinations anew: a routed fan-out keeps its routing.
    add(FakePipeline("rd-fan-partial", cast(Any, fan_out(whole, partial))))

    retried = await _run(worker, "rd-fan-partial", "a", _ids(1, 3))

    assert retried.success
    assert sorted(_sent_ids(whole)) == sorted(_sent_ids(partial)) == [1, 2, 3]


async def test_a_partly_acknowledged_kafka_batch_is_finished_by_the_retry(add, worker, monkeypatch):
    import reflowfy.destinations.kafka as kafka_mod
    from test_kafka_destination_send import FakeProducer

    monkeypatch.setattr(kafka_mod, "AIOKafkaProducer", FakeProducer)
    monkeypatch.setattr(FakeProducer, "instances", [])
    monkeypatch.setattr(FakeProducer, "fail_on_send", 2)
    monkeypatch.setattr(FakeProducer, "fail_start", None)

    class Kafka(KafkaDestination):
        async def health_check(self) -> bool:
            return True

    def pipeline() -> Any:
        dest = Kafka("b:9092", "t", retry_config=RetryConfig(max_attempts=1))
        return FakePipeline("rd-kafka", cast(Any, dest))

    add(pipeline())
    failed = await _run(worker, "rd-kafka", "a", _ids(1, 3))
    monkeypatch.setattr(FakeProducer, "fail_on_send", None)
    add(pipeline())
    retried = await _run(worker, "rd-kafka", "a", _ids(1, 3))

    assert not failed.success and retried.success
    values = [json.loads(m["value"])["id"] for p in FakeProducer.instances for m in p.sent]
    assert values == [1, 3, 2]


async def test_a_destination_that_never_reports_is_sent_everything_again(add, worker):
    """A third-party destination: nobody knows what its failed send wrote, so every claim
    is given back, as before."""

    class ThirdParty(_Kept):
        fail = True

        async def send(self, records: List[Any], metadata: Any = None) -> None:
            self.sent.extend(records[:2])
            if self.fail:
                raise DestinationError("third", "broke half way")
            self.sent.extend(records[2:])

    dest = ThirdParty("a")
    dest.retry_config = RetryConfig(max_attempts=1)
    add(FakePipeline("rd-third", cast(Any, dest)))
    await _run(worker, "rd-third", "a", _ids(1, 3))
    dest.fail = False
    retried = await _run(worker, "rd-third", "a", _ids(1, 3))

    assert _sent_ids(dest) == [1, 2, 1, 2, 3]
    assert retried.success and retried.records_deduplicated == 0


async def test_what_an_inner_destination_acknowledged_is_not_the_outer_ones(add, worker):
    """A custom destination that writes through another: its own send still failed."""
    inner = _Partial("inner")

    class Outer(_Kept):
        fail = True

        async def send(self, records: List[Any], metadata: Any = None) -> None:
            await inner.send(records, metadata)
            if self.fail:
                raise DestinationError("outer", "second write failed")

    dest = Outer("outer")
    dest.retry_config = RetryConfig(max_attempts=1)
    add(FakePipeline("rd-outer", cast(Any, dest)))
    await _run(worker, "rd-outer", "a", _ids(1, 2))
    dest.fail = False
    assert (await _run(worker, "rd-outer", "a", _ids(1, 2))).records_output == 2


async def test_a_shutdown_mid_send_keeps_what_was_acknowledged(add, worker):
    dest = _Stalled("a", broken=[3])
    add(FakePipeline("rd-stop", cast(Any, dest)))
    await _run_until_stopped(worker, dest, "rd-stop", _ids(1, 4))
    dest.broken.clear()
    assert (await _run(worker, "rd-stop", "a", _ids(1, 4))).success
    assert _sent_ids(dest) == [1, 2, 3, 4]


async def test_a_job_that_had_sent_everything_completes_and_keeps_its_starts(
    add, worker, monkeypatch
):
    """Stopped after its last acknowledgement: another job's duplicate it is not, and
    nobody else asked for the runs it starts."""
    dest = _Stalled("a", broken=[99])
    add(FakePipeline("rd-all-sent", cast(Any, dest)))
    await _run_until_stopped(worker, dest, "rd-all-sent", _ids(1, 2) + [{"id": 99}])
    dropped: List[str] = []
    monkeypatch.setattr(worker, "_drop_starts", lambda name, why: dropped.append(why))

    rerun = await _run(worker, "rd-all-sent", "a", _ids(1, 2))

    assert rerun.success and rerun.outcome != "deduplicated"
    assert (rerun.records_output, rerun.records_deduplicated) == (0, 2)
    assert dropped == [] and _sent_ids(dest) == [1, 2]


async def test_the_rebuilt_destinations_acknowledgements_count(add, worker):
    """After dedup drops records define_destination runs again: the new one reports."""
    dests: List[_Partial] = []

    class Rebuilt(FakePipeline):
        broken: Any = (3,)

        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            dests.append(_Partial("a", broken=self.broken))
            return dests[-1]

    pipeline = Rebuilt("rd-rebuilt", FakeDest())
    add(pipeline)
    await _run(worker, "rd-rebuilt", "a", _ids(1, 1))
    await _run(worker, "rd-rebuilt", "b", _ids(1, 3))  # 1 dropped, 2 sent, 3 refused
    pipeline.broken = ()
    await _run(worker, "rd-rebuilt", "b", _ids(1, 3))

    assert [i for d in dests for i in _sent_ids(d)] == [1, 2, 3]


async def test_an_optional_destination_keeps_the_claims_of_what_it_wrote(add, worker):
    must, extra = _Partial("a"), _Partial("b", broken=[2])
    add(FakePipeline("rd-optional", cast(Any, fan_out(must, extra, optional=[extra]))))
    assert (await _run(worker, "rd-optional", "a", _ids(1, 3))).success
    extra.broken.clear()
    add(FakePipeline("rd-optional", cast(Any, fan_out(must, extra, optional=[extra]))))

    await _run(worker, "rd-optional", "b", _ids(1, 3))

    assert _sent_ids(must) == [1, 2, 3]
    assert _sent_ids(extra) == [1, 2, 3]


async def test_a_sent_claim_is_found_past_the_first_chunk(worker, monkeypatch):
    monkeypatch.setattr(content_dedup, "_chunks", lambda items: [[h] for h in items])
    session = worker._async_session
    hashes = [b"a" * 32, b"b" * 32]
    await content_dedup.claim_record_hashes(session, hashes, "j")
    assert not await content_dedup.any_sent_by_job(session, hashes, "j")
    await content_dedup.keep_sent_hashes(session, hashes[1:], "j")
    assert await content_dedup.any_sent_by_job(session, hashes, "j")
    assert not await content_dedup.any_sent_by_job(session, hashes, "other")
    assert await content_dedup.claim_record_hashes(session, hashes, "j") == {hashes[0]}
    assert len(content_dedup.sent_holder("a" * 100)) == 36  # processed_records.job_id


# ----- define_destination asked again answers something else ---------------------------


async def test_a_hook_that_returns_nothing_for_the_records_left_is_named(add, worker):
    """It failed later with "'NoneType' object has no attribute 'health_check'"."""

    class Forgets(FakePipeline):
        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            return FakeDest() if len(records) > 1 else None

    add(Forgets("rd-forgets", FakeDest()))
    await _run(worker, "rd-forgets", "a", _ids(1, 2))
    failed = await _run(worker, "rd-forgets", "b", _ids(2, 3))

    assert failed.error_type == "HookResultError"
    assert "define_destination" in (failed.error or "")


async def test_a_hook_that_answers_a_router_for_the_records_left_is_routed(
    add, worker, monkeypatch
):
    """Under a record rate limit its tokens were counted before it was routed: KeyError."""
    first, rest = _Kept("a"), _Kept("a")

    def choose(record: Any, params: Any) -> Any:
        if record["id"] == 4:
            raise SkipRecord("not wanted")
        return rest

    router = destination("rd_rest", per_record=True)(choose)

    class Changes(FakePipeline):
        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            return first if len(records) > 2 else router()

    tokens: List[int] = []

    async def no_pacer(*args: Any) -> None:
        tokens.append(args[-1]())

    add(Changes("rd-changes", FakeDest()))
    await _run(worker, "rd-changes", "a", _ids(1, 3))
    monkeypatch.setattr(worker, "_pacer_for", no_pacer)
    stats = await _run(worker, "rd-changes", "b", _ids(2, 4) + _ids(5, 5))

    assert _sent_ids(first) == [1, 2, 3] and _sent_ids(rest) == [5]
    assert tokens == [1] and stats.records_output == 1 and stats.destinations == 1
    assert stats.record_skip_reasons == {"not wanted": 1}
    assert [(s["name"], s["mode"]) for s in stats.steps][-1] == ("rd_rest", "route")
    # The skipped record's claim went back: a job that wants it sends it.
    again = await _run(worker, "rd-changes", "c", _ids(3, 5))
    assert again.records_deduplicated == 2


async def test_a_router_for_the_records_left_that_skips_none_keeps_every_claim(add, worker):
    first, rest = _Kept("a"), _Kept("a")

    class Changes(FakePipeline):
        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            return first if len(records) > 1 else [rest]

    add(Changes("rd-list", FakeDest()))
    await _run(worker, "rd-list", "a", _ids(1, 2))
    await _run(worker, "rd-list", "b", _ids(2, 3))
    assert _sent_ids(rest) == [3]
    assert (await _run(worker, "rd-list", "c", _ids(3, 3))).outcome == "deduplicated"


async def test_of_equal_records_the_one_that_must_arrive_is_sent(add, worker):
    """The first was optional: refused, the job completed, and the other was never sent."""

    async def refused(self: Any, built: Any) -> None:
        raise PermanentDestinationError("api", "HTTP 400")

    def build(record: Any, params: Any) -> Any:
        made = api_destination(url="https://api.example.com/u", body="same")
        return fan_out(made, optional=[made]) if record["id"] == 1 else made

    router: Any = destination("rd_must", per_record=True)(build)()
    add(KeyedPipeline("rd-must", router, "k"))
    with patch.object(ApiDestination, "_request", refused):
        result = await _run(worker, "rd-must", "a", [{"id": 1, "k": 1}, {"id": 2, "k": 1}])
    assert not result.success
