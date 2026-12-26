"""The worker's presence row (worker/presence.py) and the consumer that beats it."""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, List, cast

import pytest
from aiokafka.structs import TopicPartition
from sqlalchemy import create_engine, delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.observability.metrics import JobOutcome
from reflowfy.store.models import Base, WorkerProcess
from reflowfy.worker import presence as presence_mod
from reflowfy.worker.presence import WorkerPresence, heartbeat_seconds

pytestmark = pytest.mark.real_presence


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.events: List[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.events.append(getattr(record, "event", ""))


@pytest.fixture
def events() -> Any:
    handler = _Records()
    target = logging.getLogger(presence_mod.__name__)
    old = target.level
    target.addHandler(handler)
    target.setLevel(logging.DEBUG)
    yield handler.events
    target.removeHandler(handler)
    target.setLevel(old)


@pytest.fixture
async def sessions(tmp_path: Path) -> Any:
    path = tmp_path / "presence.db"
    sync = create_engine(f"sqlite:///{path}")
    Base.metadata.create_all(sync)
    sync.dispose()
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    yield async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    await engine.dispose()


async def _rows(sessions: Any) -> List[WorkerProcess]:
    async with sessions() as db:
        return list((await db.execute(select(WorkerProcess))).scalars())


def _naive_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def test_heartbeat_seconds_default_and_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WORKER_HEARTBEAT_SECONDS", raising=False)
    assert heartbeat_seconds() == 10.0
    monkeypatch.setenv("WORKER_HEARTBEAT_SECONDS", "2.5")
    assert heartbeat_seconds() == 2.5


async def test_register_inserts_the_row_and_deletes_workers_long_gone(
    sessions: Any, events: List[str]
) -> None:
    async with sessions() as db:
        old = _naive_now() - timedelta(hours=25)
        db.add(
            WorkerProcess(
                worker_id="gone",
                hostname="h",
                pid=1,
                version="0",
                heartbeat_seconds=10,
                started_at=old,
                heartbeat_at=old,
                partitions=[],
            )
        )
        await db.commit()
    presence = WorkerPresence(sessions, "9.9")

    await presence.register([1, 0])

    [row] = await _rows(sessions)
    assert row.worker_id == presence.worker_id
    assert row.worker_id.startswith(f"{presence.hostname}:{presence.pid}:")
    assert (row.version, row.partitions, row.stopped_at) == ("9.9", [1, 0], None)
    assert events == ["worker_registered"]


async def test_a_worker_whose_clock_runs_behind_beats_on_the_database_clock(
    sessions: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The manager judges the beats by the database's now: a worker 30 s behind,
    stamping its own time, would always look stale."""
    monkeypatch.setattr(presence_mod, "host_now", lambda: datetime(1999, 1, 1))
    before = _naive_now() - timedelta(seconds=1)
    presence = WorkerPresence(sessions, "9.9")

    await presence.register([0])
    await presence.stop()

    [row] = await _rows(sessions)
    after = _naive_now() + timedelta(seconds=1)
    for stamp in (row.started_at, row.heartbeat_at, row.stopped_at):
        assert stamp is not None and before <= stamp <= after, stamp
    assert presence.started_at == row.started_at


async def test_beat_writes_the_job_in_hand_and_the_counts_and_stop_marks_it(
    sessions: Any, events: List[str]
) -> None:
    presence = WorkerPresence(sessions, "9.9")
    await presence.register([0])
    presence.job_started("j1", "e1")

    await presence.beat([0, 3])

    [row] = await _rows(sessions)
    assert (row.current_job_id, row.current_execution_id, row.partitions) == ("j1", "e1", [0, 3])
    presence.count(JobOutcome.COMPLETED)
    presence.job_ended()
    presence.job_started("j2", None)
    presence.count(JobOutcome.COMPLETED)
    presence.count(JobOutcome.REDELIVERED)
    presence.job_ended()
    await presence.stop()
    [row] = await _rows(sessions)
    assert row.stopped_at is not None
    assert (row.current_job_id, row.partitions) == (None, [])
    assert row.job_outcomes == {"completed": 2, "redelivered": 1}
    assert row.to_dict()["stopped_at"] == row.stopped_at.isoformat()
    assert events[-1] == "worker_stopped"


async def test_a_beat_writes_the_row_again_after_it_went(sessions: Any) -> None:
    # A database reset while the worker runs: an update alone matched nothing from then on.
    presence = WorkerPresence(sessions, "9.9")
    await presence.register([0])
    async with sessions() as db:
        await db.execute(delete(WorkerProcess))
        await db.commit()

    await presence.beat([0, 1])

    [row] = await _rows(sessions)
    assert (row.worker_id, row.partitions, row.started_at) == (
        presence.worker_id,
        [0, 1],
        presence.started_at,
    )


async def test_a_stop_that_cannot_be_written_is_logged_not_raised(events: List[str]) -> None:
    def broken() -> Any:
        raise ConnectionError("no database")

    presence = WorkerPresence(cast(Any, broken), "9.9")

    await presence.stop()

    assert events == ["worker_stop_not_recorded"]


async def test_run_registers_then_beats_and_logs_an_outage_once(
    sessions: Any, events: List[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WORKER_HEARTBEAT_SECONDS", "0.01")
    presence = WorkerPresence(sessions, "9.9")
    calls: List[str] = []
    real_beat = WorkerPresence.beat
    in_sixth_beat = asyncio.Event()

    async def beat(self: WorkerPresence, partitions: List[int], stopped: bool = False) -> None:
        calls.append("beat")
        if 2 <= len(calls) <= 4:  # three failed beats: one outage
            raise ConnectionError("database down")
        if len(calls) == 6:
            # Stopped while a beat is being written: the cancel goes through, it is not
            # taken for one more failed beat. Cancelled here, not at whatever point the
            # loop happens to be in.
            in_sixth_beat.set()
            await asyncio.Event().wait()
        await real_beat(self, partitions, stopped)

    monkeypatch.setattr(WorkerPresence, "beat", beat)
    task = asyncio.ensure_future(presence.run(lambda: [5]))
    await asyncio.wait_for(in_sixth_beat.wait(), timeout=10)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert events[:3] == [
        "worker_registered",
        "worker_heartbeat_failed",
        "worker_heartbeat_restored",
    ]
    assert events.count("worker_heartbeat_failed") == 1
    [row] = await _rows(sessions)
    assert row.partitions == [5]


async def test_run_retries_a_register_that_failed(
    sessions: Any, events: List[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WORKER_HEARTBEAT_SECONDS", "0.01")
    presence = WorkerPresence(sessions, "9.9")
    attempts: List[int] = []
    real_register = WorkerPresence.register

    async def register(self: WorkerPresence, partitions: List[int]) -> None:
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionError("table not there yet")
        await real_register(self, partitions)

    monkeypatch.setattr(WorkerPresence, "register", register)
    task = asyncio.ensure_future(presence.run(lambda: []))

    # The row is committed before run() logs that it is back: waiting for the row alone
    # could cancel the task between the two.
    async def restored() -> None:
        while "worker_heartbeat_restored" not in events:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(restored(), timeout=10)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert await _rows(sessions)
    assert len(attempts) == 2
    assert events[:3] == [
        "worker_heartbeat_failed",
        "worker_registered",
        "worker_heartbeat_restored",
    ]


async def _commit() -> None: ...


class TestTheConsumerBeats:
    async def test_the_consumer_reports_its_job_and_partitions(self) -> None:
        from reflowfy.worker.consumer import KafkaJobConsumer

        worker = KafkaJobConsumer(
            KafkaSettings("k:9092", "t"), database_url="sqlite+aiosqlite:///:memory:"
        )
        assert worker.partitions() == []
        fake = SimpleNamespace(
            assignment=lambda: {TopicPartition("t", 4), TopicPartition("t", 1)},
            commit=_commit,
        )
        setattr(worker, "consumer", fake)
        assert worker.partitions() == [1, 4]

        seen: List[Any] = []

        async def inner(payload: Any, stats: Any, *_: Any) -> bool:
            # What the executor decided this delivery was, not the bool it returns:
            # a delivery that lost its claim returns True but completed nothing.
            seen.append(worker.presence.current)
            stats.success = payload["job_id"] != "bad"
            stats.claim_lost = payload["job_id"] == "lost"
            return True

        setattr(worker.executor, "_execute_job_inner", inner)
        for job_id in ("ok", "bad", "lost"):
            payload = {"schema_version": 2, "job_id": job_id, "execution_id": "e"}
            await worker._process_message(SimpleNamespace(value=json.dumps(payload).encode()))

        assert seen == [("ok", "e"), ("bad", "e"), ("lost", "e")]
        assert worker.presence.current is None
        assert worker.presence.job_outcomes == {"completed": 1, "failed": 1, "superseded": 1}
        await worker.executor.close()

    async def test_a_drained_worker_registered_then_stopped_before_its_engine_closed(
        self, tmp_path: Path, monkeypatch: Any, events: List[str]
    ) -> None:
        """start() end to end on a real database: the row is written with the consumer's
        partitions while the worker runs, and marked stopped once it drained, before
        ``executor.close`` disposes the engine that write needs."""
        import reflowfy.worker.consumer as consumer_mod
        from reflowfy.worker.consumer import KafkaJobConsumer

        path = tmp_path / "worker.db"
        sync = create_engine(f"sqlite:///{path}")
        Base.metadata.create_all(sync)
        sync.dispose()
        worker = KafkaJobConsumer(
            KafkaSettings("k:9092", "t"), database_url=f"sqlite+aiosqlite:///{path}"
        )
        message = SimpleNamespace(
            value=json.dumps({"schema_version": 2, "job_id": "j1", "execution_id": "e"}).encode()
        )

        class Broker:
            def __init__(self, *_: Any, **__: Any) -> None:
                self.queue = [message]

            async def start(self) -> None: ...

            async def stop(self) -> None: ...

            async def commit(self) -> None: ...

            def assignment(self) -> Any:
                return {TopicPartition("t", 2), TopicPartition("t", 0)}

            async def getmany(self, timeout_ms: int = 0, max_records: int = 1) -> Any:
                if not self.queue:
                    worker.request_stop()
                    return {}
                return {"tp": [self.queue.pop(0)]}

        monkeypatch.setattr(consumer_mod, "AIOKafkaConsumer", Broker)
        sessions = worker.executor.sessions
        in_job: List[Any] = []

        async def inner(payload: Any, stats: Any, *_: Any) -> bool:
            # The beat task registers concurrently, and is done when it says so: its row can be
            # read a little earlier, and a worker that drains right then cancels it in between.
            for _attempt in range(500):
                if "worker_registered" in events:
                    break
                await asyncio.sleep(0.01)
            rows = await _rows(sessions)
            in_job.extend((r.partitions, r.stopped_at) for r in rows)
            stats.success = True
            return True

        setattr(worker.executor, "_execute_job_inner", inner)
        at_close: List[Any] = []
        close = worker.executor.close

        async def close_after_snapshot() -> None:
            at_close.extend(await _rows(sessions))
            await close()

        setattr(worker.executor, "close", close_after_snapshot)

        await worker.start()

        assert in_job == [([0, 2], None)]
        [row] = at_close
        assert row.stopped_at is not None and row.partitions == []
        assert row.job_outcomes == {"completed": 1}
        assert events[0] == "worker_registered" and events[-1] == "worker_stopped"

    async def test_a_job_that_raises_is_no_longer_in_hand(self) -> None:
        from reflowfy.worker.consumer import KafkaJobConsumer

        worker = KafkaJobConsumer(
            KafkaSettings("k:9092", "t"), database_url="sqlite+aiosqlite:///:memory:"
        )

        async def execute_job(payload: Any) -> bool:
            raise RuntimeError("boom")

        setattr(worker, "consumer", SimpleNamespace(commit=_commit))
        setattr(worker.executor, "execute_job", execute_job)
        payload = {"schema_version": 2, "job_id": "j", "execution_id": "e"}

        await worker._process_message(SimpleNamespace(value=json.dumps(payload).encode()))

        assert worker.presence.current is None
        await worker.executor.close()
