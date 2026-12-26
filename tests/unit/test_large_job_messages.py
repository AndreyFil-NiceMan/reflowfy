"""A job whose message is too large for Kafka travels by reference to its row."""

import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.errors import MessageSizeTooLargeError
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.ext.asyncio import create_async_engine

from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy import JobRetryConfig
from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.base import BaseDestination
from reflowfy.observability import metrics
from reflowfy.reflow_manager import dispatcher as dispatcher_mod
from reflowfy.reflow_manager.dispatcher import KafkaDispatcher
from reflowfy.store.job_reference import (
    REFERENCE_SCHEMA_VERSION,
    reference_to,
    resolve_reference,
)
from reflowfy.store.models import Base, Execution, Job
from reflowfy.worker import consumer as consumer_mod
from reflowfy.worker import job_store
from reflowfy.worker.consumer import KafkaJobConsumer

pytestmark = pytest.mark.real_claim


class Logs(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def of(self, event_name: str) -> List[logging.LogRecord]:
        return [r for r in self.records if getattr(r, "event", None) == event_name]


@pytest.fixture
def logs(monkeypatch: Any) -> Any:
    handler = Logs()
    for logger in (dispatcher_mod.logger, consumer_mod.logger):
        logger.addHandler(handler)
        monkeypatch.setattr(logger, "level", logging.DEBUG)
        logger.manager._clear_cache()
    yield handler
    for logger in (dispatcher_mod.logger, consumer_mod.logger):
        logger.removeHandler(handler)
        logger.manager._clear_cache()


def saved_payload(job_id: str = "j", kb: int = 1, **metadata: Any) -> Dict[str, Any]:
    """What the manager stores for a job of 10 records of ``kb`` KB."""
    records = [{"id": i, "pad": "x" * kb * 1024} for i in range(10)]
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": job_id,
        "pipeline_name": "big_jobs",
        "source": {"type": "StaticSource", "config": {"records": records}},
        "dedup_check": False,
        "job_params": {"region": "eu"},
        "metadata": {
            "execution_id": "e",
            "batch_number": 1,
            "total_batches": 0,
            "traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            "record_rate_limit": None,
            "runtime_params": {"region": "eu"},
            **metadata,
        },
    }


def as_sent(saved: Dict[str, Any]) -> Dict[str, Any]:
    """``saved`` with what the drive loop adds when it sends it."""
    return {
        **saved,
        "metadata": {**saved["metadata"], "total_batches": 7},
        "record_budget": "b:1",
    }


# ----- the reference ---------------------------------------------------------------


def test_a_reference_leaves_the_data_out_and_resolves_to_the_message_as_sent():
    saved = saved_payload(kb=500)
    message = as_sent(saved)

    reference = json.loads(json.dumps(reference_to(message)))

    assert len(json.dumps(reference)) < 1000
    assert reference["schema_version"] == REFERENCE_SCHEMA_VERSION == 3
    assert "source" not in reference and "runtime_params" not in reference["metadata"]
    assert resolve_reference(reference, saved) == message
    assert message["schema_version"] == 2  # not changed in place


def test_messages_without_metadata_still_resolve():
    saved = {"schema_version": 2, "job_id": "j", "source": {}}
    assert resolve_reference(reference_to(saved), saved) == {**saved, "metadata": {}}


# ----- the dispatcher --------------------------------------------------------------


async def producer(broker_limit: Optional[int] = None) -> Any:
    """A real producer (its own size check), with only the network replaced."""
    real = AIOKafkaProducer(bootstrap_servers="localhost:1", compression_type="gzip")
    real._producer_magic = 2
    real.sent = []

    async def send_and_wait(topic: str, value: bytes) -> None:
        real._serialize(topic, None, value)
        if broker_limit is not None and len(value) > broker_limit:
            raise MessageSizeTooLargeError()  # as the broker's answer, without a text
        real.sent.append(json.loads(value))

    real.send_and_wait = send_and_wait
    return real


async def dispatch(real: Any, jobs: List[Dict[str, Any]]) -> Any:
    limiter = MagicMock()
    limiter.acquire_token.return_value = True
    kafka = KafkaDispatcher(
        KafkaSettings(bootstrap_servers="localhost:1", topic="reflow.jobs"), limiter
    )
    kafka._get_producer = AsyncMock(return_value=real)
    marked: List[str] = []
    refused: List[str] = []
    sent = await kafka.dispatch_jobs_batch(
        jobs,
        "big_jobs:e",
        on_sent=lambda job: marked.append(job["job_id"]),
        on_unsendable=lambda job, reason: refused.append(reason),
    )
    assert limiter.acquire_token.call_count == len(jobs)  # one token a job, however it is sent
    return sent, marked, refused


async def test_a_job_over_the_producers_limit_is_sent_by_reference(logs):
    real = await producer()
    jobs = [
        as_sent(saved_payload("small")),
        as_sent(saved_payload("big-1", kb=200)),
        as_sent(saved_payload("big-2", kb=200)),
    ]

    sent, marked, refused = await dispatch(real, jobs)

    assert (sent, marked, refused) == (3, ["small", "big-1", "big-2"], [])
    assert real.sent[0] == jobs[0]  # an ordinary job travels as before
    assert real.sent[1:] == [reference_to(jobs[1]), reference_to(jobs[2])]
    lines = logs.of("job_payload_by_reference")
    assert [(r.levelname, r.job_id) for r in lines] == [("INFO", "big-1"), ("DEBUG", "big-2")]
    assert lines[0].message_bytes > 2_000_000 and lines[0].sent_bytes < 1000
    assert "xxx" not in lines[0].getMessage()


async def test_a_job_over_the_topics_limit_is_sent_by_reference():
    """``max.message.bytes`` below the producer's 1 MiB: only the broker knows it."""
    real = await producer(broker_limit=5000)
    sent, _, refused = await dispatch(real, [as_sent(saved_payload())])
    assert (sent, refused) == (1, [])
    assert [m["schema_version"] for m in real.sent] == [3]


async def test_a_topic_that_takes_not_even_a_reference_fails_the_job():
    real = await producer(broker_limit=50)
    sent, marked, refused = await dispatch(real, [as_sent(saved_payload())])
    assert (sent, marked, real.sent) == (0, [], [])
    assert "too large for Kafka even without the job's data" in refused[0]
    assert "max.message.bytes" in refused[0]


# ----- the worker ------------------------------------------------------------------


class Pipe:
    name = "big_jobs"

    def __init__(self) -> None:
        self.sent: List[Any] = []
        self.params: List[Any] = []
        self.fail = 0

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        pipe = self

        class Dest(BaseDestination):
            async def send(self, records: Any, metadata: Any = None) -> None:
                if pipe.fail:
                    pipe.fail -= 1
                    raise ConnectionError("down")
                pipe.sent.extend(r["id"] for r in records)
                pipe.params.append(dict(params))

            async def health_check(self) -> bool:
                return True

        return Dest({})


@pytest.fixture
def pipe(monkeypatch: Any) -> Pipe:
    pipeline = Pipe()
    monkeypatch.setitem(pipeline_registry._pipelines, pipeline.name, pipeline)
    return pipeline


@pytest.fixture
async def worker(tmp_path: Any) -> Any:
    url = f"sqlite+aiosqlite:///{tmp_path}/w.db"
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()
    consumer = KafkaJobConsumer(KafkaSettings("k:9092", "reflow.jobs"), database_url=url)
    consumer.consumer = SimpleNamespace(commit=AsyncMock())
    yield consumer
    await consumer.executor.close()


async def save(worker: Any, payload: Dict[str, Any], state: str = "dispatched") -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    async with worker.executor._async_session() as db:
        db.add(Execution(execution_id="e", pipeline_name="big_jobs", state="running"))
        await db.flush()
        db.add(
            Job(
                job_id=payload["job_id"],
                execution_id="e",
                job_payload=payload,
                state=state,
                created_at=now,
                updated_at=now,
            )
        )
        await db.commit()


async def deliver(worker: Any, message: Any) -> None:
    await worker._process_message(SimpleNamespace(value=json.dumps(message).encode()))


async def row(worker: Any) -> Any:
    async with worker.executor._async_session() as db:
        return (
            await db.execute(select(Job.state, Job.attempts, Job.stats, Job.next_attempt_at))
        ).one()


@pytest.mark.parametrize("kb", [1, 500])  # 500: over 4 MiB, decoded in a thread
async def test_the_worker_runs_a_reference_like_the_message_itself(worker, pipe, logs, kb):
    saved = saved_payload(kb=kb)
    await save(worker, saved)
    message = {k: v for k, v in as_sent(saved).items() if k != "record_budget"}

    await deliver(worker, reference_to(message))

    assert pipe.sent == list(range(10))
    assert pipe.params[0]["region"] == "eu"
    assert pipe.params[0]["total_batches"] == 7  # added at send time, not in the row
    state, attempts, stats, _ = await row(worker)
    assert (state, attempts, stats["records_output"]) == ("completed", 1, 10)
    worker.consumer.commit.assert_awaited_once()
    received = logs.of("job_received")[0]
    assert received.payload_load_ms >= 0

    # Delivered again: the claim refuses it, as it does an ordinary message.
    await deliver(worker, reference_to(message))
    assert pipe.sent == list(range(10))


async def test_a_message_with_its_data_reads_no_row_first(worker, pipe, logs, monkeypatch):
    saved = saved_payload()
    await save(worker, saved)
    load = AsyncMock()
    monkeypatch.setattr(worker.executor, "load_payload", load)
    await deliver(worker, saved)
    load.assert_not_awaited()
    assert pipe.sent == list(range(10))
    assert not hasattr(logs.of("job_received")[0], "payload_load_ms")


async def test_job_retry_works_on_a_reference(worker, pipe):
    retry = JobRetryConfig(max_retries=1, backoff_seconds=0.01).to_dict()
    saved = saved_payload(job_retry=retry)
    await save(worker, saved)
    pipe.fail = 1

    await deliver(worker, reference_to(saved))
    state, _, stats, next_attempt_at = await row(worker)
    assert state == "pending" and stats["retry_scheduled"] and next_attempt_at is not None

    async with worker.executor._async_session() as db:
        (await db.execute(select(Job))).scalar_one().next_attempt_at = None
        await db.commit()
    await deliver(worker, reference_to(saved))
    assert (await row(worker))[0] == "completed"
    assert pipe.params[0]["retry_count"] == 1


async def test_a_reference_to_a_job_with_no_row_is_skipped_and_counted(worker, pipe, logs):
    def invalid() -> float:
        counter = metrics.jobs_processed_total.labels(pipeline="big_jobs", status="invalid")
        return counter._value.get()

    before = invalid()
    await deliver(worker, reference_to(saved_payload("gone")))
    assert invalid() == before + 1
    assert [r.job_id for r in logs.of("job_payload_missing")] == ["gone"]
    worker.consumer.commit.assert_awaited_once()
    assert pipe.sent == []


async def test_a_row_of_another_execution_is_not_the_jobs(worker, pipe, logs):
    await save(worker, saved_payload())
    await deliver(worker, {**reference_to(saved_payload()), "execution_id": "other"})
    assert logs.of("job_payload_missing") and pipe.sent == []
    assert (await row(worker))[0] == "dispatched"


@pytest.mark.parametrize("field", ["job_id", "execution_id"])
async def test_a_reference_that_names_no_job_is_invalid(worker, logs, field):
    await deliver(worker, {**reference_to(saved_payload()), field: None})
    assert logs.of("message_invalid")
    worker.consumer.commit.assert_awaited_once()


def refuse_reads(worker: Any, error: Exception, times: int) -> List[int]:
    left = [times]

    def fail(conn: Any, cursor: Any, statement: str, *_: Any) -> None:
        if left[0] and statement.startswith("SELECT jobs.job_payload"):
            left[0] -= 1
            raise error

    event.listen(worker.executor._engine.sync_engine, "before_cursor_execute", fail)
    return left


def away() -> OperationalError:
    return OperationalError("SELECT", {}, Exception("gone"), connection_invalidated=True)


async def test_a_database_outage_while_loading_is_waited_out(worker, pipe, monkeypatch):
    monkeypatch.setattr(job_store.random, "uniform", lambda low, high: 0.0)
    await save(worker, saved_payload())
    left = refuse_reads(worker, away(), 3)
    await deliver(worker, reference_to(saved_payload()))
    assert left == [0] and pipe.sent == list(range(10))
    assert (await row(worker))[:2] == ("completed", 1)


async def test_a_worker_stopping_during_the_outage_leaves_the_job_to_another(worker, pipe, logs):
    await save(worker, saved_payload())
    worker.executor._stop_db_wait_seconds = 0.0
    worker.request_stop()
    refuse_reads(worker, away(), 1)
    await deliver(worker, reference_to(saved_payload()))
    assert [r.job_id for r in logs.of("job_claim_abandoned")] == ["j"]
    worker.consumer.commit.assert_not_awaited()
    assert (await row(worker))[:2] == ("dispatched", 0)


async def test_another_database_error_does_not_settle_the_job(worker, pipe, logs):
    """The job stays dispatched: its dispatch lease sends it again."""
    await save(worker, saved_payload())
    refuse_reads(worker, ProgrammingError("SELECT", {}, Exception("no such column")), 1)
    await deliver(worker, reference_to(saved_payload()))
    assert [r.job_id for r in logs.of("message_error")] == ["j"]
    worker.consumer.commit.assert_not_awaited()
    assert (await row(worker))[:2] == ("dispatched", 0) and pipe.sent == []
