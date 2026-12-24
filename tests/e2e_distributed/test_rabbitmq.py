"""Distributed E2E: ``rabbitmq_destination`` over Kafka and real workers.

Every record must be in the queue exactly once, with many workers sending to it at once,
under a record rate limit, and through a queue that refuses messages while it is full.

Needs RabbitMQ (``e2e-rabbitmq`` of docker-compose.e2e-infra.yml); ``E2E_RABBITMQ_*`` say
where, see ``tests/e2e/rabbitmq.py``. Pipeline: ``pipelines/dist_rabbitmq_pipelines.py``.
"""

import asyncio
import uuid
from typing import Any, Dict, List

import pytest

from tests.e2e.rabbitmq import body, drain, temporary_queue

from .helpers import Manager


@pytest.fixture
def run() -> str:
    return f"dist-mq-{uuid.uuid4().hex[:8]}"


def _ids(messages: List[Any]) -> List[int]:
    return sorted(body(m)["id"] for m in messages)


async def _wait(manager: Manager, execution: str) -> Dict[str, Any]:
    # In a thread: the test's own connection to the broker must keep its heartbeat.
    return await asyncio.to_thread(manager.wait, execution)


async def test_every_worker_sends_and_every_record_arrives_once(manager: Manager, run: str) -> None:
    async with temporary_queue(run) as (_, queue):
        execution = manager.run("dist_rabbitmq", {"run": run, "total": 3000, "per_job": 50})
        stats = await _wait(manager, execution)
        found = await drain(queue, 3000)

    assert (stats["state"], stats["jobs_completed"]) == ("completed", 60), stats
    assert _ids(found) == list(range(1, 3001))
    # The job's string parameters are headers, as on a Kafka message.
    assert {m.headers["execution_id"] for m in found} == {execution}


async def test_a_record_rate_limit_sends_in_slices(manager: Manager, run: str) -> None:
    async with temporary_queue(run) as (_, queue):
        execution = manager.run(
            "dist_rabbitmq", {"run": run, "total": 60, "per_job": 30}, record_rate_limit=600
        )
        stats = await _wait(manager, execution)
        found = await drain(queue, 60)

    assert stats["state"] == "completed", stats
    assert _ids(found) == list(range(1, 61))
    # 10 records a second: a job of 30 is more than one send.
    assert max(int(j["stats"]["record_rate_sends"]) for j in manager.jobs(execution)) > 1


async def test_a_full_queue_holds_the_run_and_loses_nothing(manager: Manager, run: str) -> None:
    limit = {"x-max-length": 40, "x-overflow": "reject-publish"}
    async with temporary_queue(run, limit) as (_, queue):
        execution = manager.run(
            "dist_rabbitmq", {"run": run, "total": 400, "per_job": 100, "attempts": 200}
        )
        await asyncio.sleep(3)  # full by now, with every job still sending
        assert manager.stats(execution)["state"] == "running"
        found = await drain(queue, 400, timeout=120)
        stats = await _wait(manager, execution)

    assert (stats["state"], stats["jobs_failed"]) == ("completed", 0), stats
    # Once each: a retry sends only the messages the broker refused.
    assert _ids(found) == list(range(1, 401))
    retries = [j["stats"].get("step_retries") for j in manager.jobs(execution)]
    assert any(r and r.get("destination:RabbitMQDestination") for r in retries), retries


async def test_a_queue_that_does_not_exist_fails_every_job_at_once(
    manager: Manager, run: str
) -> None:
    execution = manager.run(
        "dist_rabbitmq", {"run": run, "total": 100, "per_job": 50, "attempts": 200}
    )
    stats = await _wait(manager, execution)
    assert (stats["state"], stats["jobs_failed"]) == ("failed", 2), stats
    for job in manager.jobs(execution):
        assert f"queue '{run}' does not exist" in job["error_message"]
        assert not job["stats"].get("step_retries")


async def test_dedup_sends_a_record_to_each_place_a_function_names(
    manager: Manager, run: str
) -> None:
    async with temporary_queue(f"{run}-a") as (_, a), temporary_queue(f"{run}-b") as (_, b):
        for deduplicated in (0, 6):
            execution = manager.run("dist_rabbitmq_dedup", {"run": run, "total": 300})
            stats = await _wait(manager, execution)
            assert stats["state"] == "completed", stats
            assert stats["deduplicated_jobs"] == deduplicated, stats
        for queue in (a, b):
            assert _ids(await drain(queue, 300)) == list(range(1, 301))


async def test_a_replayed_run_of_the_same_pipeline_sends_nothing(run: str) -> None:
    from reflowfy.testing import run_pipeline
    from reflowfy.testing.cassette import Session, UnmockedCallError, activate
    from tests.e2e_distributed.pipelines.dist_rabbitmq_pipelines import DistRabbitMQPipeline

    async with temporary_queue(run) as (_, queue):
        destination = DistRabbitMQPipeline().define_destination([], {"run": run})
        with activate(Session("replay")):
            with pytest.raises(UnmockedCallError, match="a RabbitMQ connection to"):
                await destination.send([{"id": 1}])
            result = await asyncio.to_thread(
                run_pipeline, DistRabbitMQPipeline, params={"run": run, "total": 10}
            )
        assert len(result.sent) == 10  # to the capture
        assert await drain(queue, 0) == []
