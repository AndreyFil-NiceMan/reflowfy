"""
E2E tests for ``rabbitmq_destination`` against a real RabbitMQ.

The first ones run ``e2e_rabbitmq_test`` in the services and read its queue; the others
send from here, through a proxy that can lose or silence the connection.

Prerequisites:
    - RabbitMQ on localhost:5673 (docker-compose.e2e-infra.yml)
    - ReflowManager on localhost:8002

Run:
    pytest tests/e2e/destinations/test_rabbitmq_destination.py -v
"""

import asyncio
import contextlib
import os
import sys
import time
import uuid
from typing import Any, Dict, Iterator, List

import aio_pika
import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.rabbitmq import CONFIRMS_ON, LOGIN, URL, Proxy, body, drain, temporary_queue

import reflowfy
from reflowfy import (
    DestinationError,
    PermanentDestinationError,
    RetryConfig,
    console_destination,
    rabbitmq_destination,
)
from reflowfy.core.record_rate import acknowledged_scope
from reflowfy.destinations.pool import loop_pool_scope
from reflowfy.execution.content_dedup import destination_identity, with_place
from reflowfy.testing.cassette import Session, UnmockedCallError, activate

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
PIPELINE_NAME = "e2e_rabbitmq_test"
MAX_WAIT = 120
ONCE = RetryConfig(max_attempts=1)


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


@pytest.fixture
def run() -> str:
    return f"e2e-mq-{uuid.uuid4().hex[:8]}"


async def _run_and_wait(
    manager: httpx.Client, params: Dict[str, Any], pipeline: str = PIPELINE_NAME
) -> Dict[str, Any]:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, f"/run failed {resp.status_code}: {resp.text}"
    execution_id = resp.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed"):
            break
        await asyncio.sleep(POLL_INTERVAL)
    return stats


def _dest(**kwargs: Any) -> Any:
    return rabbitmq_destination(**{"url": URL, "retry_config": ONCE, **LOGIN, **kwargs})


def _records(n: int) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(n)]


# ---------------------------------------------------------------- in the services


async def test_every_record_is_one_message_in_its_queue(manager: httpx.Client, run: str) -> None:
    async with temporary_queue(run) as (_, queue):
        stats = await _run_and_wait(manager, {"run": run})
        assert stats.get("state") == "completed", stats
        found = await drain(queue, expected=20)

    assert sorted(body(m)["id"] for m in found) == list(range(1, 21))
    for message in found:
        assert set(body(message)) == {"id", "run"}  # value_field: record["data"] alone
        assert message.headers["record-id"] == str(body(message)["id"])
        assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        assert message.content_type == "application/json"


async def test_an_exchange_routes_by_each_records_key(manager: httpx.Client, run: str) -> None:
    async with temporary_queue(run) as (channel, even), temporary_queue(f"{run}-odd") as (_, odd):
        exchange = await channel.declare_exchange(run, aio_pika.ExchangeType.TOPIC)
        try:
            await even.bind(exchange, "orders.even")
            # Bound on the first channel: this queue's own does not know the exchange.
            await (await channel.get_queue(f"{run}-odd")).bind(exchange, "orders.odd")
            stats = await _run_and_wait(manager, {"run": run, "scenario": "exchange"})
            assert stats.get("state") == "completed", stats
            evens, odds = await drain(even, 10), await drain(odd, 10)
        finally:
            await exchange.delete()

    assert sorted(body(m)["data"]["id"] for m in evens) == list(range(2, 21, 2))
    assert sorted(body(m)["data"]["id"] for m in odds) == list(range(1, 21, 2))
    for message in evens + odds:
        assert message.headers["record-id"] == body(message)["data"]["id"]  # an int, still
        assert message.headers["ratio"] == 0.5
        assert message.headers["nullable"] is None


async def test_a_queue_that_does_not_exist_fails_the_job(manager: httpx.Client, run: str) -> None:
    stats = await _run_and_wait(manager, {"run": run, "scenario": "missing"})
    assert stats.get("state") == "failed", stats
    assert stats["jobs_failed"] == stats["total_jobs"] == 2, stats
    errors = manager.get(f"/executions/{stats['execution_id']}/errors").text
    assert "reached no queue" in errors and "PermanentDestinationError" in errors


async def test_dedup_sends_a_record_to_each_place_a_function_names(
    manager: httpx.Client, run: str
) -> None:
    async with temporary_queue(f"{run}-a") as (_, a), temporary_queue(f"{run}-b") as (_, b):
        for deduplicated in (0, 2):
            stats = await _run_and_wait(manager, {"run": run}, "e2e_rabbitmq_dedup_test")
            assert stats.get("state") == "completed", stats
            assert stats["deduplicated_jobs"] == deduplicated, stats
        for queue in (a, b):
            assert sorted(body(m)["data"]["id"] for m in await drain(queue, 20)) == list(
                range(1, 21)
            )


# ---------------------------------------------------------------- what the broker refuses


async def test_more_than_one_window_arrives_in_order(run: str) -> None:
    async with temporary_queue(run) as (_, queue):
        destination = _dest(queue=run)
        await destination.send_with_retry(_records(2500), {"job_id": "j1"})
        await destination.close()
        found = await drain(queue, 2500)
    assert [body(m)["id"] for m in found] == list(range(2500))
    assert found[0].headers == {"job_id": "j1"}


async def test_messages_with_no_queue_are_dropped_when_that_is_asked_for(run: str) -> None:
    destination = _dest(queue=run, mandatory=False, persistent=False)
    await destination.send(_records(2))
    await destination.send([])
    await destination.close()


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"queue": "nope-{id}"}, "no queue has the name its routing key gives"),
        ({"queue": "nope"}, "queue 'nope' does not exist"),
        ({"exchange": "amq.topic", "routing_key": "nope"}, "none is bound to exchange 'amq.topic'"),
        ({"exchange": "nope"}, "refused a message for exchange 'nope': NOT_FOUND"),
    ],
)
async def test_what_no_retry_fixes_is_a_permanent_error(kwargs: Dict[str, Any], error: str) -> None:
    destination = _dest(retry_config=RetryConfig(max_attempts=5, min_wait_seconds=30), **kwargs)
    try:
        with pytest.raises(PermanentDestinationError, match=error):
            await destination.send_with_retry(_records(1))
    finally:
        await destination.close()


async def test_a_full_queue_is_retried_with_only_the_refused_messages(run: str) -> None:
    limit = {"x-max-length": 3, "x-overflow": "reject-publish"}
    async with temporary_queue(run, limit) as (_, queue):
        acknowledged: List[int] = []
        destination = _dest(queue=run)
        with acknowledged_scope(lambda _to, records: acknowledged.extend(r["id"] for r in records)):
            with pytest.raises(DestinationError, match=f"was refused for queue '{run}'"):
                await destination.send(_records(6))
        await destination.close()
        stored = [body(m)["id"] for m in await drain(queue, 3)]
        assert sorted(acknowledged) == sorted(stored)

        patient = _dest(
            queue=run,
            retry_config=RetryConfig(max_attempts=60, min_wait_seconds=0.1, max_wait_seconds=0.2),
        )
        sending = asyncio.ensure_future(patient.send_with_retry(_records(12)))
        found = [body(m)["id"] for m in await drain(queue, 12)]
        await sending
        await patient.close()
    assert sorted(found) == list(range(12))


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"password": "wrong"}, "ACCESS_REFUSED"),
        ({"url": URL + "no-such-vhost"}, "check that the virtual host in url exists"),
        ({"url": "amqp://127.0.0.1:1/"}, "Could not connect to RabbitMQ at 127.0.0.1:1"),
    ],
)
async def test_a_broker_that_takes_no_connection_says_why(
    kwargs: Dict[str, Any], error: str
) -> None:
    destination = _dest(queue="q", **kwargs)
    with pytest.raises(DestinationError, match=error):
        await destination.send(_records(1))
    assert await destination.health_check() is False
    await destination.close()


def _raises(record: Dict[str, Any]) -> str:
    raise KeyError(record["id"])


@pytest.mark.parametrize(
    "kwargs, record, error",
    [
        ({"queue": "{region}"}, {"region": None}, "is null"),
        ({"queue": "{region}"}, {"region": "x" * 256}, "is over 255 bytes"),
        ({"exchange": "", "routing_key": lambda r: 5}, {}, "routing_key for record 1 of 1 is int"),
        ({"exchange": "", "routing_key": _raises}, {"id": 1}, "function failed on record 1 of 1"),
        ({"queue": "q", "headers": lambda r: {"n": 2**63}}, {}, "does not fit in 64 bits"),
        ({"queue": "q", "headers": lambda r: {"n" * 129: 1}}, {}, "is over 128 bytes"),
        ({"queue": "q", "headers": lambda r: {"n": b"x"}}, {}, "header values must be"),
        ({"queue": "q", "headers": lambda r: {"n": "\ud800"}}, {}, "is not valid Unicode text"),
        ({"queue": "q", "headers": lambda r: {1: "x"}}, {}, "header names must be str"),
        ({"queue": "q", "headers": lambda r: ["x"]}, {}, "expected a mapping or None"),
        ({"queue": "q", "headers": lambda r: None}, {"x": {1}}, "is not JSON serializable"),
    ],
)
async def test_a_record_that_makes_no_message_sends_nothing(
    kwargs: Dict[str, Any], record: Dict[str, Any], error: str
) -> None:
    with pytest.raises(ValueError, match=error):
        _dest(**kwargs).check_messages([record])


@pytest.mark.parametrize(
    "kwargs, error",
    [
        ({"url": 5, "queue": "q"}, "url must be a str"),
        ({"url": "http://mq", "queue": "q"}, "url must look like"),
        ({"url": "amqp://u:a/b@mq", "queue": "q"}, "url must look like"),
        ({"queue": "q", "password": None}, "username and password go together"),
        ({"queue": "q", "exchange": "e"}, "leave out exchange="),
        ({"queue": ""}, "queue must be a non-empty str"),
        ({}, "queue= or exchange="),
        ({"exchange": "e" * 128}, "at most 127 characters"),
        ({"url": "amqp://user:123/secret@mq", "queue": "q"}, "url must look like"),
        ({"exchange": ""}, "needs a routing_key"),
        ({"exchange": "e", "routing_key": 5}, "routing_key must be"),
        ({"queue": "q", "timeout": 0}, "timeout must be"),
        ({"queue": "q", "headers": ["x"]}, "headers must be a mapping"),
        ({"queue": "q", "headers": {"x": 1}}, "static headers must map str to str"),
    ],
)
def test_a_setting_that_cannot_work_is_refused_when_built(
    kwargs: Dict[str, Any], error: str
) -> None:
    with pytest.raises((TypeError, ValueError), match=error):
        _dest(**kwargs)


def test_where_a_record_goes_is_known_without_the_password() -> None:
    keyed = _dest(exchange="", routing_key=_raises)
    assert keyed.identity_config()["routing_key"] == "(per record)"
    assert keyed.record_place({"id": 1}) is None  # _raises: the send says so
    assert _dest(queue="{id}").record_place({"id": 1}) is None  # the template says it
    assert keyed.span_target() == {"queue": "(per record)"}
    assert _dest(exchange="ev").span_target() == {"exchange": "ev"}
    console = console_destination()  # nothing but its settings says where a record goes
    where = destination_identity(console)
    assert with_place(where, console, {"id": 1}) is where
    assert LOGIN["password"] not in str(_dest(queue="q").identity_config()["url"])


# ---------------------------------------------------------------- the connection


async def test_a_connection_lost_while_idle_is_replaced(run: str) -> None:
    async with temporary_queue(run) as (_, queue), Proxy() as proxy, loop_pool_scope():
        for expected in (1, 2):
            destination = _dest(queue=run, url=proxy.url)
            assert await destination.health_check() is True
            await destination.send(_records(1))
            await destination.close()
            assert proxy.connections == expected
            proxy.cut()
            await asyncio.sleep(0.3)
        assert len(await drain(queue, 2)) == 2


async def test_a_connection_lost_while_sending_is_retried(run: str) -> None:
    async with temporary_queue(run) as (_, queue), Proxy() as proxy:
        retry = RetryConfig(max_attempts=3, min_wait_seconds=0.1)
        destination = _dest(queue=run, url=proxy.url, retry_config=retry)
        proxy.silence_after(CONFIRMS_ON)
        sending = asyncio.ensure_future(destination.send_with_retry(_records(50)))
        await asyncio.sleep(0.5)  # published, with every confirm held back
        proxy.speak()
        proxy.cut()
        await sending
        await destination.close()
        assert proxy.connections == 2
        found = [body(m)["id"] for m in await drain(queue, 50)]
    # At least once: what the broker stored without being able to say so is sent again.
    assert set(found) == set(range(50))


@pytest.mark.parametrize("pooled", [False, True])
async def test_a_broker_that_stops_confirming_times_out(run: str, pooled: bool) -> None:
    async with temporary_queue(run), Proxy() as proxy:
        async with loop_pool_scope() if pooled else contextlib.nullcontext():
            proxy.silence_after(CONFIRMS_ON)
            for error in ("confirmed no message in 1s", "no answer in 1s"):
                destination = _dest(queue=run, url=proxy.url, timeout=1)
                with pytest.raises(DestinationError, match=error):
                    await destination.send(_records(5))
                await destination.close()
            proxy.speak()
            destination = _dest(queue=run, url=proxy.url, timeout=5)
            await destination.send(_records(1))
            await destination.close()


async def test_a_broker_that_misses_its_heartbeats_is_retried(run: str) -> None:
    async with temporary_queue(run) as (_, queue), Proxy() as proxy:
        # The client gives a broker 3 x (heartbeat + 1) seconds, then cancels what waits.
        destination = _dest(queue=run, url=proxy.url + "?heartbeat=1", timeout=20)
        assert await destination.health_check() is True
        proxy.silence()
        with pytest.raises(DestinationError, match="the broker stopped answering"):
            await destination.send(_records(1))
        proxy.speak()
        await destination.send(_records(1))
        await destination.close()
        assert proxy.connections == 2
        assert len(await drain(queue, 1)) == 1


async def test_a_replayed_test_never_reaches_the_broker(run: str) -> None:
    destination = _dest(queue=run)
    with activate(Session("replay")) as session:
        with pytest.raises(UnmockedCallError, match="a RabbitMQ connection to"):
            await destination.send(_records(1))
    assert len(session.refused) == 1
    async with temporary_queue(run) as (_, queue):
        with activate(Session("passthrough")):
            await destination.send(_records(1))
        assert len(await drain(queue, 1)) == 1
    await destination.close()


def test_without_aio_pika_the_error_says_how_to_install_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delitem(reflowfy.__dict__, "rabbitmq_destination", raising=False)
    for module in ("reflowfy.destinations.rabbitmq", "reflowfy.testing.rabbitmq_layer"):
        monkeypatch.delitem(sys.modules, module, raising=False)
    for client in ("aio_pika", "aiormq"):
        monkeypatch.setitem(sys.modules, client, None)
    with activate(Session("replay")):  # nothing to patch, nothing to say
        pass
    with pytest.raises(ImportError, match=r"pip install 'reflowfy\[rabbitmq\]'"):
        getattr(reflowfy, "rabbitmq_destination")
