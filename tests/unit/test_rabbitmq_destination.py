"""RabbitMQDestination: settings, messages, confirms, failures, pooling and health.

A fake aio-pika connection records what is published; no broker. The real one is
tests/e2e/destinations/test_rabbitmq_destination.py.
"""

import asyncio
import contextlib
import json
import ssl
from types import SimpleNamespace
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple, cast

import aio_pika
import pytest
from aio_pika.exceptions import (
    AMQPConnectionError,
    ChannelInvalidStateError,
    ChannelNotFoundEntity,
    DeliveryError,
    PublishError,
)
from aiormq.exceptions import InvalidFrameError

import reflowfy.destinations.rabbitmq as rabbit
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.delivery import acknowledged_scope
from reflowfy.destinations.base import RetryConfig
from reflowfy.destinations.pool import loop_pool_scope
from reflowfy.destinations.rabbitmq import RabbitMQDestination, rabbitmq_destination
from reflowfy.execution.content_dedup import (
    compute_record_hash,
    destination_identity,
    with_place,
)

URL = "amqp://mq:5672/shop"
Refusal = Optional[BaseException]


class Broker:
    """What the fake connections share: what arrived, and what goes wrong."""

    def __init__(self) -> None:
        self.connections: List["FakeConnection"] = []
        self.sent: List[SimpleNamespace] = []
        self.connect_errors: List[BaseException] = []
        self.refuse: Callable[[int], Refusal] = lambda n: None
        """Called with the number of each publish (from 1): the error it fails with."""
        self.silent_after: Optional[int] = None
        self.channel_error: Optional[BaseException] = None
        self.publishes = 0

    @property
    def bodies(self) -> List[Any]:
        return [json.loads(m.body) for m in self.sent]


class FakeExchange:
    def __init__(self, broker: Broker, name: str) -> None:
        self.broker, self.name = broker, name

    async def publish(self, message: Any, routing_key: str, *, mandatory: bool) -> None:
        broker = self.broker
        broker.publishes += 1
        number = broker.publishes
        await asyncio.sleep(0)
        if broker.silent_after is not None and number > broker.silent_after:
            await asyncio.Event().wait()
        error = broker.refuse(number)
        if error is not None:
            raise error
        broker.sent.append(
            SimpleNamespace(
                exchange=self.name,
                key=routing_key,
                mandatory=mandatory,
                body=message.body,
                headers=message.headers,
                mode=message.delivery_mode,
                content_type=message.content_type,
            )
        )


class FakeChannel:
    def __init__(self, broker: Broker) -> None:
        self.broker = broker
        self.default_exchange = FakeExchange(broker, "")
        self.closed = 0

    async def initialize(self) -> None:
        if self.broker.channel_error is not None:
            raise self.broker.channel_error

    async def get_exchange(self, name: str, *, ensure: bool) -> FakeExchange:
        assert ensure is False  # asking needs the configure permission
        return FakeExchange(self.broker, name)

    async def close(self) -> None:
        self.closed += 1


class FakeConnection:
    broker: Broker

    def __init__(self, url: Any, ssl_context: Any = None) -> None:
        self.url, self.ssl_context = url, ssl_context
        self.connected = asyncio.Event()
        self.is_closed = False
        self.channels: List[FakeChannel] = []
        self.broker.connections.append(self)

    async def connect(self, timeout: float) -> None:
        if self.broker.connect_errors:
            raise self.broker.connect_errors.pop(0)
        self.connected.set()

    def channel(self, *, on_return_raises: bool) -> FakeChannel:
        assert on_return_raises  # else an unroutable message counts as confirmed
        self.channels.append(FakeChannel(self.broker))
        return self.channels[-1]

    async def close(self) -> None:
        self.is_closed = True


@pytest.fixture(autouse=True)
def broker(monkeypatch: pytest.MonkeyPatch) -> Iterator[Broker]:
    made = Broker()
    monkeypatch.setattr(FakeConnection, "broker", made, raising=False)
    monkeypatch.setattr(aio_pika, "Connection", FakeConnection)
    yield made


def _dest(**kwargs: Any) -> RabbitMQDestination:
    kwargs.setdefault("url", URL)
    if "exchange" not in kwargs:
        kwargs.setdefault("queue", "orders")
    kwargs.setdefault("retry_config", RetryConfig(max_attempts=1, min_wait_seconds=0))
    return rabbitmq_destination(**kwargs)


def _records(n: int) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(n)]


def _nack() -> DeliveryError:
    return DeliveryError(None, cast(Any, SimpleNamespace()))


def _returned() -> PublishError:
    # Its constructor reads the frame the broker returned, which the destination does not.
    return PublishError.__new__(PublishError)


# ---------------------------------------------------------------- settings


class TestSettings:
    @pytest.mark.parametrize(
        "kwargs, error",
        [
            ({"url": "http://mq"}, "url must look like"),
            ({"url": "amqp://"}, "url must look like"),
            ({"url": "amqp://u:pa/ss@mq"}, "url must look like"),
            ({"url": "amqp://mq:0"}, "url must look like"),
            ({"username": "u"}, "username and password go together"),
            ({"queue": ""}, "queue must be a non-empty str"),
            ({"queue": 5}, "queue must be a non-empty str"),
            ({"queue": "q", "exchange": "e"}, "leave out exchange="),
            ({"queue": "q", "routing_key": "k"}, "leave out exchange="),
            ({"queue": None}, "queue= or exchange="),
            ({"exchange": ""}, "default exchange needs a routing_key"),
            ({"exchange": "e" * 128}, "at most 127 characters"),
            ({"exchange": "a|b"}, "at most 127 characters"),
            ({"url": "amqp://user:123/secret@mq"}, "url must look like"),
            ({"url": "amqp://user:123?secret@mq"}, "url must look like"),
            ({"url": "amqp://user:123#secret@mq"}, "url must look like"),
            ({"url": "amqp://user:123/secret\n@mq"}, "url must look like"),
            ({"headers": {"h" * 129: "v"}}, "over 128 bytes"),
            ({"timeout": 0}, "timeout must be"),
            ({"timeout": True}, "timeout must be"),
        ],
    )
    def test_a_setting_that_cannot_work_is_refused_when_built(
        self, kwargs: Dict[str, Any], error: str
    ) -> None:
        with pytest.raises(ValueError, match=error):
            _dest(**kwargs)

    @pytest.mark.parametrize(
        "kwargs, error",
        [
            ({"url": None}, "url must be a str"),
            ({"exchange": "e", "routing_key": 5}, "routing_key must be"),
            ({"headers": ["a"]}, "headers must be a mapping"),
            ({"headers": {"n": 1}}, "static headers must map str to str"),
        ],
    )
    def test_a_setting_of_the_wrong_type_is_refused_when_built(
        self, kwargs: Dict[str, Any], error: str
    ) -> None:
        with pytest.raises(TypeError, match=error):
            _dest(**kwargs)

    def test_no_error_quotes_the_url(self) -> None:
        with pytest.raises(ValueError) as caught:
            _dest(url="amqp://u:hunter2/x@mq:99999999")
        assert "hunter2" not in str(caught.value)

    async def test_the_login_beside_the_url_is_taken_as_it_is(self, broker: Broker) -> None:
        dest = _dest(username="me", password="p@ss/w#rd%20")
        await dest.send(_records(1))
        url = broker.connections[0].url
        assert (url.user, url.password, url.host, url.path) == ("me", "p@ss/w#rd%20", "mq", "/shop")
        assert url.query["name"] == "reflowfy"

    async def test_a_connection_name_of_the_users_own_is_kept(self, broker: Broker) -> None:
        await _dest(url=URL + "?name=mine&heartbeat=30").send(_records(1))
        assert dict(broker.connections[0].url.query) == {"name": "mine", "heartbeat": "30"}

    async def test_the_ssl_context_reaches_the_connection(self, broker: Broker) -> None:
        context = ssl.create_default_context()
        await _dest(url="amqps://mq/", ssl_context=context).send(_records(1))
        assert broker.connections[0].ssl_context is context


# ---------------------------------------------------------------- messages


class TestMessages:
    async def test_one_message_per_record_in_order(self, broker: Broker) -> None:
        dest = _dest()
        await dest.send(_records(3), {"job_id": "j1", "attempt": 2})
        await dest.close()

        assert broker.bodies == _records(3)
        first = broker.sent[0]
        assert (first.exchange, first.key, first.mandatory) == ("", "orders", True)
        assert first.headers == {"job_id": "j1"}  # only strings
        assert first.mode == aio_pika.DeliveryMode.PERSISTENT
        assert first.content_type == "application/json"
        assert broker.connections[0].channels[0].closed == 1
        assert broker.connections[0].is_closed

    async def test_nothing_to_send_opens_no_connection(self, broker: Broker) -> None:
        dest = _dest()
        await dest.send([])
        await dest.close()
        assert broker.connections == []

    async def test_exchange_routing_key_value_field_and_headers_per_record(
        self, broker: Broker
    ) -> None:
        dest = _dest(
            exchange="ev",
            routing_key="orders.{data.region}",
            value_field="data",
            headers={"tenant": "{tenant}", "job_id": "mine"},
            persistent=False,
            mandatory=False,
        )
        await dest.send([{"tenant": 7, "data": {"region": "eu"}}], {"job_id": "j1"})
        only = broker.sent[0]
        assert (only.exchange, only.key, only.mandatory) == ("ev", "orders.eu", False)
        assert broker.bodies == [{"region": "eu"}]
        assert only.headers == {"tenant": "7", "job_id": "mine"}
        assert only.mode == aio_pika.DeliveryMode.NOT_PERSISTENT

    async def test_functions_give_the_routing_key_and_typed_headers(self, broker: Broker) -> None:
        headers = {"x-delay": 5, "f": 1.5, "b": True, "none": None, "s": "t"}
        dest = _dest(exchange="ev", routing_key=lambda r: f"k{r['id']}", headers=lambda r: headers)
        await dest.send(_records(2))
        assert [m.key for m in broker.sent] == ["k0", "k1"]
        assert broker.sent[0].headers == headers

    @pytest.mark.parametrize(
        "kwargs, record, error",
        [
            ({"queue": "{region}"}, {"id": 1}, "no matching field on record 2 of 2"),
            ({"queue": "{region}"}, {"region": None}, "is null"),
            ({"queue": "{region}"}, {"region": "x" * 256}, "record 2 of 2 is over 255 bytes"),
            (
                {"exchange": "e", "routing_key": lambda r: r["region"]},
                {"region": 5},
                "routing_key for record 2 of 2 is int",
            ),
            (
                {"exchange": "e", "routing_key": lambda r: r["region"]},
                {"id": 1},
                "routing_key function failed on record 2 of 2: KeyError",
            ),
            (
                {"headers": lambda r: {"n": r.get("big", 1)}},
                {"region": "eu", "big": 2**63},
                "'n' on record 2 of 2 does not fit in 64 bits",
            ),
            (
                {"headers": lambda r: {"n" * r.get("len", 1): 1}},
                {"region": "eu", "len": 129},
                "header name on record 2 of 2 is over 128 bytes",
            ),
            (
                {"headers": lambda r: {"n": r.get("raw", "")}},
                {"region": "eu", "raw": b"x"},
                "is bytes; header values must be str, int, float, bool or None",
            ),
            (
                {"headers": lambda r: {"n": r.get("raw", "")}},
                {"region": "eu", "raw": "\ud800"},
                "'n' on record 2 of 2 is not valid Unicode text",
            ),
            ({"queue": "{region}"}, {"region": "\ud800"}, "2 of 2 is not valid Unicode text"),
            ({}, {"region": "eu", "x": {1}}, "record 2 of 2 is not JSON serializable"),
        ],
    )
    async def test_a_record_that_makes_no_message_fails_before_anything_is_sent(
        self, broker: Broker, kwargs: Dict[str, Any], record: Dict[str, Any], error: str
    ) -> None:
        dest = _dest(**kwargs)
        records = [{"region": "eu"}, record]
        with pytest.raises(ValueError, match=error):
            await dest.send(records)
        with pytest.raises(ValueError, match=error):
            dest.check_messages(records)
        assert broker.connections == []


# ---------------------------------------------------------------- failures


class TestFailures:
    async def test_a_retry_sends_only_what_was_not_confirmed(
        self, broker: Broker, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(rabbit, "CONFIRM_WINDOW", 4)
        broker.refuse = lambda n: _nack() if n == 6 else None
        dest = _dest(retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0))
        await dest.send_with_retry(_records(10))
        # The second window lost record 5 and the third was never started.
        assert [b["id"] for b in broker.bodies] == [0, 1, 2, 3, 4, 6, 7, 5, 8, 9]

    async def test_a_refused_message_is_retryable_and_named(self, broker: Broker) -> None:
        broker.refuse = lambda n: _nack() if n == 2 else None
        with pytest.raises(DestinationError, match="record 2 of 3 was refused for queue 'orders'"):
            await _dest().send(_records(3))

    async def test_confirmed_records_are_acknowledged_beside_a_failure(
        self, broker: Broker
    ) -> None:
        broker.refuse = lambda n: _nack() if n == 2 else None
        dest = _dest()
        seen: List[Any] = []

        def acknowledged(sent_to: Any, records: List[Any], *_: Any) -> None:
            seen.extend(r["id"] for r in records)

        with acknowledged_scope(acknowledged):
            with pytest.raises(DestinationError):
                await dest.send(_records(3))
        assert seen == [0, 2]

    @pytest.mark.parametrize(
        "kwargs, error",
        [
            ({}, "queue 'orders' does not exist"),
            ({"queue": "{id}"}, "no queue has the name its routing key gives"),
            ({"exchange": "ev"}, "none is bound to exchange 'ev'"),
        ],
    )
    async def test_a_message_no_queue_takes_is_not_retried(
        self, broker: Broker, kwargs: Dict[str, Any], error: str
    ) -> None:
        broker.refuse = lambda n: _returned()
        dest = _dest(retry_config=RetryConfig(max_attempts=3, min_wait_seconds=0), **kwargs)
        with pytest.raises(PermanentDestinationError, match=error) as failed:
            await dest.send_with_retry(_records(1))
        assert "record 1 of 1" in str(failed.value)
        assert broker.publishes == 1

    async def test_a_closed_channel_that_no_retry_fixes_wins_over_its_followers(
        self, broker: Broker
    ) -> None:
        broker.refuse = lambda n: (
            ChannelInvalidStateError("closed")
            if n == 1
            else ChannelNotFoundEntity("NOT_FOUND - no exchange 'ev'")
        )
        with pytest.raises(PermanentDestinationError, match="for exchange 'ev': NOT_FOUND"):
            await _dest(exchange="ev").send(_records(2))

    async def test_a_lost_connection_counts_every_record_left(
        self, broker: Broker, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(rabbit, "CONFIRM_WINDOW", 2)
        broker.refuse = lambda n: AMQPConnectionError("gone") if n > 1 else None
        with pytest.raises(DestinationError, match="mq:5672 did not confirm 4 of 5 records") as e:
            await _dest().send(_records(5))
        assert isinstance(e.value.__cause__ or e.value.original_error, AMQPConnectionError)

    async def test_a_broker_that_stops_confirming_times_out_and_is_reconnected(
        self, broker: Broker
    ) -> None:
        broker.silent_after = 2
        dest = _dest(timeout=0.05)
        with pytest.raises(DestinationError, match="confirmed no message in 0.05s"):
            await dest.send(_records(5))
        first = broker.connections[0]
        # No goodbye on the channel: it would wait for the same silent broker.
        assert first.is_closed and first.channels[0].closed == 0
        broker.silent_after = None
        await dest.send(_records(1))
        assert len(broker.connections) == 2

    async def test_a_send_that_is_cancelled_leaves_no_publish_behind(self, broker: Broker) -> None:
        broker.silent_after = 0
        task = asyncio.ensure_future(_dest().send(_records(3)))
        while broker.publishes < 3:
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert asyncio.all_tasks() == {asyncio.current_task()}

    async def test_a_channel_that_does_not_close_does_not_fail_a_job_that_was_sent(
        self, broker: Broker, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def broken(self: Any) -> None:
            raise ChannelInvalidStateError("already closed")

        monkeypatch.setattr(FakeChannel, "close", broken)
        await _dest().send(_records(1))
        assert broker.bodies == _records(1)

    @pytest.mark.parametrize("pooled", [False, True])
    async def test_a_client_that_cancels_itself_is_a_lost_connection(
        self, broker: Broker, pooled: bool
    ) -> None:
        # aiormq does that to all that waits when the broker misses its heartbeats.
        broker.channel_error = asyncio.CancelledError()
        async with loop_pool_scope() if pooled else contextlib.nullcontext():
            first = _dest()
            with pytest.raises(DestinationError, match="the broker stopped answering"):
                await first.send(_records(1))
            await first.close()
            broker.channel_error = None
            assert broker.connections[0].is_closed
            broker.refuse = lambda n: asyncio.CancelledError()
            second = _dest()
            with pytest.raises(DestinationError, match="1 of 1 records: .*stopped answering"):
                await second.send(_records(1))
            await second.close()
            broker.publishes = 0
            broker.refuse = lambda n: asyncio.CancelledError() if n == 1 else None
            dest = _dest(retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0))
            await dest.send_with_retry(_records(2))
            await dest.close()
        assert len(broker.connections) == 4
        assert [b["id"] for b in broker.bodies] == [1, 0]

    async def test_an_error_opening_the_channel_is_a_destination_error(
        self, broker: Broker
    ) -> None:
        broker.channel_error = ChannelInvalidStateError("no more channels")
        with pytest.raises(DestinationError, match="Unexpected error: ChannelInvalidStateError"):
            await _dest().send(_records(1))

    @pytest.mark.parametrize(
        "raised, error",
        [
            (asyncio.TimeoutError(), "no answer in 30s"),
            (asyncio.CancelledError(), "the broker stopped answering"),
            (InvalidFrameError("Connection.Close"), "check that the virtual host"),
            (OSError("refused"), "OSError: refused"),
        ],
    )
    async def test_no_connection_says_why(
        self, broker: Broker, raised: BaseException, error: str
    ) -> None:
        broker.connect_errors = [raised]
        with pytest.raises(DestinationError, match=f"connect to RabbitMQ at mq:5672: .*{error}"):
            await _dest().send(_records(1))
        assert broker.connections[0].is_closed

    async def test_another_error_while_connecting_goes_on_as_it_is(self, broker: Broker) -> None:
        broker.connect_errors = [RuntimeError("a bug")]
        with pytest.raises(RuntimeError, match="a bug"):
            await _dest(url="amqps://mq").send(_records(1))
        assert broker.connections[0].is_closed

    async def test_a_default_port_is_named_in_errors(self, broker: Broker) -> None:
        broker.connect_errors = [OSError("refused")]
        with pytest.raises(DestinationError, match="mq:5671"):
            await _dest(url="amqps://mq").send(_records(1))


# ---------------------------------------------------------------- connections


class TestConnections:
    async def test_same_broker_and_login_share_a_pooled_connection(self, broker: Broker) -> None:
        async with loop_pool_scope():
            for kwargs in ({}, {"queue": "other"}, {"username": "b", "password": "p"}):
                dest = _dest(**kwargs)
                await dest.send(_records(1))
                await dest.close()
            assert len(broker.connections) == 2
            assert not any(c.is_closed for c in broker.connections)
        assert all(c.is_closed for c in broker.connections)

    async def test_a_pooled_connection_the_broker_dropped_is_replaced(self, broker: Broker) -> None:
        async with loop_pool_scope():
            await _dest().send(_records(1))
            broker.connections[0].connected.clear()
            await _dest().send(_records(1))
            assert len(broker.connections) == 2
            assert len(broker.sent) == 2

    async def test_a_pooled_connection_that_went_silent_is_evicted(self, broker: Broker) -> None:
        async with loop_pool_scope() as pool:
            broker.silent_after = 0
            dest = _dest(timeout=0.05)
            with pytest.raises(DestinationError):
                await dest.send(_records(1))
            assert len(pool) == 0

    async def test_a_connection_of_its_own_is_reused_and_replaced_when_dropped(
        self, broker: Broker
    ) -> None:
        dest = _dest()
        await dest.send(_records(1))
        await dest.send(_records(1))
        assert len(broker.connections) == 1
        broker.connections[0].connected.clear()
        await dest.send(_records(1))
        assert len(broker.connections) == 2

    async def test_a_connection_that_does_not_close_is_left(
        self, broker: Broker, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(rabbit, "CLOSE_TIMEOUT_SECONDS", 0.01)
        dest = _dest()
        await dest.send(_records(1))

        async def never() -> None:
            await asyncio.Event().wait()

        monkeypatch.setattr(broker.connections[0], "close", never)
        await asyncio.wait_for(dest.close(), 5)


# ---------------------------------------------------------------- what the worker asks


def by_region(record: Any) -> str:
    return str(record["region"])


class TestIdentityAndHealth:
    def test_identity_is_where_a_record_goes_without_password_or_settings(self) -> None:
        def identity(**kwargs: Any) -> Dict[str, Any]:
            return _dest(**kwargs).identity_config()

        base = identity(url="amqp://u:one@mq/shop")
        assert base == identity(url="amqp://u:two@mq/shop?heartbeat=9", timeout=5, persistent=False)
        assert "one" not in json.dumps(base)
        assert base != identity(url="amqp://v:one@mq/shop")
        assert base != identity(url="amqp://u:one@mq/other")
        assert base != identity(url="amqp://u:one@mq/shop", queue="b")

    def test_two_routing_functions_are_two_places_for_dedup(self) -> None:
        def route(key: str) -> Callable[[Any], str]:
            return lambda record: key + record["region"]

        def digest(dest: RabbitMQDestination, record: Any) -> bytes:
            where = with_place(destination_identity(dest), dest, record)
            return compute_record_hash("p", record, where)

        eu = {"region": "eu"}
        a, b = (_dest(exchange="e", routing_key=route(k)) for k in "ab")
        assert digest(a, eu) != digest(b, eu)
        assert digest(a, eu) == digest(_dest(exchange="e", routing_key=route("a")), eu)
        assert _dest(queue="{region}").record_place(eu) is None  # the template is the identity
        assert a.record_place({}) is None  # the send says what is wrong with it

    @pytest.mark.parametrize(
        "kwargs, target",
        [
            ({}, {"queue": "orders"}),
            ({"exchange": "ev"}, {"exchange": "ev"}),
            ({"exchange": "", "routing_key": by_region}, {"queue": "(per record)"}),
        ],
    )
    def test_span_target_names_the_place(
        self, kwargs: Dict[str, Any], target: Dict[str, Any]
    ) -> None:
        assert _dest(**kwargs).span_target() == target

    async def test_a_default_exchange_with_a_key_function_is_named_in_errors(
        self, broker: Broker
    ) -> None:
        broker.refuse = lambda n: _nack()
        with pytest.raises(DestinationError, match="refused for the default exchange"):
            await _dest(exchange="", routing_key=by_region).send([{"region": "eu"}])

    async def test_health(self, broker: Broker) -> None:
        broker.connect_errors = [OSError("refused")]
        dest = _dest()
        assert await dest.health_check() is False
        assert await dest.health_check() is True
        same: Tuple[Any, Any] = (dest.health_key(), _dest(queue="b").health_key())
        assert same[0] == same[1]
        await dest.close()
