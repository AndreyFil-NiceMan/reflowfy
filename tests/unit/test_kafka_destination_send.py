"""KafkaDestination: connection kwargs, send, health_check (lag) and close.

Fake aiokafka producer/consumer/admin classes record every call; no broker.
"""

import asyncio
import datetime as dt
import json
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Optional, cast

import aiokafka
import aiokafka.admin
import pytest
from aiokafka.errors import (
    KafkaConnectionError,
    KafkaError,
    KafkaTimeoutError,
    NotEnoughReplicasError,
)
from aiokafka.structs import TopicPartition

import reflowfy.destinations.kafka as kafka_mod
import reflowfy.core.kafka_lag as kafka_lag_mod
from reflowfy.destinations.base import RetryConfig
from reflowfy.core.exceptions import DestinationError
from reflowfy.destinations.kafka import KafkaDestination, kafka_destination


class _ListHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.messages: List[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@contextmanager
def capture_logs(name: str) -> Iterator[List[str]]:
    """Collect a logger's messages directly (the 'reflowfy' logger may not propagate)."""
    target = logging.getLogger(name)
    handler = _ListHandler()
    old_level = target.level
    target.addHandler(handler)
    target.setLevel(logging.DEBUG)
    try:
        yield handler.messages
    finally:
        target.removeHandler(handler)
        target.setLevel(old_level)


# ---------------------------------------------------------------- fakes


class FakeProducer:
    """Records constructor kwargs and every send; can fail on start or on the Nth send."""

    instances: List["FakeProducer"] = []
    fail_start: Optional[BaseException] = None
    fail_on_send: Optional[int] = None  # 1-based send number that raises
    send_error: BaseException = KafkaError("broker gone")

    def __init__(self, **kwargs: Any):
        self.kwargs = kwargs
        self.started = False
        self.stopped = 0
        self.sent: List[Dict[str, Any]] = []
        self.attempts = 0
        FakeProducer.instances.append(self)

    async def start(self) -> None:
        if FakeProducer.fail_start is not None:
            raise FakeProducer.fail_start
        self.started = True

    async def stop(self) -> None:
        self.stopped += 1

    async def send(self, topic: str, value: bytes, key: Any = None, headers: Any = None):
        """aiokafka's send(): queue the message, return a future for its ack.

        ``fail_on_send=N`` makes the Nth message's ack fail (the broker refused it);
        the others are still delivered, as they are in a real batch.
        """
        self.attempts += 1
        future: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
        if FakeProducer.fail_on_send is not None and self.attempts == FakeProducer.fail_on_send:
            future.set_exception(FakeProducer.send_error)
            return future
        message = {"topic": topic, "value": value, "headers": headers}
        if key is not None:
            message["key"] = key
        self.sent.append(message)
        future.set_result(None)
        return future


@pytest.fixture(autouse=True)
def fake_producer(monkeypatch):
    FakeProducer.instances = []
    FakeProducer.fail_start = None
    FakeProducer.fail_on_send = None
    FakeProducer.send_error = KafkaError("broker gone")
    monkeypatch.setattr(kafka_mod, "AIOKafkaProducer", FakeProducer)
    return FakeProducer


def _dest(**kwargs: Any) -> KafkaDestination:
    kwargs.setdefault("bootstrap_servers", "k:9092")
    kwargs.setdefault("topic", "out")
    # No retry back-off in unit tests.
    kwargs.setdefault("retry_config", RetryConfig(max_attempts=1, min_wait_seconds=0))
    return kafka_destination(**kwargs)


# ---------------------------------------------------------------- connection kwargs


class TestConnectionKwargs:
    def test_plaintext_has_only_bootstrap_servers(self):
        assert _dest()._build_connection_kwargs() == {"bootstrap_servers": "k:9092"}

    def test_comma_separated_servers_are_split(self):
        dest = _dest(bootstrap_servers="a:1, b:2,")
        assert dest._build_connection_kwargs()["bootstrap_servers"] == ["a:1", "b:2"]

    def test_sasl_defaults_when_only_credentials_given(self):
        kwargs = _dest(sasl_username="u", sasl_password="p")._build_connection_kwargs()
        assert kwargs == {
            "bootstrap_servers": "k:9092",
            "security_protocol": "SASL_PLAINTEXT",
            "sasl_mechanism": "SCRAM-SHA-256",
            "sasl_plain_username": "u",
            "sasl_plain_password": "p",
        }

    def test_sasl_ssl_with_explicit_mechanism(self):
        kwargs = _dest(
            security_protocol="SASL_SSL",
            sasl_mechanism="SCRAM-SHA-512",
            sasl_username="u",
            sasl_password="p",
        )._build_connection_kwargs()
        assert kwargs["security_protocol"] == "SASL_SSL"
        assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"

    def test_username_without_password_is_refused_when_built(self):
        with pytest.raises(ValueError, match="password is empty"):
            _dest(sasl_username="u", sasl_password="")

    def test_ssl_without_sasl_keeps_the_security_protocol(self):
        kwargs = _dest(security_protocol="SSL")._build_connection_kwargs()
        assert kwargs.get("security_protocol") == "SSL"


# ---------------------------------------------------------------- producer lifecycle


class TestProducer:
    async def test_producer_is_created_once_with_compression_and_client_id(self, fake_producer):
        dest = _dest(compression_type="lz4", sasl_username="svc", sasl_password="pw")

        await dest.send([{"a": 1}])
        await dest.send([{"a": 2}])

        assert len(fake_producer.instances) == 1
        kwargs = fake_producer.instances[0].kwargs
        assert kwargs["compression_type"] == "lz4"
        assert kwargs["client_id"] == "svc"
        assert kwargs["sasl_plain_password"] == "pw"

    async def test_no_client_id_without_sasl(self, fake_producer):
        await _dest().send([{"a": 1}])
        assert "client_id" not in fake_producer.instances[0].kwargs

    async def test_failed_start_is_retried_with_a_new_producer(self, fake_producer):
        dest = _dest()
        fake_producer.fail_start = KafkaConnectionError("down")
        # A DestinationError, so retry_config and job_retry retry it: aiokafka's own
        # error was retried by neither.
        with pytest.raises(DestinationError, match="Could not start a producer") as info:
            await dest.send([{"a": 1}])
        assert isinstance(info.value.__cause__, KafkaConnectionError)

        fake_producer.fail_start = None
        await dest.send([{"a": 1}])

        assert len(fake_producer.instances) == 2
        assert fake_producer.instances[1].sent

    async def test_unknown_producer_setting_is_ignored_with_a_warning(
        self, fake_producer, caplog, monkeypatch
    ):
        monkeypatch.setattr(kafka_mod, "_warned_producer_keys", set())
        # The Java client's batch_size is not an AIOKafkaProducer parameter: passing
        # it through would fail every job with a TypeError.
        with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.kafka"):
            await _dest(batch_size=16384, acks="all").send([{"a": 1}])
            # A destination is built per job: the second one does not warn again.
            await _dest(batch_size=16384).send([{"a": 1}])
        kwargs = fake_producer.instances[0].kwargs
        assert "batch_size" not in kwargs and kwargs["acks"] == "all"
        assert caplog.text.count("ignoring producer setting 'batch_size'") == 1

    def test_an_unknown_setting_is_told_when_built_with_a_suggestion(self, caplog, monkeypatch):
        monkeypatch.setattr(kafka_mod, "_warned_producer_keys", set())
        with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.kafka"):
            _dest(vaule_field="x", zzz=1)
        assert "'vaule_field'" in caplog.text and "did you mean 'value_field'?" in caplog.text
        assert "'zzz'" in caplog.text and caplog.text.count("did you mean") == 1

    async def test_serializers_are_never_forwarded(self, fake_producer, monkeypatch):
        # send() hands the producer bytes already; a serializer would encode them twice.
        monkeypatch.setattr(kafka_mod, "_warned_producer_keys", set())
        await _dest(value_serializer=lambda v: v, key_serializer=lambda k: k).send([{"a": 1}])
        kwargs = fake_producer.instances[0].kwargs
        assert "value_serializer" not in kwargs and "key_serializer" not in kwargs

    def test_ssl_context_is_used_but_kept_out_of_config(self):
        import ssl

        ctx = ssl.create_default_context()
        dest = _dest(security_protocol="SSL", ssl_context=ctx)
        # Not config: its repr is an address, which would change the dedup identity.
        assert "ssl_context" not in dest.config
        assert dest._build_connection_kwargs()["ssl_context"] is ctx

    async def test_every_replica_has_a_message_unless_acks_says_otherwise(self, fake_producer):
        given = [{}, {"acks": 1}, {"acks": 0}, {"acks": -1}, {"enable_idempotence": True}]
        for config in given:
            await _dest(**config).send([{"a": 1}])
        assert [p.kwargs["acks"] for p in fake_producer.instances] == ["all", 1, 0, -1, "all"]

    async def test_extra_producer_config_reaches_the_producer(self, fake_producer):
        await _dest(acks="all", linger_ms=5).send([{"a": 1}])
        kwargs = fake_producer.instances[0].kwargs
        assert kwargs.get("acks") == "all"
        assert kwargs.get("linger_ms") == 5


# ---------------------------------------------------------------- send


class TestSend:
    async def test_each_record_is_one_message_in_order(self, fake_producer):
        records = [{"id": i} for i in range(5)]

        await _dest(topic="events").send(records)

        sent = fake_producer.instances[0].sent
        assert [m["topic"] for m in sent] == ["events"] * 5
        assert [m["value"] for m in sent] == [f'{{"id": {i}}}'.encode() for i in range(5)]
        assert all(m["headers"] is None for m in sent)

    async def test_empty_batch_sends_nothing(self, fake_producer):
        await _dest().send([])
        assert fake_producer.instances == []  # no producer opened for nothing

    async def test_non_dict_records_are_json_encoded(self, fake_producer):
        await _dest().send(["text", 7, None, [1, 2]])
        assert [m["value"] for m in fake_producer.instances[0].sent] == [
            b'"text"',
            b"7",
            b"null",
            b"[1, 2]",
        ]

    async def test_unicode_is_utf8_encoded(self, fake_producer):
        await _dest().send([{"name": "Zoë"}])
        value = fake_producer.instances[0].sent[0]["value"]
        assert value.decode("utf-8") == '{"name": "Zo\\u00eb"}'

    async def test_only_string_metadata_becomes_headers(self, fake_producer):
        await _dest().send(
            [{"a": 1}],
            metadata={"execution_id": "e1", "batch_number": 3, "flag": None, "job_id": "j"},
        )
        assert fake_producer.instances[0].sent[0]["headers"] == [
            ("execution_id", b"e1"),
            ("job_id", b"j"),
        ]

    async def test_metadata_with_no_string_values_sends_no_headers(self, fake_producer):
        await _dest().send([{"a": 1}], metadata={"n": 1})
        assert fake_producer.instances[0].sent[0]["headers"] is None

    async def test_non_json_record_fails_before_anything_is_sent(self, fake_producer):
        with pytest.raises(ValueError) as excinfo:
            await _dest().send([{"ok": 1}, {"when": dt.datetime(2026, 1, 1)}])

        assert str(excinfo.value) == (
            "kafka_destination: record 2 of 2 is not JSON serializable: "
            "a datetime value (convert it to a str, number, list or dict)"
        )
        assert isinstance(excinfo.value.__cause__, TypeError)
        assert fake_producer.instances == []  # not even a producer: nothing was written

    async def test_a_refused_message_fails_the_send_naming_it(self, fake_producer):
        fake_producer.fail_on_send = 2
        with pytest.raises(DestinationError) as excinfo:
            await _dest(topic="events").send([{"i": 1}, {"i": 2}, {"i": 3}])

        assert str(excinfo.value) == (
            "Destination 'kafka' error: Failed to send to topic 'events': record 2 of 3: "
            "KafkaError: broker gone"
        )
        assert isinstance(excinfo.value.original_error, KafkaError)
        # One batch: the others were handed over too, and their acks were awaited.
        assert [m["value"] for m in fake_producer.instances[0].sent] == [b'{"i": 1}', b'{"i": 3}']

    async def test_a_message_refused_on_hand_over_stops_the_batch(self, fake_producer):
        dest = _dest(topic="events")
        producer = await dest._connection()
        real_send = producer.send

        async def full_after_one(topic, value, key=None, headers=None):
            if producer.attempts == 1:
                raise KafkaError("buffer full")
            return await real_send(topic, value, key=key, headers=headers)

        producer.send = full_after_one
        with pytest.raises(DestinationError) as excinfo:
            await dest.send([{"i": 1}, {"i": 2}, {"i": 3}])
        assert "record 2 of 3: KafkaError: buffer full" in str(excinfo.value)
        assert [m["value"] for m in producer.sent] == [b'{"i": 1}']  # its ack was awaited

    async def test_the_brokers_reason_is_told_not_the_wait_behind_it(self, fake_producer):
        # A job larger than a batch: the next message times out waiting behind the refused one,
        # and only that timeout was told.
        dest = _dest(topic="events")
        producer = await dest._connection()

        async def refused_then_full(topic, value, key=None, headers=None):
            if value != b'{"i": 1}':
                raise KafkaTimeoutError()
            future = asyncio.get_running_loop().create_future()
            future.set_exception(NotEnoughReplicasError())
            return future

        producer.send = refused_then_full
        with pytest.raises(DestinationError) as excinfo:
            await dest.send([{"i": 1}, {"i": 2}])
        assert "record 1 of 2" in str(excinfo.value)
        assert isinstance(excinfo.value.original_error, NotEnoughReplicasError)
        assert producer.stopped == 1

    async def test_an_unexpected_producer_error_is_a_destination_error(self, fake_producer):
        dest = _dest()
        producer = await dest._connection()

        async def broken(topic, value, key=None, headers=None):
            raise RuntimeError("producer closed")

        producer.send = broken
        with pytest.raises(DestinationError, match="Unexpected error: producer closed"):
            await dest.send([{"i": 1}])

    async def test_messages_go_out_as_one_batch(self, fake_producer):
        """All are handed to the producer before any ack is awaited."""
        dest = _dest()
        producer = await dest._connection()
        acks: List[Any] = []
        real_send = producer.send

        async def held(topic, value, key=None, headers=None):
            await real_send(topic, value, key=key, headers=headers)
            future = asyncio.get_running_loop().create_future()
            acks.append(future)
            if len(acks) == 50:
                all_handed_over.set()
            return future

        all_handed_over = asyncio.Event()
        producer.send = held
        task = asyncio.create_task(dest.send([{"i": i} for i in range(50)]))
        await asyncio.wait_for(all_handed_over.wait(), 30)
        assert len(producer.sent) == 50 and not task.done()  # all queued, none acked yet
        for future in acks:
            future.set_result(None)
        await task

    async def test_send_with_retry_retries_a_kafka_error(self, fake_producer):
        dest = _dest(retry_config=RetryConfig(max_attempts=3, min_wait_seconds=0, multiplier=0))
        producer = await dest._connection()

        async def unavailable(topic, value, key=None, headers=None):
            raise KafkaError("leader not available")

        producer.send = unavailable

        await dest.send_with_retry([{"i": 1}])

        # Attempt 1 failed before sending anything; attempt 2 delivered, on a producer of its own.
        failed, fresh = fake_producer.instances
        assert failed.sent == [] and (failed.stopped, fresh.stopped) == (1, 0)
        assert fresh.sent == [{"topic": "out", "value": b'{"i": 1}', "headers": None}]

    async def test_send_with_retry_gives_up_after_max_attempts(self, fake_producer, monkeypatch):
        dest = _dest(retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0, multiplier=0))
        calls = {"n": 0}

        async def always_fail(self, topic, value, key=None, headers=None):
            calls["n"] += 1
            raise KafkaError("nope")

        monkeypatch.setattr(fake_producer, "send", always_fail)

        with pytest.raises(DestinationError):
            await dest.send_with_retry([{"i": 1}])
        assert calls["n"] == 2


# ---------------------------------------------------------------- close


class TestClose:
    async def test_close_stops_the_producer_once_and_is_idempotent(self, fake_producer):
        dest = _dest()
        await dest.send([{"a": 1}])

        await dest.close()
        await dest.close()

        assert fake_producer.instances[0].stopped == 1
        assert dest._own_pool is None

    async def test_close_without_a_producer_is_a_noop(self):
        await _dest().close()

    async def test_send_after_close_starts_a_fresh_producer(self, fake_producer):
        dest = _dest()
        await dest.send([{"a": 1}])
        await dest.close()
        await dest.send([{"a": 2}])
        assert len(fake_producer.instances) == 2


# ---------------------------------------------------------------- health_check / lag


class FakeLagConsumer:
    partitions: Any = {0, 1}
    end: Dict[TopicPartition, int] = {}
    instances: List["FakeLagConsumer"] = []

    def __init__(self, **kwargs: Any):
        self.kwargs = kwargs
        self.assigned: List[TopicPartition] = []
        self.stopped = False
        self.partition_calls = 0
        FakeLagConsumer.instances.append(self)

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        self.stopped = True

    def partitions_for_topic(self, topic: str) -> Any:
        self.partition_calls += 1
        return FakeLagConsumer.partitions

    def assign(self, tps: List[TopicPartition]) -> None:
        self.assigned = tps

    async def end_offsets(self, tps: List[TopicPartition]) -> Dict[TopicPartition, int]:
        return {tp: FakeLagConsumer.end.get(tp, 0) for tp in tps}


class FakeAdmin:
    committed: Dict[TopicPartition, Any] = {}
    error: Optional[Exception] = None
    closed = False

    def __init__(self, **kwargs: Any):
        self.kwargs = kwargs

    async def start(self) -> None:
        pass

    async def list_consumer_group_offsets(self, group_id: str) -> Dict[TopicPartition, Any]:
        if FakeAdmin.error is not None:
            raise FakeAdmin.error
        return FakeAdmin.committed

    async def close(self) -> None:
        FakeAdmin.closed = True


@pytest.fixture
def fake_lag(monkeypatch):
    FakeLagConsumer.partitions = {0, 1}
    FakeLagConsumer.end = {TopicPartition("out", 0): 100, TopicPartition("out", 1): 50}
    FakeLagConsumer.instances = []
    FakeAdmin.committed = {TopicPartition("out", 0): SimpleNamespace(offset=40)}
    FakeAdmin.error = None
    FakeAdmin.closed = False
    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", FakeLagConsumer)
    monkeypatch.setattr(aiokafka.admin, "AIOKafkaAdminClient", FakeAdmin)


def _lag_dest(threshold: int = 1000, **kwargs: Any) -> KafkaDestination:
    return _dest(
        lag_health_check_enabled=True,
        consumer_group_id="downstream",
        lag_threshold=threshold,
        **kwargs,
    )


class TestHealthCheck:
    async def test_healthy_broker_without_lag_check(self, fake_producer):
        assert await _dest().health_check() is True
        assert fake_producer.instances[0].started

    async def test_unreachable_broker_is_unhealthy(self, fake_producer):
        fake_producer.fail_start = KafkaConnectionError("unreachable")
        assert await _dest().health_check() is False

    @pytest.mark.parametrize("group", [{}, {"consumer_group_id": ""}])
    def test_a_lag_check_without_a_group_is_refused(self, group):
        with pytest.raises(ValueError, match="lag_health_check_enabled=True needs consumer_group"):
            _dest(lag_health_check_enabled=True, **group)

    def test_a_group_whose_lag_is_not_checked_is_told_once(self):
        kafka_mod._warn_lag_not_checked.cache_clear()
        with capture_logs(kafka_mod.logger.name) as logs:
            _dest(consumer_group_id="downstream")
            _dest(consumer_group_id="downstream")  # a destination is built per job
            _lag_dest()
            _dest()
        assert logs == [
            "Kafka destination: the lag of consumer group 'downstream' on topic 'out' is not "
            "checked; set lag_health_check_enabled=True, or leave consumer_group_id out"
        ]

    async def test_consumer_lag_sums_end_minus_committed(self, fake_lag):
        # p0: 100 - 40, p1: 50 - 0 (never committed)
        assert await _lag_dest()._get_consumer_lag("downstream") == 110
        consumer = FakeLagConsumer.instances[0]
        assert consumer.assigned == [TopicPartition("out", 0), TopicPartition("out", 1)]
        assert consumer.kwargs["enable_auto_commit"] is False
        assert consumer.stopped and FakeAdmin.closed

    async def test_lag_check_uses_sasl_connection_kwargs(self, fake_lag):
        await _lag_dest(sasl_username="u", sasl_password="p")._get_consumer_lag("g")
        assert FakeLagConsumer.instances[0].kwargs["sasl_plain_username"] == "u"

    async def test_lag_below_threshold_is_healthy(self, fake_lag):
        assert await _lag_dest(threshold=110).health_check() is True

    async def test_lag_over_threshold_is_unhealthy_and_logged(self, fake_lag):
        with capture_logs(kafka_mod.logger.name) as logs:
            assert await _lag_dest(threshold=109).health_check() is False
        assert "Kafka lag 110 exceeds threshold 109 for group 'downstream'" in logs

    async def test_group_without_commits_counts_the_whole_topic(self, fake_lag):
        FakeAdmin.committed = {}  # Kafka's answer for a group it does not know, too
        assert await _lag_dest()._get_consumer_lag("downstream") == 150
        assert FakeAdmin.closed

    async def test_offsets_that_cannot_be_read_are_not_a_lag(self, fake_lag):
        """The whole topic counted as the lag, and the job failed."""
        FakeAdmin.error = RuntimeError("GroupAuthorizationFailed")
        assert await _lag_dest(threshold=10).health_check() is True
        assert FakeAdmin.closed

    async def test_committed_ahead_of_end_never_goes_negative(self, fake_lag):
        FakeAdmin.committed = {
            TopicPartition("out", 0): SimpleNamespace(offset=500),
            TopicPartition("out", 1): SimpleNamespace(offset=50),
        }
        assert await _lag_dest()._get_consumer_lag("downstream") == 0

    async def test_unknown_topic_waits_once_then_reports_no_lag(self, fake_lag, monkeypatch):
        FakeLagConsumer.partitions = None
        slept: List[float] = []

        async def fake_sleep(seconds: float) -> None:
            slept.append(seconds)

        # The wait is the lag computation's own (core/kafka_lag.py), not the destination's.
        monkeypatch.setattr(kafka_lag_mod.asyncio, "sleep", fake_sleep)

        assert await _lag_dest()._get_consumer_lag("downstream") == 0
        assert slept == [0.5]
        assert FakeLagConsumer.instances[0].partition_calls == 2
        assert FakeLagConsumer.instances[0].stopped

    async def test_broken_lag_check_fails_open(self, fake_lag, monkeypatch):
        dest = _lag_dest(threshold=0)

        async def boom(group: str) -> int:
            raise RuntimeError("metadata timeout")

        monkeypatch.setattr(dest, "_get_consumer_lag", boom)
        with capture_logs(kafka_mod.logger.name) as logs:
            assert await dest.health_check() is True
        assert logs == ["Kafka lag check failed (fail open): metadata timeout"]

    async def test_slow_lag_check_times_out_and_fails_open(self, fake_lag, monkeypatch):
        import asyncio

        dest = _lag_dest(threshold=0, lag_check_timeout=0.01)

        async def hang(group: str) -> int:
            await asyncio.sleep(10)
            return 10**9

        monkeypatch.setattr(dest, "_get_consumer_lag", hang)
        assert await dest.health_check() is True


# ---------------------------------------------------------------- headers


class TestHeaders:
    async def test_static_headers_on_every_message(self, fake_producer):
        await _dest(headers={"source": "reflowfy", "v": "2"}).send([{"a": 1}, {"a": 2}])
        sent = fake_producer.instances[0].sent
        assert [m["headers"] for m in sent] == [[("source", b"reflowfy"), ("v", b"2")]] * 2

    async def test_placeholders_are_filled_from_each_record(self, fake_producer):
        dest = _dest(headers={"tenant": "{tenant}", "route": "t-{tenant}/{id}"})
        await dest.send([{"tenant": "acme", "id": 1}, {"tenant": "zeta", "id": 22}])
        sent = fake_producer.instances[0].sent
        assert sent[0]["headers"] == [("tenant", b"acme"), ("route", b"t-acme/1")]
        assert sent[1]["headers"] == [("tenant", b"zeta"), ("route", b"t-zeta/22")]

    async def test_non_placeholder_braces_are_kept(self, fake_producer):
        await _dest(headers={"j": '{"a": 1}'}).send([{"a": 1}])
        assert fake_producer.instances[0].sent[0]["headers"] == [("j", b'{"a": 1}')]

    async def test_missing_placeholder_field_fails_before_any_send_and_is_not_retried(
        self, fake_producer
    ):
        dest = _dest(
            headers={"tenant": "{tenant}"},
            retry_config=RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0),
        )
        with pytest.raises(ValueError) as excinfo:
            await dest.send_with_retry([{"tenant": "a"}, {"other": "secret-value"}])
        msg = str(excinfo.value)
        assert "header 'tenant'" in msg and "{tenant}" in msg and "record 2 of 2" in msg
        assert "secret-value" not in msg
        assert fake_producer.instances == []  # failed before a producer was opened

    async def test_placeholder_on_non_dict_record_fails(self, fake_producer):
        with pytest.raises(ValueError, match="record 1 of 1"):
            await _dest(headers={"x": "{x}"}).send(["raw"])

    async def test_function_headers_per_record(self, fake_producer):
        def headers(record: Any) -> Dict[str, Any]:
            return {"type": record["type"], "raw": b"\x00\x01", "trace": None}

        await _dest(headers=headers).send([{"type": "a"}, {"type": "b"}])
        sent = fake_producer.instances[0].sent
        assert sent[0]["headers"] == [("type", b"a"), ("raw", b"\x00\x01"), ("trace", None)]
        assert sent[1]["headers"][0] == ("type", b"b")

    async def test_function_returning_none_or_empty_sends_no_headers(self, fake_producer):
        await _dest(headers=lambda r: None if r["i"] else {}).send([{"i": 0}, {"i": 1}])
        assert [m["headers"] for m in fake_producer.instances[0].sent] == [None, None]

    async def test_function_that_raises_fails_naming_the_record(self, fake_producer):
        with pytest.raises(ValueError) as excinfo:
            await _dest(headers=lambda r: {"k": r["missing"]}).send([{"a": 1}, {"b": 2}])
        assert "headers function failed on record 1 of 2: KeyError" in str(excinfo.value)
        assert isinstance(excinfo.value.__cause__, KeyError)
        assert fake_producer.instances == []

    @pytest.mark.parametrize(
        "produced, match",
        [
            (["k", "v"], "returned list for record 1 of 1"),
            ({1: "v"}, "header names must be str"),
            ({"n": 5}, "header 'n' on record 1 of 1 is int"),
        ],
    )
    async def test_function_bad_result_fails(self, fake_producer, produced, match):
        with pytest.raises(ValueError, match=match):
            await _dest(headers=lambda r: produced).send([{"a": 1}])

    async def test_user_headers_replace_metadata_headers_of_the_same_name(self, fake_producer):
        await _dest(headers={"job_id": "mine", "x": "1"}).send(
            [{"a": 1}], metadata={"execution_id": "e1", "job_id": "j"}
        )
        assert fake_producer.instances[0].sent[0]["headers"] == [
            ("execution_id", b"e1"),
            ("job_id", b"mine"),
            ("x", b"1"),
        ]

    async def test_headers_on_every_message_of_a_batch(self, fake_producer):
        records = [{"i": i} for i in range(20)]
        await _dest(headers={"i": "{i}"}).send(records)
        sent = fake_producer.instances[0].sent
        assert [m["headers"] for m in sent] == [[("i", str(i).encode())] for i in range(20)]

    async def test_dotted_placeholders_reach_nested_fields(self, fake_producer):
        await _dest(headers={"region": "{data.region}"}).send([{"data": {"region": "eu"}}])
        assert fake_producer.instances[0].sent[0]["headers"] == [("region", b"eu")]

    def test_static_headers_are_config_but_not_identity(self):
        dest = _dest(headers={"a": "b"})
        assert dest.config["headers"] == {"a": "b"}
        assert "headers" not in dest.identity_config()
        assert dest.identity_config() == _dest().identity_config()

    def test_no_headers_leaves_config_unchanged(self):
        assert "headers" not in _dest().config

    def test_function_is_kept_out_of_config(self):
        dest = _dest(headers=lambda r: {})
        assert "headers" not in dest.config

    async def test_headers_are_not_forwarded_to_the_producer(self, fake_producer):
        await _dest(headers={"a": "b"}).send([{"a": 1}])
        assert "headers" not in fake_producer.instances[0].kwargs

    @pytest.mark.parametrize(
        "headers, match",
        [
            ([("a", "b")], "got list"),
            ({"a": b"bytes"}, "static headers must map str to str"),
            ({1: "x"}, "static headers must map str to str"),
        ],
    )
    def test_bad_headers_rejected_at_construction(self, headers, match):
        with pytest.raises(TypeError, match=match):
            _dest(headers=headers)


class TestProducerThatCannotStart:
    async def test_it_is_stopped_and_the_start_error_raised(self) -> None:
        stopped: List[str] = []

        class Refused:
            async def start(self) -> None:
                raise KafkaConnectionError("broker down")

            async def stop(self) -> None:
                stopped.append("stop")
                raise RuntimeError("stop failed too")  # the start's error still wins

        with pytest.raises(KafkaConnectionError, match="broker down"):
            await kafka_mod._started(cast(Any, Refused()))

        assert stopped == ["stop"]


class TestProducerStartIsRetried:
    async def test_send_with_retry_retries_a_broker_down_at_start(self, fake_producer, monkeypatch):
        attempts = {"n": 0}

        async def flaky_start(self: FakeProducer) -> None:
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise KafkaConnectionError("down")
            self.started = True

        monkeypatch.setattr(FakeProducer, "start", flaky_start)
        dest = _dest(retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0))

        await dest.send_with_retry([{"a": 1}])

        assert attempts["n"] == 2
        assert sum(len(p.sent) for p in fake_producer.instances) == 1


class TestRetryResumes:
    """A retry sends only the messages the failed attempt did not get acknowledged."""

    async def test_a_retry_does_not_resend_acknowledged_messages(self, fake_producer):
        fake_producer.fail_on_send = 3
        dest = _dest(retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0))
        records = [{"n": n} for n in range(5)]

        from types import SimpleNamespace
        from reflowfy.core.delivery import delivery_scope

        acknowledged = []

        def observe(record, name, params):
            acknowledged.append(record["n"])

        async with delivery_scope(None, None, SimpleNamespace(on_record_sent=observe)):
            await dest.send_with_retry(records)
        assert sorted(acknowledged) == list(range(5))

        # The failed ack evicts the producer: the retry sends through a new one.
        sent = [json.loads(m["value"])["n"] for p in fake_producer.instances for m in p.sent]
        assert sorted(sent) == [0, 1, 2, 3, 4]
        assert len(sent) == 5

    async def test_a_plain_send_outside_a_retry_sends_everything(self, fake_producer):
        dest = _dest()
        await dest.send([{"n": 1}, {"n": 2}])
        await dest.send([{"n": 1}, {"n": 2}])
        assert sum(len(p.sent) for p in fake_producer.instances) == 4


class TestSettingsCheckedWhenBuilt:
    """A wrong retry_config or codec used to fail only at the first send."""

    def test_a_retry_config_that_is_not_one_is_refused(self) -> None:
        bad: Any = 3
        with pytest.raises(
            TypeError, match=r"KafkaDestination: retry_config must be a RetryConfig"
        ):
            kafka_destination(bootstrap_servers="k:9092", topic="t", retry_config=bad)

    def test_the_api_destination_checks_it_too(self) -> None:
        from reflowfy.destinations.api import api_destination

        bad: Any = {"max_attempts": 2}
        with pytest.raises(TypeError, match=r"ApiDestination: retry_config .* got dict"):
            api_destination(url="https://sink.test/in", body={}, retry_config=bad)

    def test_an_unknown_compression_type_is_refused(self) -> None:
        with pytest.raises(
            ValueError, match=r"one of gzip, snappy, lz4, zstd or None, got 'brotli'"
        ):
            kafka_destination(bootstrap_servers="k:9092", topic="t", compression_type="brotli")

    @pytest.mark.parametrize("codec", ["gzip", "snappy", "lz4", "zstd", None])
    def test_the_known_codecs_and_none_are_taken(self, codec: Any) -> None:
        dest = kafka_destination(
            bootstrap_servers="k:9092", topic="t", compression_type=codec, retry_config=None
        )
        assert dest.config["compression_type"] == codec
