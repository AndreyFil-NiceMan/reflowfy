"""IBMMQDestination on a fake ``ibmmq``: units of work, errors, properties, connections.

The fake keeps a queue manager's state: what was put is on the queue only once committed.
The real client and a real queue manager are in tests/e2e/destinations/test_ibm_mq_destination.py.
"""

import asyncio
import importlib
import json
import logging
import os
import threading
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple

import pytest
from opentelemetry import trace
from opentelemetry.trace import NonRecordingSpan, SpanContext, TraceFlags

import reflowfy
import reflowfy.destinations.ibm_mq as ibm_mq
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.delivery import delivery_scope
from reflowfy.core.secrets import secret
from reflowfy.destinations.base import RetryConfig
from reflowfy.destinations.ibm_mq import IBMMQDestination, ibm_mq_destination
from reflowfy.destinations.pool import loop_pool_scope
from reflowfy.execution.content_dedup import destination_identity

NO_WAIT = RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0)


class MQError(Exception):
    pass


class MQMIError(MQError):
    def __init__(self, comp: int, reason: int):
        super().__init__(comp, reason)
        self.comp, self.reason = comp, reason

    def error_as_string(self) -> str:
        return f"FAILED: MQRC_{self.reason}"


class Struct(SimpleNamespace):
    """An MQI structure: any field can be set."""


CMQC = SimpleNamespace(
    MQCNO_CLIENT_BINDING=1,
    MQCNO_HANDLE_SHARE_BLOCK=2,
    MQCNO_RECONNECT_DISABLED=4,
    MQOO_OUTPUT=16,
    MQOO_FAIL_IF_QUIESCING=32,
    MQFMT_STRING=b"MQSTR   ",
    MQPER_PERSISTENT=1,
    MQPER_NOT_PERSISTENT=0,
    MQPMO_SYNCPOINT=1,
    MQPMO_NEW_MSG_ID=2,
    MQPMO_ASYNC_RESPONSE=4,
    MQPMO_FAIL_IF_QUIESCING=8,
    MQPMO_VERSION_3=3,
    MQSTAT_TYPE_ASYNC_ERROR=0,
    MQCC_FAILED=2,
)


class FakeMQ:
    """The ``ibmmq`` module and the queue manager behind it."""

    CMQC = CMQC
    CMQXC = SimpleNamespace(MQCHT_CLNTCONN=6, MQXPT_TCP=2)
    Error = MQError
    MQMIError = MQMIError
    CD = CNO = SCO = MD = PMO = SMPO = Struct

    def __init__(self) -> None:
        self.queue: List[Dict[str, Any]] = []  # committed messages
        self.connections: List[Any] = []
        self.commits: List[int] = []
        self.connect_errors: List[Exception] = []
        self.open_errors: List[Exception] = []
        self.put_errors: List[BaseException] = []
        self.stat_reasons: List[int] = []  # what each unit's asynchronous puts answer
        self.commit_errors: List[Exception] = []
        self.spans: List[Any] = []
        self.open_queues = 0
        fake = self

        class QueueManager:
            def __init__(self, name: Optional[str]) -> None:
                assert name is None  # connected with options, not on construction
                self.uncommitted: List[Dict[str, Any]] = []
                self.disconnected = 0

            def connect_with_options(self, name: str, **arguments: Any) -> None:
                if fake.connect_errors:
                    raise fake.connect_errors.pop(0)
                self.name, self.arguments = name, arguments
                fake.connections.append(self)

            def stat(self, kind: int) -> Any:
                reason = fake.stat_reasons.pop(0) if fake.stat_reasons else 0
                return Struct(CompCode=2 if reason else 0, Reason=reason)

            def commit(self) -> None:
                if fake.commit_errors:
                    raise fake.commit_errors.pop(0)
                fake.commits.append(len(self.uncommitted))
                fake.queue += self.uncommitted
                self.uncommitted = []

            def backout(self) -> None:
                self.uncommitted = []

            def disconnect(self) -> None:
                self.disconnected += 1
                self.commit()  # MQDISC commits what is left

        class Queue:
            def __init__(self, manager: QueueManager, name: str, options: int) -> None:
                if fake.open_errors:
                    raise fake.open_errors.pop(0)
                self.manager, self.name = manager, name
                fake.open_queues += 1

            def close(self) -> None:
                fake.open_queues -= 1

            def put(self, body: bytes, md: Any, pmo: Any) -> None:
                if fake.put_errors:
                    raise fake.put_errors.pop(0)
                fake.spans.append(trace.get_current_span())
                handle = getattr(pmo, "OriginalMsgHandle", None)
                self.manager.uncommitted.append(
                    {
                        "queue": self.name,
                        "body": json.loads(body),
                        "properties": dict(handle) if handle is not None else {},
                        "persistence": md.Persistence,
                        "ccsid": md.CodedCharSetId,
                    }
                )

        class MessageHandle:
            def __init__(self, manager: QueueManager) -> None:
                self.msg_handle: Dict[str, str] = {}
                self.properties = SimpleNamespace(set=self._set)

            def _set(self, name: str, value: str, smpo: Any) -> None:
                # The value's bytes are UTF-8, read in the character set the caller names.
                charset = "utf-8" if smpo.ValueCCSID == 1208 else "latin-1"
                self.msg_handle[name] = value.encode().decode(charset)

            def dlt(self) -> None:
                self.msg_handle = {}

        self.QueueManager, self.Queue, self.MessageHandle = QueueManager, Queue, MessageHandle


@pytest.fixture
def mq(monkeypatch: pytest.MonkeyPatch) -> FakeMQ:
    fake = FakeMQ()
    monkeypatch.setenv("MQTCPTIMEOUT", "10")
    monkeypatch.setattr(ibm_mq, "_load_client", lambda: fake)
    return fake


def destination(**overrides: Any) -> IBMMQDestination:
    settings: Dict[str, Any] = {
        "queue_manager": "QM1",
        "conn_name": "mq(1414)",
        "channel": "APP.SVRCONN",
        "queue": "ORDERS.IN",
        "retry_config": NO_WAIT,
    }
    return ibm_mq_destination(**{**settings, **overrides})


def records(count: int) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(count)]


def sent_ids(mq: FakeMQ) -> List[int]:
    return [m["body"]["id"] for m in mq.queue]


async def until(true: Callable[[], bool]) -> None:
    for _ in range(10_000):
        if true():
            return
        await asyncio.sleep(0.001)
    raise AssertionError("did not happen")


def hold_puts(mq: FakeMQ) -> Tuple[threading.Event, threading.Event]:
    """Puts say that they began, then wait to go on."""
    putting, go_on = threading.Event(), threading.Event()
    original = mq.Queue.put

    def held(self: Any, *args: Any) -> None:
        putting.set()
        go_on.wait(30)
        original(self, *args)

    mq.Queue.put = held
    return putting, go_on


class TestSettings:
    def test_it_is_exported(self) -> None:
        assert reflowfy.ibm_mq_destination is ibm_mq_destination

    @pytest.mark.parametrize(
        ("given", "used"),
        [
            ("mq(1414)", "mq(1414)"),
            ("mq", "mq"),
            ("a(1414), b(1415)", "a(1414),b(1415)"),
            (["a(1414)", "b(1415)"], "a(1414),b(1415)"),
            ("::1(1414)", "::1(1414)"),
            ("q" * 264, "q" * 264),  # the longest MQ takes
        ],
    )
    def test_conn_name(self, given: Any, used: str) -> None:
        assert destination(conn_name=given).config["conn_name"] == used

    @pytest.mark.parametrize(
        ("wrong", "message"),
        [
            ({"conn_name": "mq:1414"}, r"conn_name 'mq:1414' is not 'host\(port\)'"),
            ({"conn_name": ""}, "conn_name ''"),
            ({"conn_name": []}, "conn_name is empty"),
            ({"conn_name": None}, "conn_name must be a str or a list of str"),
            ({"conn_name": [None]}, "conn_name must be a str or a list of str"),
            ({"queue": "ORDERS IN"}, "not a valid queue name"),
            ({"queue": None}, "queue must be str, got NoneType"),
            ({"channel": None}, "channel must be str, got NoneType"),
            ({"channel": ""}, "channel '' is not a valid channel name"),
            ({"channel": "C" * 21}, "not a valid channel name"),
            ({"username": 5, "password": "x"}, "username must be str, got int"),
            ({"queue": "Q" * 49}, "not a valid queue name"),
            ({"username": "app"}, "username and password together"),
            ({"cipher_spec": "ANY_TLS12"}, "cipher_spec and key_repository together"),
            ({"properties": {"order-id": "{id}"}}, "property name 'order-id' is not one MQ takes"),
            ({"properties": {"é": "x"}}, "property name 'é' is not one MQ takes"),
            ({"username": "app", "password": "pässword"}, "password has a character that is not"),
            ({"queue_manager": "QMÉ"}, "queue_manager has a character that is not ASCII"),
            (
                {"conn_name": "mq\x00x(1414)"},
                "conn_name has a character that is not ASCII, or a NUL",
            ),
            ({"conn_name": "mqé(1414)"}, "conn_name has a character that is not ASCII"),
            (
                {"conn_name": [f"{n}{'q' * 80}.example.com(1414)" for n in range(3)]},
                "conn_name has 299 characters; MQ takes at most 264",
            ),
            ({"conn_name": "q" * 265}, "conn_name has 265 characters; MQ takes at most 264"),
            ({"queue_manager": "Q" * 49}, "queue_manager has 49 characters; MQ takes at most 48"),
            ({"cipher_spec": "C" * 33}, "cipher_spec has 33 characters; MQ takes at most 32"),
            ({"key_repository": "k" * 257}, "key_repository has 257 characters; MQ takes at"),
            ({"certificate_label": "l" * 65}, "certificate_label has 65 characters; MQ takes"),
            ({"properties": {"id": 7}}, "property 'id' is int"),
            ({"properties": "tenant"}, "must be a mapping of name to str, got str"),
        ],
    )
    def test_a_wrong_setting_fails_when_the_destination_is_built(
        self, wrong: Dict[str, Any], message: str
    ) -> None:
        with pytest.raises(ValueError, match=message) as refused:
            destination(**wrong)
        assert "pässword" not in str(refused.value)

    def test_identity_is_where_records_go_not_how(self) -> None:
        plain = destination(username="app", password="a")
        tuned = destination(
            username="app",
            password="rotated",
            channel="OTHER.SVRCONN",
            persistent=False,
            properties={"t": "{id}"},
        )
        assert destination_identity(plain) == destination_identity(tuned)
        for other in ({"queue": "B"}, {"queue_manager": "QM2"}, {"username": "other"}):
            moved = destination(**{"username": "app", "password": "a", **other})
            assert destination_identity(plain) != destination_identity(moved)

    def test_the_password_is_in_no_repr_and_no_span(self) -> None:
        d = destination(username="app", password="hunter2")
        assert "hunter2" not in repr(d)
        assert d.span_target() == {"queue": "ORDERS.IN", "queue_manager": "QM1"}


class TestSend:
    async def test_one_persistent_json_message_per_record_in_order(self, mq: FakeMQ) -> None:
        d = destination()
        await d.send([{"id": 1, "name": "é"}, {"id": 2}], {"execution_id": "e1"})
        await d.close()
        assert [m["body"] for m in mq.queue] == [{"id": 1, "name": "é"}, {"id": 2}]
        assert mq.queue[0] == {
            "queue": "ORDERS.IN",
            "body": {"id": 1, "name": "é"},
            "properties": {},  # the metadata is not sent
            "persistence": 1,
            "ccsid": 1208,
        }
        assert mq.connections[0].disconnected == 1

    async def test_no_records_open_no_connection(self, mq: FakeMQ) -> None:
        d = destination()
        await d.send([])
        await d.close()
        assert mq.connections == []

    async def test_value_field_and_not_persistent(self, mq: FakeMQ) -> None:
        d = destination(value_field="data", persistent=False)
        await d.send([{"data": {"id": 1}}, {"id": 2}, "text"])
        assert [m["body"] for m in mq.queue] == [{"id": 1}, {"id": 2}, "text"]
        assert {m["persistence"] for m in mq.queue} == {0}

    async def test_the_connection_carries_the_settings(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("MQ_PW", "pw")
        await destination(
            username="app",
            password=secret("MQ_PW"),
            cipher_spec="ANY_TLS12_OR_HIGHER",
            key_repository="/keys/trust.p12",
            key_repository_password="kp",
            certificate_label="app",
        ).send(records(1))
        given = mq.connections[0]
        assert given.name == "QM1"
        assert (given.arguments["user"], given.arguments["password"]) == ("app", "pw")
        assert given.arguments["cd"].ConnectionName == b"mq(1414)"
        assert given.arguments["cd"].ChannelName == b"APP.SVRCONN"
        assert given.arguments["cd"].SSLCipherSpec == b"ANY_TLS12_OR_HIGHER"
        assert vars(given.arguments["sco"]) == {
            "KeyRepository": b"/keys/trust.p12",
            "KeyRepoPassword": "kp",
            "CertificateLabel": b"app",
        }

    async def test_optional_tls_settings_are_left_out(self, mq: FakeMQ) -> None:
        await destination(cipher_spec="X", key_repository="/k.p12").send(records(1))
        assert vars(mq.connections[0].arguments["sco"]) == {"KeyRepository": b"/k.p12"}
        assert "user" not in mq.connections[0].arguments

    async def test_records_are_committed_in_units(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "UNIT_MESSAGES", 4)
        logged: List[Any] = []
        monkeypatch.setattr(ibm_mq.logger, "debug", lambda *a, extra: logged.append(extra))
        await destination().send(records(10))
        assert logged == [{"event": "ibm_mq_sent", "messages": 10, "units": 3}]
        assert mq.commits == [4, 4, 2]
        assert sent_ids(mq) == list(range(10))

    async def test_a_unit_ends_at_its_size_too(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "UNIT_BYTES", 25)
        big = [{"id": 1}, {"id": 2}, {"id": 3}, {"id": 4, "x": "y" * 50}, {"id": 5}]
        await destination().send(big)
        assert mq.commits == [2, 1, 1, 1]  # a message over the size is a unit of its own

    def test_nothing_left_to_send_is_no_unit(self) -> None:
        assert list(ibm_mq._units([], [])) == []

    async def test_the_current_span_is_not_the_librarys_to_add(self, mq: FakeMQ) -> None:
        span = NonRecordingSpan(SpanContext(1, 2, False, TraceFlags(1)))
        with trace.use_span(span):
            await destination().send(records(1))
            assert trace.get_current_span() is span
        assert mq.spans == [trace.INVALID_SPAN]


class TestProperties:
    async def test_a_template_is_filled_from_each_record(self, mq: FakeMQ) -> None:
        d = destination(properties={"source": "reflowfy", "tenant": "{data.tenant}"})
        await d.send([{"id": 1, "data": {"tenant": 7}}, {"id": 2, "data": {"tenant": "b"}}])
        assert [m["properties"] for m in mq.queue] == [
            {"source": "reflowfy", "tenant": "7"},
            {"source": "reflowfy", "tenant": "b"},
        ]

    async def test_a_function_chooses_them(self, mq: FakeMQ) -> None:
        chosen: Dict[int, Any] = {0: {"kind": "é", "none": None}, 1: None}
        await destination(properties=lambda r: chosen[r["id"]]).send(records(2))
        assert [m["properties"] for m in mq.queue] == [{"kind": "é"}, {}]

    @pytest.mark.parametrize(
        ("properties", "message"),
        [
            ({"t": "{tenant}"}, r"property 't' placeholder \{tenant\} .* record 2 of 2"),
            (lambda r: {"t": r["tenant"]}, "function failed on record 2 of 2: KeyError"),
            (lambda r: {"t": r.get("tenant", 5)}, "'t' on record 2 of 2 is int"),
            (lambda r: r.get("tenant") and {} or [1], "on record 1 of 2 must be a mapping"),
            (
                lambda r: {"t": r.get("tenant", "a\x00b")},
                "'t' on record 2 of 2 has a NUL character",
            ),
            (
                lambda r: {"t": r.get("tenant", "\ud800")},
                "'t' on record 2 of 2 is not valid Unicode",
            ),
        ],
    )
    async def test_a_bad_record_fails_before_anything_is_sent(
        self, mq: FakeMQ, properties: Any, message: str
    ) -> None:
        batch = [{"id": 1, "tenant": "a"}, {"id": 2}]
        with pytest.raises(ValueError, match=message):
            await destination(properties=properties).send(batch)
        with pytest.raises(ValueError, match=message):  # what --dry-run calls
            destination(properties=properties).check_messages(batch)
        assert mq.connections == []

    async def test_a_record_json_cannot_hold_is_named(self, mq: FakeMQ) -> None:
        with pytest.raises(ValueError, match="record 2 of 2 is not JSON serializable: a set"):
            await destination().send([{"id": 1}, {"id": {2}}])
        assert mq.connections == []


class TestErrors:
    async def test_a_retry_sends_only_the_units_not_committed(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "UNIT_MESSAGES", 4)
        mq.stat_reasons = [0, 2053]  # the second unit finds the queue full
        d = destination()
        await d.send_with_retry(records(10))
        await d.close()
        assert sent_ids(mq) == list(range(10))
        assert len(mq.connections) == 2  # the one that failed is replaced

    async def test_the_error_names_the_records_and_the_reason(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "UNIT_MESSAGES", 4)
        mq.stat_reasons = [0, 2053]
        with pytest.raises(DestinationError) as failed:
            await destination().send(records(10))
        assert not isinstance(failed.value, PermanentDestinationError)
        assert failed.value.reason == (
            "Failed to send to queue 'ORDERS.IN': records 5-8 of 10 not written: MQRC_2053 (2053)"
        )
        assert sent_ids(mq) == [0, 1, 2, 3]

    async def test_a_message_too_big_is_not_retried_and_named(self, mq: FakeMQ) -> None:
        mq.put_errors = [MQMIError(2, 2030)]
        with pytest.raises(PermanentDestinationError) as failed:
            await destination().send_with_retry([{"id": 1}, {"id": 2, "x": "yyyy"}])
        assert "(the largest is record 2, 22 bytes): MQRC_2030 (2030)" in str(failed.value)
        assert len(mq.connections) == 1

    async def test_one_record_is_named_by_itself(self, mq: FakeMQ) -> None:
        mq.put_errors = [MQMIError(2, 2030)]
        with pytest.raises(PermanentDestinationError, match="': record 1 of 1 not written: MQRC"):
            await destination().send(records(1))

    async def test_a_failed_unit_leaves_nothing_even_when_disconnecting(self, mq: FakeMQ) -> None:
        # MQDISC commits: without the backout the first record would stay on the queue.
        mq.put_errors = []
        d = destination()
        original = mq.Queue.put
        calls: List[int] = []

        def second_fails(self: Any, *args: Any) -> None:
            calls.append(1)
            if len(calls) == 2:
                raise MQMIError(2, 2009)
            original(self, *args)

        mq.Queue.put = second_fails
        with pytest.raises(DestinationError, match="2009"):
            await d.send(records(3))
        await d.close()
        assert mq.connections[0].disconnected == 1
        assert mq.queue == []

    async def test_an_error_that_is_not_mqs_is_retried(self, mq: FakeMQ) -> None:
        # A UnicodeEncodeError has a "reason" too, which is no MQ reason code.
        for error in (RuntimeError("odd"), UnicodeEncodeError("ascii", "x", 0, 1, "odd")):
            mq.commit_errors = [error]
            with pytest.raises(DestinationError, match=f"not written: {type(error).__name__}: "):
                await destination().send(records(1))

    async def test_connection_errors(self, mq: FakeMQ) -> None:
        mq.connect_errors = [MQMIError(2, 2538), MQMIError(2, 2035)]
        with pytest.raises(PermanentDestinationError, match="'QM1': MQRC_2035"):
            await destination().send_with_retry(records(1))  # 2538 is retried, 2035 is not
        assert mq.connect_errors == []

    async def test_a_server_that_never_answers_costs_other_jobs_nothing(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "CONNECT_TIMEOUT_SECONDS", 0.01)
        answer = threading.Event()
        monkeypatch.setattr(ibm_mq, "_load_client", lambda: answer.wait(30) and mq)
        try:
            # More than asyncio's shared pool has threads (cpu + 4, at most 32).
            for _ in range(40):
                with pytest.raises(DestinationError, match="no answer within 0.02s"):
                    await destination(conn_name="a(1414),b(1414)").send(records(1))
            assert await asyncio.wait_for(asyncio.to_thread(lambda: "free"), 5) == "free"
        finally:
            answer.set()
        await until(lambda: [c.disconnected for c in mq.connections] == [1] * 40)

    async def test_a_send_stopped_before_its_commit_writes_nothing(self, mq: FakeMQ) -> None:
        # Its records would be sent again: nobody is told they were written.
        async with loop_pool_scope() as pool:
            d = destination()
            putting, go_on = hold_puts(mq)
            sending = asyncio.create_task(d.send(records(3)))
            await until(putting.is_set)
            waiting = asyncio.create_task(destination().send([{"id": 9}]))
            (entry,) = pool._entries.values()
            await until(lambda: entry.item._calls.qsize() == 1)
            sending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sending
            waiting.cancel()  # stopped before its turn on the connection: never run
            with pytest.raises(asyncio.CancelledError):
                await waiting
            go_on.set()
            await d.close()
            await destination().send([{"id": 7}])  # on a new connection
            assert sent_ids(mq) == [7]
            assert len(mq.connections) == 2

    async def test_closing_does_not_wait_for_a_call_that_hangs(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "CLOSE_TIMEOUT_SECONDS", 0.05)
        putting, go_on = hold_puts(mq)
        sending = asyncio.create_task(destination().send(records(1)))
        await until(putting.is_set)
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(sending, 5)
        assert mq.connections[0].disconnected == 0
        go_on.set()
        await until(lambda: mq.connections[0].disconnected == 1)
        assert mq.queue == []

    async def test_a_job_stopped_while_connecting_leaves_no_connection(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        loading, go_on = threading.Event(), threading.Event()
        monkeypatch.setattr(ibm_mq, "_load_client", lambda: (loading.set(), go_on.wait(30)) and mq)
        sending = asyncio.create_task(destination().send(records(1)))
        await until(loading.is_set)
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sending
        go_on.set()
        await until(lambda: [c.disconnected for c in mq.connections] == [1])

    async def test_written_records_are_reported_by_unit(
        self, mq: FakeMQ, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(ibm_mq, "UNIT_MESSAGES", 2)
        mq.stat_reasons = [0, 2053]
        seen: List[int] = []
        pipeline = SimpleNamespace(on_record_sent=lambda r, d, p: seen.append(r["id"]))
        async with delivery_scope(None, None, pipeline):
            with pytest.raises(DestinationError):
                await destination().send(records(4))
        assert seen == [0, 1]


class TestConnections:
    async def test_one_connection_for_the_queues_of_a_manager(self, mq: FakeMQ) -> None:
        async with loop_pool_scope():
            for queue in ("A", "B", "A"):
                d = destination(queue=queue)
                assert await d.health_check()
                await d.send(records(1))
                await d.close()
            await destination(username="other", password="x").send(records(1))
            assert len(mq.connections) == 2
            assert [c.disconnected for c in mq.connections] == [0, 0]
            assert mq.open_queues == 0  # a connection may hold only so many
        assert [c.disconnected for c in mq.connections] == [1, 1]

    async def test_a_pooled_connection_that_failed_is_replaced(self, mq: FakeMQ) -> None:
        async with loop_pool_scope():
            d = destination()
            await d.send(records(1))
            mq.put_errors = [MQMIError(2, 2009)]
            await d.send_with_retry(records(1))
            await d.close()
            assert [c.disconnected for c in mq.connections] == [1, 0]
        assert sent_ids(mq) == [0, 0]


class TestHealth:
    async def test_a_connection_the_server_closed_is_not_unhealthy(self, mq: FakeMQ) -> None:
        d = destination()
        assert await d.health_check()
        mq.open_errors = [MQMIError(2, 2009)]  # it restarted since
        assert await d.health_check()
        assert len(mq.connections) == 2

    async def test_a_dead_server_and_a_refusal_are_asked_once(self, mq: FakeMQ) -> None:
        # Twice would double the wait of a connect, and the failed logins of an account.
        mq.connect_errors = [MQMIError(2, 2538), MQMIError(2, 2035)]
        assert not await destination().health_check()
        assert len(mq.connect_errors) == 1
        d = destination()
        mq.connect_errors = []
        assert await d.health_check()
        mq.open_errors = [MQMIError(2, 2035), MQMIError(2, 2035)]
        assert not await d.health_check()
        assert len(mq.open_errors) == 1

    async def test_a_check_that_is_stopped_leaves_its_connection_to_no_one(
        self, mq: FakeMQ
    ) -> None:
        checking, go_on = threading.Event(), threading.Event()
        original = mq.Queue.close

        def held(self: Any) -> None:
            checking.set()
            go_on.wait(30)
            original(self)

        mq.Queue.close = held
        async with loop_pool_scope():
            d = destination()
            check = asyncio.create_task(d.health_check())
            await until(checking.is_set)
            check.cancel()
            with pytest.raises(asyncio.CancelledError):
                await check
            mq.Queue.close = original
            await destination().send(records(1))  # does not wait for the call that hangs
            go_on.set()
            await d.close()
        assert sent_ids(mq) == [0]
        assert [c.disconnected for c in mq.connections] == [1, 1]

    async def test_unhealthy(self, mq: FakeMQ, caplog: pytest.LogCaptureFixture) -> None:
        mq.open_errors = [MQMIError(2, 2085)]
        target = logging.getLogger("reflowfy")
        target.addHandler(caplog.handler)
        try:
            assert not await destination().health_check()
        finally:
            target.removeHandler(caplog.handler)
        assert "Could not open queue 'ORDERS.IN': MQRC_2085 (2085)" in caplog.text


class TestLoadingTheClient:
    async def test_a_send_without_it_is_not_retried(self, monkeypatch: pytest.MonkeyPatch) -> None:
        tried: List[str] = []

        def missing(name: str) -> Any:
            tried.append(name)
            raise ImportError("libmqm_r.so: cannot open shared object file")

        monkeypatch.setattr(importlib, "import_module", missing)
        monkeypatch.setenv("MQTCPTIMEOUT", "x")
        monkeypatch.setenv("MQRCVBLKTO", "x")

        with pytest.raises(PermanentDestinationError, match="libmqm_r.so.*reflowfy\\[ibmmq\\]"):
            await destination().send_with_retry(records(1))
        assert tried == ["ibmmq"]

    def test_without_it_the_error_says_what_to_install(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def missing(name: str) -> Any:
            raise ImportError("libmqm_r.so: cannot open shared object file")

        monkeypatch.setenv("MQTCPTIMEOUT", "3")
        monkeypatch.setenv("MQRCVBLKTO", "4")
        monkeypatch.setattr(importlib, "import_module", missing)
        with pytest.raises(PermanentDestinationError) as failed:
            ibm_mq._load_client()
        for part in ("libmqm_r.so", "reflowfy[ibmmq]", "redistributable", "LD_LIBRARY_PATH"):
            assert part in str(failed.value)
        assert os.environ["MQTCPTIMEOUT"] == "3"  # the user's own wins
        assert os.environ["MQRCVBLKTO"] == "4"

    @pytest.mark.parametrize(
        ("writable", "own", "expected"),
        [(True, None, None), (False, None, "made"), (False, "/data", "/data")],
    )
    def test_a_home_it_cannot_write_gets_another_folder(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Any,
        writable: bool,
        own: Optional[str],
        expected: Optional[str],
    ) -> None:
        monkeypatch.setenv("MQTCPTIMEOUT", "x")
        monkeypatch.setenv("MQRCVBLKTO", "x")
        monkeypatch.setenv("MQ_OVERRIDE_DATA_PATH", own or "")
        if own is None:
            monkeypatch.delenv("MQ_OVERRIDE_DATA_PATH")
        monkeypatch.setattr(os, "access", lambda path, mode: writable)
        monkeypatch.setattr(ibm_mq.tempfile, "mkdtemp", lambda prefix: "made")
        monkeypatch.setattr(importlib, "import_module", lambda name: "client")
        monkeypatch.delenv("MQTCPTIMEOUT")
        monkeypatch.delenv("MQRCVBLKTO")
        assert ibm_mq._load_client() == "client"
        assert (os.environ["MQTCPTIMEOUT"], os.environ["MQRCVBLKTO"]) == ("10", "10")
        assert os.environ.get("MQ_OVERRIDE_DATA_PATH") == expected
