"""What a destination does when a send goes wrong, against a raw local HTTP server.

``api_destination``: no cookies, the status decides, a total deadline, one TLS context, a
retry budget per request, everything built (off the event loop) before the first send.
``kafka_destination``: message sizes checked before the first send, a None key is no key.
"""

import asyncio
import collections
import json
import logging
import sys
import threading
from decimal import Decimal
from pathlib import Path
from typing import Any, Awaitable, Callable, Counter, Dict, List, Optional, cast

import aiokafka
import httpx
import pytest
from aiokafka.record.legacy_records import LegacyRecordBatchBuilder

import reflowfy.core.async_utils as async_utils
import reflowfy.destinations.api as api_mod
from reflowfy import RetryConfig, api_destination, kafka_destination
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.record_rate import record_rate_scope
from reflowfy.core.record_templates import TemplateError
from reflowfy.core.retry import count_retries
from reflowfy.destinations.base import RequestBudget
from reflowfy.destinations.api import ApiDestination
from reflowfy.destinations.pool import loop_pool, loop_pool_scope

NO_WAIT = RetryConfig(min_wait_seconds=0, max_wait_seconds=0)
ONCE = RetryConfig(max_attempts=1)

Answer = Callable[["Server", "Req", asyncio.StreamWriter], Awaitable[None]]


class Req:
    def __init__(self, method: str, path: str, headers: Dict[str, str], body: bytes) -> None:
        self.method, self.path, self.headers, self.body = method, path, headers, body

    @property
    def id(self) -> Any:
        return json.loads(self.body)["id"]


class Server:
    """A raw HTTP/1.1 server: ``answer`` writes the bytes, so it can write bad ones."""

    def __init__(self, answer: Answer) -> None:
        self.answer = answer
        self.requests: List[Req] = []
        self._tasks: "set[asyncio.Task[Any]]" = set()

    async def __aenter__(self) -> "Server":
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        return self

    async def __aexit__(self, *_: Any) -> None:
        self._server.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        try:
            while line := await reader.readline():
                method, path, _ = line.decode().split(" ", 2)
                headers: Dict[str, str] = {}
                while (raw := await reader.readline()) != b"\r\n":
                    name, _, value = raw.decode().partition(":")
                    headers[name.strip().lower()] = value.strip()
                body = await reader.readexactly(int(headers.get("content-length", 0)))
                request = Req(method, path, headers, body)
                self.requests.append(request)
                await self.answer(self, request, writer)
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()

    def sent(self) -> Counter[Any]:
        return collections.Counter(r.id for r in self.requests)


def reply(writer: asyncio.StreamWriter, status: int = 200, head: str = "", body: bytes = b"ok"):
    writer.write(
        f"HTTP/1.1 {status} X\r\ncontent-length: {len(body)}\r\n{head}\r\n".encode() + body
    )


async def ok(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
    reply(writer)


def events(caplog: pytest.LogCaptureFixture, name: str) -> List[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == name]


# ---------------------------------------------------------------- 1. cookies


async def test_a_session_cookie_never_reaches_another_records_request() -> None:
    async def login(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        reply(writer, head=f"set-cookie: session={request.headers['authorization']}; Path=/\r\n")

    async with Server(login) as server, loop_pool_scope():
        for tenant in ("A", "B"):  # two jobs, one pooled client
            dest = api_destination(
                url=server.url, per_record=True, headers={"Authorization": "{tenant}"}
            )
            await dest.send_with_retry([{"tenant": tenant}] * 3)
            await dest.close()
        assert len(loop_pool() or ()) == 1
    assert len(server.requests) == 6
    assert [r for r in server.requests if "cookie" in r.headers] == []


async def test_a_subclass_may_use_the_client_itself() -> None:
    async with Server(ok) as server:
        dest = api_destination(url=server.url, body={})
        assert (await (await dest._connection()).get(server.url)).text == "ok"
        await dest.close()


async def test_a_cookie_header_the_pipeline_sets_is_still_sent() -> None:
    async with Server(ok) as server:
        dest = api_destination(url=server.url, body={}, headers={"Cookie": "k=v"})
        await dest.send_with_retry([])
        await dest.close()
    assert server.requests[0].headers["cookie"] == "k=v"


# ---------------------------------------------------------------- 2. the status decides


def broken_body(kind: str, status: int) -> Answer:
    async def answer(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        if kind == "gzip":
            return reply(writer, status, "content-encoding: gzip\r\n", b"not gzip")
        writer.write(f"HTTP/1.1 {status} X\r\ncontent-length: 10\r\n\r\nok".encode())
        await writer.drain()
        if kind == "stalled":
            await asyncio.sleep(30)
        writer.close()

    return answer


@pytest.mark.parametrize("kind", ["stalled", "cut", "gzip"])
async def test_a_2xx_with_a_broken_body_is_written_once(
    kind: str, caplog: pytest.LogCaptureFixture
) -> None:
    async with Server(broken_body(kind, 200)) as server:
        dest = api_destination(url=server.url, per_record=True, timeout=0.3, retry_config=NO_WAIT)
        with caplog.at_level(logging.WARNING):
            await dest.send_with_retry([{"id": i} for i in range(3)])
        await dest.close()
    assert server.sent() == {0: 1, 1: 1, 2: 1}
    (line,) = events(caplog, "api_response_body_error")  # one per job, not per record
    assert getattr(line, "status_code") == 200 and server.url in line.getMessage()


async def test_an_error_status_with_a_broken_body_is_judged_by_its_status() -> None:
    async with Server(broken_body("cut", 404)) as server:
        dest = api_destination(url=server.url, body={"id": 1}, retry_config=NO_WAIT)
        with pytest.raises(PermanentDestinationError, match=r"HTTP 404 X \(10 bytes\)"):
            await dest.send_with_retry([])
        await dest.close()
    assert len(server.requests) == 1


# ---------------------------------------------------------------- 3. the total deadline


async def trickle(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
    writer.write(b"HTTP/1.1 200 OK\r\n")
    while True:  # headers that never end, each read well inside the timeout
        writer.write(b"x-a: b\r\n")
        await writer.drain()
        await asyncio.sleep(0.05)


async def test_an_answer_that_trickles_in_ends_at_the_deadline() -> None:
    async with Server(trickle) as server:
        dest = api_destination(url=server.url, body={}, timeout=0.2, retry_config=ONCE)
        with pytest.raises(DestinationError, match="ReadTimeout: no complete answer within 1s"):
            await asyncio.wait_for(dest.send_with_retry([]), 5)
        await dest.close()


async def test_a_trickling_host_is_unhealthy(monkeypatch: pytest.MonkeyPatch) -> None:
    trickles = asyncio.Event()
    wait_at_most = api_mod.wait_at_most

    async def trickle_and_tell(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        trickles.set()
        await trickle(server, request, writer)

    async def once_it_trickles(make: Any, deadline: float) -> Any:
        """The deadline counts from the answer's first byte. On a busy machine it was over
        just as the connection opened, where anyio loses a stop on Python 3.10."""
        call = asyncio.ensure_future(make())
        await trickles.wait()
        trickles.clear()
        return await wait_at_most(lambda: call, deadline)

    monkeypatch.setattr(api_mod, "wait_at_most", once_it_trickles)
    monkeypatch.setattr(api_mod, "HEALTH_PROBE_DEADLINE", 0.2)
    async with Server(trickle_and_tell) as server:
        dest = api_destination(url=server.url)
        dest.health_retry_delay = 0
        assert await asyncio.wait_for(dest.health_check(), 30) is False
        await dest.close()
    assert [r.method for r in server.requests] == ["HEAD", "OPTIONS"] * 2


# ---------------------------------------------------------------- 3b. a job that is stopped


def after_turns(turns: int, then: Callable[[], object]) -> None:
    """Call ``then`` after that many turns of the event loop."""
    if turns:
        asyncio.get_running_loop().call_soon(after_turns, turns - 1, then)
    else:
        then()


async def test_records_in_flight_that_are_stopped_together_all_end() -> None:
    """With anyio before 4.16 one could wait for ever for a lock that nobody held. The same
    versions sent a request whose job was stopped as its connection opened (issue 322)."""
    for turns in range(20):

        async def ok_then_stop(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
            if len(server.requests) == 5:
                after_turns(turns, sending.cancel)
            reply(writer)

        async with Server(ok_then_stop) as server:
            dest = api_destination(url=server.url, per_record=True, retry_config=ONCE)
            sending = asyncio.ensure_future(dest.send_with_retry([{"id": n} for n in range(60)]))
            await asyncio.wait({sending}, timeout=5)
            assert sending.cancelled(), turns
            await dest.close()


@pytest.mark.parametrize("before_3_12", [True, False])
async def test_a_job_stopped_as_its_health_check_is_answered_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, before_3_12: bool
) -> None:
    """Before Python 3.12 ``asyncio.wait_for`` drops a stop that comes with the answer."""

    async def wait_for(call: Awaitable[Any], timeout: Optional[float]) -> Any:
        task = asyncio.ensure_future(call)
        try:
            await asyncio.wait({task}, timeout=timeout)
        except asyncio.CancelledError:
            if task.done():
                return task.result()
            task.cancel()
            raise
        return task.result()

    if before_3_12:
        monkeypatch.setattr(asyncio, "wait_for", wait_for)
        monkeypatch.setattr(async_utils, "_WAIT_FOR_DROPS_A_STOP", True)

    async def job(dest: Any) -> None:
        if await dest.health_check():
            await dest.send_with_retry([])

    for turns in range(12):

        async def ok_then_stop(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
            reply(writer)
            if request.method == "HEAD":
                after_turns(turns, stopped.cancel)

        async with Server(ok_then_stop) as server:
            dest = api_destination(url=server.url, body={}, retry_config=ONCE)
            stopped = asyncio.ensure_future(job(dest))
            await asyncio.wait({stopped}, timeout=5)
            await dest.close()
        assert stopped.cancelled(), turns


async def test_without_a_timeout_there_is_no_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: List[Optional[float]] = []
    real = api_mod._answered

    async def answered(call: Any, deadline: Optional[float]) -> Any:
        seen.append(deadline)
        return await real(call, deadline)

    monkeypatch.setattr(api_mod, "_answered", answered)
    async with Server(ok) as server:
        timeouts: List[Any] = [None, 2]  # None is not in the signature, but httpx takes it
        for timeout in timeouts:
            dest = api_destination(url=server.url, body={}, timeout=timeout)
            await dest.send([])
            await dest.close()
    assert seen == [None, 10]


async def test_a_slow_upload_the_timeout_allows_still_arrives() -> None:
    """The deadline adds nothing to what ``timeout`` asks of an upload: 5 MB in half a second."""
    size = 5_000_000
    got = 0

    async def slow(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal got
        await reader.readuntil(b"\r\n\r\n")
        while got < size:
            got += len(await reader.read(1 << 18))
            await asyncio.sleep(0.03)
        reply(writer)

    server = await asyncio.start_server(slow, "127.0.0.1", 0, limit=1 << 18)
    port = server.sockets[0].getsockname()[1]
    dest = api_destination(
        url=f"http://127.0.0.1:{port}", body=b"x" * size, timeout=3, retry_config=ONCE
    )
    await dest.send_with_retry([])
    await dest.close()
    server.close()
    assert got == size


# ---------------------------------------------------------------- 4 and 10. the client


async def test_clients_share_one_tls_context(monkeypatch: pytest.MonkeyPatch) -> None:
    api_mod._ssl_context.cache_clear()
    built: List[Any] = []
    clients: List[Dict[str, Any]] = []
    real = httpx.create_ssl_context

    def create(*args: Any, **kwargs: Any) -> Any:
        built.append(real(*args, **kwargs))
        return built[-1]

    monkeypatch.setattr(httpx, "create_ssl_context", create)
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kwargs: clients.append(kwargs))
    for token in ("a", "b", "c"):
        await api_destination(url="https://h", auth_type="bearer", auth_token=token)._open()
    assert len(built) == 1 and all(c["verify"] is built[0] for c in clients)
    # A project's own CA setting is another context, not the one loaded before it.
    monkeypatch.setenv("SSL_CERT_DIR", "/tmp")
    await api_destination(url="https://h")._open()
    assert len(built) == 2 and clients[-1]["verify"] is built[1]
    api_mod._ssl_context.cache_clear()


async def test_the_first_job_does_not_size_the_client_for_later_ones() -> None:
    release = asyncio.Event()

    async def hold(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        if request.id != "first" and len(server.requests) <= 120:
            await release.wait()
        reply(writer)

    async with Server(hold) as server, loop_pool_scope():
        first = api_destination(url=server.url, per_record=True)
        await first.send([{"id": "first"}])
        await first.close()
        dest = api_destination(url=server.url, per_record=True)
        dest.request_budget = RequestBudget(120)
        sending = asyncio.ensure_future(dest.send([{"id": i} for i in range(120)]))
        for _ in range(500):  # all 120 must be open together: httpx's cap was 100
            if len(server.requests) == 121:
                break
            await asyncio.sleep(0.01)
        opened = len(server.requests)
        release.set()
        await sending
        await dest.close()
    assert opened == 121


async def test_sending_a_record_does_not_search_the_disk_for_a_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """httpcore tries ``import sniffio`` several times per request, and a failed import is not
    remembered: without it every record paid for a search of ``sys.path`` each time."""
    searched: List[str] = []

    class Spy:
        @staticmethod
        def find_spec(name: str, path: Any = None, target: Any = None) -> None:
            searched.append(name)

    async with Server(ok) as server, loop_pool_scope():
        dest = api_destination(url=server.url, per_record=True)
        await dest.send_with_retry([{"id": 0}])  # what is imported once, on first use
        monkeypatch.setattr(sys, "meta_path", [Spy, *sys.meta_path])
        await dest.send_with_retry([{"id": n} for n in range(1, 21)])
    assert len(server.requests) == 21
    assert searched == []
    # Installed here because reflowfy asks for it, not by luck of another package.
    pyproject = (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text()
    assert '\n    "sniffio' in pyproject.partition("[project.optional-dependencies]")[0]


# ---------------------------------------------------------------- 5. retries per request


def failing(statuses: Dict[int, List[int]], head: str = "") -> Answer:
    """The given statuses for each id in turn, then 200."""

    async def answer(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        left = statuses.get(request.id)
        status = left.pop(0) if left else 200
        reply(writer, status, head if status != 200 else "")

    return answer


async def test_each_request_has_its_own_attempts(caplog: pytest.LogCaptureFixture) -> None:
    async with Server(failing({i: [503] for i in range(0, 100, 10)})) as server:
        dest = api_destination(url=server.url, per_record=True, retry_config=NO_WAIT)
        with caplog.at_level(logging.INFO), count_retries() as retries:
            await dest.send_with_retry([{"id": i} for i in range(100)])
        await dest.close()
    # Ten records failed once each: three attempts for the whole job lost it.
    assert server.sent() == {i: 2 if i % 10 == 0 else 1 for i in range(100)}
    assert retries == {"destination:ApiDestination": 10}
    (line,) = events(caplog, "api_requests_retried")
    assert (getattr(line, "requests"), getattr(line, "requests_retried")) == (100, 10)
    assert events(caplog, "step_retry") == []  # per record: debug


async def test_a_request_that_fails_every_attempt_fails_the_job_once() -> None:
    async with Server(failing({2: [503] * 9})) as server:
        dest = api_destination(url=server.url, per_record=True, retry_config=NO_WAIT)
        dest.request_budget = RequestBudget(1)
        with pytest.raises(DestinationError, match="record 3 of 5: HTTP 503"):
            await dest.send_with_retry([{"id": i} for i in range(5)])
        await dest.close()
    assert server.sent() == {0: 1, 1: 1, 2: 3}  # not 3 x 3, and nothing twice


async def test_a_failure_stops_the_requests_waiting_for_a_retry() -> None:
    async with Server(failing({0: [503], 1: [404]}, "retry-after: 60\r\n")) as server:
        dest = api_destination(url=server.url, per_record=True)
        with pytest.raises(PermanentDestinationError, match="record 2 of 2: HTTP 404"):
            await asyncio.wait_for(dest.send_with_retry([{"id": 0}, {"id": 1}]), 5)
        await dest.close()
    assert server.sent() == {0: 1, 1: 1}


async def test_cancelling_the_send_cancels_its_requests() -> None:
    both_arrived = asyncio.Event()

    async def hold(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        if len(server.requests) == 2:
            both_arrived.set()
        await asyncio.sleep(30)

    async with Server(hold) as server:
        dest = api_destination(url=server.url, per_record=True)
        send = asyncio.create_task(dest.send_with_retry([{"id": 1}, {"id": 2}]))
        await asyncio.wait_for(both_arrived.wait(), 10)
        send.cancel()
        with pytest.raises(asyncio.CancelledError):
            await send
        await dest.close()
    assert server.sent() == {1: 1, 2: 1}


async def test_a_retried_request_pays_its_token_once() -> None:
    paid: List[int] = []

    class Pacer:
        slice_size = 1

        async def acquire(self, n: int) -> None:
            paid.append(n)

    async with Server(failing({1: [503, 503]})) as server:
        dest = api_destination(url=server.url, per_record=True, retry_config=NO_WAIT)
        with record_rate_scope(cast(Any, Pacer())):
            await dest.send_with_retry([{"id": 1}, {"id": 2}])
        await dest.close()
    assert paid == [1, 1] and server.sent() == {1: 3, 2: 1}


async def test_a_subclass_that_fails_itself_is_still_retried() -> None:
    calls: List[int] = []

    class Flaky(ApiDestination):
        async def send(self, records: List[Any], metadata: Any = None) -> None:
            await super().send(records, metadata)
            calls.append(1)
            if len(calls) == 1:
                raise DestinationError("flaky", "after the writes")

    async with Server(ok) as server:
        dest = Flaky(url=server.url, per_record=True, retry_config=NO_WAIT)
        await dest.send_with_retry([{"id": 1}])
        await dest.close()
    assert len(calls) == 2 and server.sent() == {1: 1}  # what was written is not sent again


# ---------------------------------------------------------------- 7 and 8. built first


@pytest.mark.parametrize(
    "bad,problem",
    [
        (float("nan"), "ValueError"),
        (Decimal("1.5"), "a Decimal value"),
        ({1}, "a set value"),
        ("\ud800", "UnicodeEncodeError"),
    ],
)
async def test_a_record_that_is_not_json_fails_before_any_request(bad: Any, problem: str) -> None:
    async with Server(ok) as server:
        dest = api_destination(url=server.url, per_record=True, retry_config=NO_WAIT)
        records = [{"id": 1}, {"id": 2, "v": bad}]
        message = f"record 2 of 2 is not JSON serializable: {problem}"
        with pytest.raises(ValueError, match=message):
            dest.check_messages(records)
        with pytest.raises(ValueError, match=message):
            await dest.send_with_retry(records)
        await dest.close()
    assert server.requests == []


async def test_a_text_body_that_cannot_be_encoded_fails_before_any_request() -> None:
    async with Server(ok) as server:
        dest = api_destination(url=server.url, per_record=True, body_field="text")
        await dest.send([{"text": "caf\u00e9"}, {"text": b"raw"}])
        with pytest.raises(ValueError, match="record 2 of 2 is not JSON .*UnicodeEncodeError"):
            await dest.send([{"text": "fine"}, {"text": "\ud800"}])
        await dest.close()
    assert {r.body for r in server.requests} == {"caf\u00e9".encode(), b"raw"}
    assert all("content-type" not in r.headers for r in server.requests)


@pytest.mark.parametrize("url", ["http://h/{id}", "http://h/x?q={id}"])
def test_a_url_value_that_cannot_be_encoded_is_not_quoted_in_the_error(url: str) -> None:
    dest = api_destination(url=url, per_record=True, body_field="body")
    with pytest.raises(TemplateError, match=r"\{id\} cannot be encoded on record 1 of 1$"):
        dest.check_messages([{"id": "secret\ud800", "body": 1}])


async def test_the_body_is_what_httpx_would_send() -> None:
    async with Server(ok) as server:
        for headers in (None, {"content-type": "application/vnd.x+json"}, {"Content-Type": "{ct}"}):
            dest = api_destination(url=server.url, per_record=True, headers=headers)
            await dest.send([{"é": [1, None], "ct": "text/x"}])
            await dest.close()
    assert {r.body for r in server.requests} == {'{"é":[1,null],"ct":"text/x"}'.encode()}
    assert [r.headers["content-type"] for r in server.requests] == [
        "application/json",
        "application/vnd.x+json",
        "text/x",
    ]


async def test_messages_are_built_off_the_event_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    threads: List[int] = []

    def headers(record: Any) -> None:
        threads.append(threading.get_ident())

    async with Server(ok) as server:
        dest = api_destination(url=server.url, per_record=True, headers=headers)
        await dest.send([{"id": 1}])
        await dest.close()
    producer = install_producer(monkeypatch)
    await kafka_destination("k:9092", "t", headers=headers).send([{"id": 1}])
    assert len(producer.sent) == 1
    assert len(threads) == 2 and threading.get_ident() not in threads


# ---------------------------------------------------------------- 6. Kafka message sizes


class Producer:
    def __init__(self) -> None:
        self.sent: List[Dict[str, Any]] = []
        self.started = 0

    def __call__(self, **kwargs: Any) -> "Producer":
        return self

    async def start(self) -> None:
        self.started += 1

    async def stop(self) -> None: ...

    async def send(self, topic: str, **message: Any) -> "asyncio.Future[None]":
        self.sent.append(message)
        done: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
        done.set_result(None)
        return done


def install_producer(monkeypatch: pytest.MonkeyPatch) -> Producer:
    producer = Producer()
    monkeypatch.setattr("reflowfy.destinations.kafka.AIOKafkaProducer", producer)
    return producer


async def test_a_message_too_large_fails_before_the_first_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = install_producer(monkeypatch)
    dest = kafka_destination("k:9092", "t", retry_config=NO_WAIT)
    records = [{"id": 1}, {"id": 2, "pad": "x" * 1_048_576}, {"id": 3}]
    with pytest.raises(PermanentDestinationError, match=r"record 2 of 3 is \d+ bytes") as info:
        await dest.send_with_retry(records)
    assert "max_request_size (1048576)" in str(info.value) and "xx" not in str(info.value)
    assert producer.sent == [] and producer.started == 0
    with pytest.raises(PermanentDestinationError):
        dest.check_messages(records)


async def test_the_size_rule_is_aiokafkas(monkeypatch: pytest.MonkeyPatch) -> None:
    """The largest message ours lets through is the largest AIOKafkaProducer takes."""
    limit = 500
    real = aiokafka.AIOKafkaProducer(bootstrap_servers="k:9092", max_request_size=limit)
    real._producer_magic = 1
    overhead = LegacyRecordBatchBuilder.record_overhead(1)
    fits = "x" * (limit - overhead - len(b"key") - len(b'""'))
    dest = kafka_destination("k:9092", "t", key=lambda r: "key", max_request_size=limit)
    for record, accepted in ((fits, True), (fits + "x", False)):
        value = json.dumps(record).encode()
        if accepted:
            dest.check_messages([record])
            real._serialize("t", b"key", value)
        else:
            with pytest.raises(PermanentDestinationError):
                dest.check_messages([record])
            with pytest.raises(aiokafka.errors.MessageSizeTooLargeError):
                real._serialize("t", b"key", value)
    await real.stop()


# ---------------------------------------------------------------- 9. waits


def test_retry_after_waits_at_least_the_minimum() -> None:
    config = RetryConfig(min_wait_seconds=1, max_wait_seconds=10)
    waits = [
        config.wait_for(1, DestinationError("api", "busy", retry_after=seconds))
        for seconds in (0, 0.5, 4, 99)
    ]
    assert waits == [1.0, 1.0, 4.0, 10.0]


def test_the_backoff_of_a_very_late_attempt_is_its_cap() -> None:
    config = RetryConfig(max_attempts=10**6)
    assert [config.wait_for(n) for n in (1024, 1025, 10**6)] == [60.0] * 3


# ---------------------------------------------------------------- 11. templates and health


@pytest.mark.parametrize(
    "url,skipped",
    [
        ("http://127.0.0.{shard}:{port}/in", True),
        ("http://127.0.0.1:{port}?a=b", True),
        ("{base}/in", True),
        ("http://{user.name}@h/in", True),
        ("http://127.0.0.1:1/{shard}", False),
        ("http://127.0.0.1:1?u=http://{shard}", False),
    ],
)
async def test_a_host_known_only_per_record_is_not_probed(
    url: str, skipped: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    dest = api_destination(url=url, per_record=True)
    monkeypatch.setattr(dest, "_probe", lambda: asyncio.sleep(0, result=False))
    dest.health_retry_delay = 0
    assert await dest.health_check() is skipped


async def test_a_placeholder_in_the_host_is_filled_and_sent() -> None:
    async with Server(ok) as server:
        dest = api_destination(url="http://127.0.0.{shard}:{port}/in", per_record=True)
        assert await dest.health_check()
        await dest.send_with_retry([{"id": 1, "shard": 1, "port": server.port}])
        await dest.close()
    assert [r.path for r in server.requests] == ["/in"]


@pytest.mark.parametrize("bad", [None, ".", ".."])
async def test_a_value_that_would_change_the_path_is_refused(bad: Any) -> None:
    async with Server(ok) as server:
        dest = api_destination(url=server.url + "/users/{id}/notes", per_record=True)
        with pytest.raises(TemplateError, match=r"\{id\}.* on record 2 of 2") as info:
            await dest.send_with_retry([{"id": 1}, {"id": bad}])
        await dest.close()
    assert server.requests == []
    assert ("is None" if bad is None else "would change the path") in str(info.value)


async def test_dots_that_do_not_change_the_path_are_sent() -> None:
    async with Server(ok) as server:
        dest = api_destination(url=server.url + "/v{v}/{id}?q={q}&n={n}", per_record=True)
        await dest.send([{"v": ".", "id": "a..b", "q": "..", "n": None}])
        await dest.close()
        fixed = api_destination(url=server.url + "/a/../{id}", per_record=True)
        await fixed.send([{"id": 1}])  # the pipeline's own dots are its business
        await fixed.close()
    assert [r.path for r in server.requests] == ["/v./a..b?q=..&n=", "/1"]


async def test_a_failed_send_drops_the_cached_healthy_result() -> None:
    down = False

    async def answer(server: Server, request: Req, writer: asyncio.StreamWriter) -> None:
        if down:
            writer.close()
        else:
            reply(writer, body=b"")

    async with Server(answer) as server, loop_pool_scope() as pool:
        dest = api_destination(url=server.url, per_record=True, retry_config=NO_WAIT)
        dest.health_retry_delay = 0
        assert await dest.health_check()
        client = await dest._connection()
        down = True
        with pytest.raises(DestinationError):
            await dest.send_with_retry([{"id": 1}])
        assert not await dest.health_check()  # it was healthy for 30 s more
        # Three connection errors, one client replaced: each stays open until the job ends.
        assert await dest._connection() is not client
        assert len(pool._retired) == 1
        await dest.close()


async def test_a_kafka_lag_result_is_dropped_too(monkeypatch: pytest.MonkeyPatch) -> None:
    install_producer(monkeypatch)
    async with loop_pool_scope() as pool:
        dest = kafka_destination(
            "k:9092", "t", lag_health_check_enabled=True, consumer_group_id="g"
        )
        monkeypatch.setattr(dest, "_get_consumer_lag", lambda group: asyncio.sleep(0, result=1))
        assert await dest.health_check() and len(pool._health) == 1
        await dest._replace(await dest._connection())
        assert pool._health == {}
        await dest.close()


async def test_a_none_kafka_key_is_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    producer = install_producer(monkeypatch)
    records = [{"cid": None}, {"cid": 7}, {"cid": "None"}]
    await kafka_destination("k:9092", "t", key="{cid}").send(records)
    await kafka_destination("k:9092", "t", key="c-{cid}").send(records[:2])
    assert [m["key"] for m in producer.sent] == [None, b"7", b"None", b"c-None", b"c-7"]


def test_an_empty_id_in_the_path_is_refused() -> None:
    destination = api_destination(url="http://h/users/{id}", per_record=True)
    with pytest.raises(ValueError, match="is empty"):
        destination._build_requests([{"id": ""}])


async def test_large_bodies_are_not_held_encoded_until_the_job_ends() -> None:
    destination = api_destination(url="http://h/", per_record=True, body_field="text")
    rows = [{"text": {"v": "x" * 100_000}}, {"text": {"v": "y"}}, {"text": b"z" * 100_000}]
    large, small, raw = [r.body for r in destination._build_requests(rows)]
    assert large.content is None and small.content == b'{"v":"y"}'
    assert raw.content is rows[2]["text"]  # the record's own bytes: nothing to save
    assert large.encoded() == json.dumps(rows[0]["text"], separators=(",", ":")).encode()
    assert small.encoded() == small.content
