"""Freezing what the outside world answers while a pipeline runs under test.

A transformation that calls an HTTP API, or fetches from a source of its own, makes
a test depend on a live service. A :class:`Session` stands between the pipeline and
that service for the length of a run:

- **replay** (the default in tests): a request is answered from a mock or from a
  recorded fixture, and one that is neither raises :class:`UnmockedCallError`. A
  test therefore never reaches the network by accident.
- **record** (``reflowfy test --save-fixture``): requests go out for real and the
  answers are kept, to be written into the fixture.
- **passthrough** (``allow_network=True``): mocks are served, everything else is
  real.

Two layers are covered. HTTP is intercepted at ``httpx``'s transports and at
``urllib3``'s connection pool, which is what ``requests``, ``elasticsearch`` and
``boto3`` send through. ``fetch()`` on every :class:`BaseSource` subclass is
intercepted too, so a source used inside a step is answered without building its
client (and covers sources that are not HTTP at all, like SQL).

``aiohttp`` is covered too, when it is installed (``reflowfy.testing.aiohttp_layer``).
Kafka, RabbitMQ and IBM MQ connections are not mocked: replay refuses them.

Not covered: raw sockets and database drivers used directly. Freeze such a step
instead (``--freeze-step``).
"""

import base64
import copy
import hashlib
import importlib
import io
import json as _json
import threading
from collections import deque
from urllib.parse import urlsplit
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from uuid import UUID
from typing import (
    Any,
    Awaitable,
    Callable,
    Deque,
    Dict,
    Generator,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Pattern,
    Sequence,
    Set,
    Tuple,
    Union,
    cast,
)

import httpx
from aiokafka.client import AIOKafkaClient
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.response import HTTPResponse

from reflowfy.core.literal import literal
from reflowfy.core.secrets import REDACTED, mask_url_password, without_secrets
from reflowfy.core.serialization import to_json_safe
from reflowfy.core.types import wrap_as_record
from reflowfy.destinations import connected
from reflowfy.observability.context import shipping_logs
from reflowfy.sources.base import BaseSource, materialize_fetch


class UnmockedCallError(Exception):
    """The pipeline reached for something outside the test that nothing answers for."""


class FixtureError(Exception):
    """A fixture could not be recorded, read or replayed."""


# A value a source gives a step that JSON has no form for, as a fixture holds it:
# ``{"$python": ["Decimal", "19.99"]}``. A step used to be given its text while recording
# and replaying, so the saved result was not the one of a real run.
_PYTHON = "$python"
_FROM_TEXT: Dict[str, Tuple[type, Callable[[Any], str], Callable[[str], Any]]] = {
    "Decimal": (Decimal, str, Decimal),
    "datetime": (datetime, datetime.isoformat, datetime.fromisoformat),
    "date": (date, date.isoformat, date.fromisoformat),
    "time": (time, time.isoformat, time.fromisoformat),
    "timedelta": (
        timedelta,
        lambda v: str(v // timedelta(microseconds=1)),
        lambda s: timedelta(microseconds=int(s)),
    ),
    "UUID": (UUID, str, UUID),
    "bytes": (
        bytes,
        lambda v: base64.b64encode(v).decode("ascii"),
        base64.b64decode,
    ),
}


def to_stored(value: Any, source: str) -> Any:
    """What a step's own fetch gave it, as JSON :func:`from_stored` reads back as it was."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        mapping = cast(Dict[Any, Any], value)
        return {key: to_stored(item, source) for key, item in mapping.items()}
    if isinstance(value, (list, tuple)):
        return [to_stored(item, source) for item in cast(Sequence[Any], value)]
    if isinstance(value, (memoryview, bytearray)):
        value = bytes(cast(bytearray, value))
    for name, (kind, text, _) in _FROM_TEXT.items():
        if isinstance(value, kind):
            return {_PYTHON: [name, text(value)]}
    raise FixtureError(
        f"{source}, read by a step, gives a {type(value).__name__}, which a fixture cannot "
        "hold as it is. Cast the column to text, or freeze the step that reads it "
        "(--freeze-step)."
    )


def from_stored(value: Any) -> Any:
    """Inverse of :func:`to_stored`."""
    if isinstance(value, list):
        return [from_stored(item) for item in cast(List[Any], value)]
    if not isinstance(value, dict):
        return value
    mapping = cast(Dict[str, Any], value)
    if mapping.keys() == {_PYTHON}:
        name, text = mapping[_PYTHON]
        return _FROM_TEXT[name][2](text)
    return {key: from_stored(item) for key, item in mapping.items()}


class RawResponse(NamedTuple):
    """An HTTP response reduced to what both client libraries can be rebuilt from."""

    status: int
    headers: Dict[str, str]
    body: bytes


RequestKey = Tuple[str, str, Optional[str]]

# The body is stored decoded and whole, so these no longer describe it.
_FRAMING_HEADERS = {"content-encoding", "content-length", "transfer-encoding", "connection"}
# Never written to a fixture: session state, or a checksum of the body as it was.
_UNSTORED_HEADERS = {"set-cookie", "date", "www-authenticate", "proxy-authenticate", "content-md5"}
_UNSTORED_PREFIXES = ("x-amz-checksum-",)


def body_hash(body: Optional[bytes]) -> Optional[str]:
    """SHA-256 of a request body, or ``None`` for no body."""
    if not body:
        return None
    return hashlib.sha256(body).hexdigest()


def encode_body(body: bytes, content_type: str) -> Dict[str, Any]:
    """A response body in the most readable form JSON can hold it.

    Parsed JSON where it is JSON (so a person can read, edit and redact it), text
    where it is text, base64 otherwise.
    """
    if not body:
        return {"body": None}
    if "json" in content_type.lower():
        try:
            parsed = _json.loads(body)
        except ValueError:
            parsed = None
        if parsed is not None:
            return {"body": parsed}
    try:
        return {"body": body.decode("utf-8"), "body_encoding": "text"}
    except UnicodeDecodeError:
        return {"body": base64.b64encode(body).decode("ascii"), "body_encoding": "base64"}


def decode_body(response: Dict[str, Any]) -> bytes:
    """The bytes a stored response body stands for."""
    body = response.get("body")
    if body is None:
        return b""
    encoding = response.get("body_encoding", "json")
    if encoding == "base64":
        return base64.b64decode(body)
    if encoding == "text":
        return str(body).encode("utf-8")
    return _json.dumps(body).encode("utf-8")


def source_key(source: Any) -> Tuple[str, str]:
    """What identifies a source call: its type, and a hash of its config.

    Credentials are left out of the hash, so rotating a password does not
    invalidate a fixture. A lookup whose query depends on the record gets a key
    of its own, because the query is part of the config.
    """
    config: Any = without_secrets(to_json_safe(getattr(source, "config", None)))
    known = cast(Dict[str, Any], config if isinstance(config, dict) else {})
    if "ids" in known:
        # id_based_api_source without ids: None now, [] in fixtures saved before 1.1.19.
        config = {**known, "ids": known["ids"] or []}
    canonical = _json.dumps(config, sort_keys=True, default=str)
    return type(source).__name__, hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


@dataclass
class HttpCall:
    """One request the pipeline made, kept for assertions."""

    method: str
    url: str
    body: Optional[bytes]
    step: Optional[str]

    def json(self) -> Any:
        """The request body parsed as JSON (``None`` when there was no body)."""
        return _json.loads(self.body) if self.body else None


@dataclass
class _Route:
    method: str
    url: Union[str, Pattern[str]]
    response: RawResponse

    def matches(self, method: str, url: str) -> bool:
        if method != self.method:
            return False
        if isinstance(self.url, str):
            return url == self.url
        return self.url.search(url) is not None


class MockHttp:
    """Canned HTTP answers for a test.

    Example:
        >>> def test_enrich(mock_http):
        ...     mock_http.get("https://crm.internal/customers/7", json={"tier": "gold"})
        ...     result = run_pipeline("orders", records=[{"customer_id": 7}])
        ...     assert mock_http.calls[0].url.endswith("/customers/7")

    A URL is matched exactly (query string included), or by a compiled regular
    expression. The same answer is served every time the request is made.
    """

    def __init__(self) -> None:
        self._routes: List[_Route] = []
        self.calls: List[HttpCall] = []

    def add(
        self,
        method: str,
        url: Union[str, Pattern[str]],
        *,
        status: int = 200,
        json: Any = None,
        text: Optional[str] = None,
        body: Optional[bytes] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        """Answer ``method url`` with the given status and body."""
        response_headers = {k.lower(): v for k, v in (headers or {}).items()}
        if body is not None:
            payload = body
        elif text is not None:
            payload = text.encode("utf-8")
            response_headers.setdefault("content-type", "text/plain; charset=utf-8")
        elif json is not None:
            payload = _json.dumps(json).encode("utf-8")
            response_headers.setdefault("content-type", "application/json")
        else:
            payload = b""
        self._routes.append(
            _Route(method.upper(), url, RawResponse(status, response_headers, payload))
        )

    def get(self, url: Union[str, Pattern[str]], **response: Any) -> None:
        """Answer ``GET url``. Keywords as for :meth:`add`."""
        self.add("GET", url, **response)

    def post(self, url: Union[str, Pattern[str]], **response: Any) -> None:
        """Answer ``POST url``. Keywords as for :meth:`add`."""
        self.add("POST", url, **response)

    def put(self, url: Union[str, Pattern[str]], **response: Any) -> None:
        """Answer ``PUT url``. Keywords as for :meth:`add`."""
        self.add("PUT", url, **response)

    def patch(self, url: Union[str, Pattern[str]], **response: Any) -> None:
        """Answer ``PATCH url``. Keywords as for :meth:`add`."""
        self.add("PATCH", url, **response)

    def delete(self, url: Union[str, Pattern[str]], **response: Any) -> None:
        """Answer ``DELETE url``. Keywords as for :meth:`add`."""
        self.add("DELETE", url, **response)

    def routes(self) -> List["_Route"]:
        """The answers registered so far, oldest first."""
        return list(self._routes)

    def find(self, method: str, url: str) -> Optional[RawResponse]:
        """The answer registered for this request; the latest registration wins."""
        for route in reversed(self._routes):
            if route.matches(method, url):
                return route.response
        return None


@dataclass
class SourceCall:
    """One ``fetch()`` a step made on a source of its own."""

    source_type: str
    config: Any
    step: Optional[str]


@dataclass
class _SourceStub:
    source_type: Union[type, str]
    records: List[Any]
    where: Optional[Callable[[Dict[str, Any]], bool]]

    def matches(self, source: Any) -> bool:
        if isinstance(self.source_type, str):
            names = {type(source).__name__, str(getattr(source, "registry_type", ""))}
            if self.source_type not in names:
                return False
        elif not isinstance(source, self.source_type):
            return False
        return self.where is None or bool(self.where(getattr(source, "config", {})))


class MockSources:
    """Canned records for sources a transformation fetches from itself.

    Example:
        >>> def test_invoices(mock_source):
        ...     mock_source(ElasticSource, records=[{"invoice_id": "A1"}])
        ...     result = run_pipeline("orders", records=[{"id": 1}])

    ``where`` narrows a stub to some configs (``where=lambda c: c["index"] ==
    "invoices"``). Records are wrapped as ``{"data": record}``, the shape built-in
    sources return; pass ``wrap=False`` to return them as they are.
    """

    def __init__(self) -> None:
        self._stubs: List[_SourceStub] = []
        self.calls: List[SourceCall] = []

    def __call__(
        self,
        source_type: Union[type, str],
        records: List[Any],
        *,
        where: Optional[Callable[[Dict[str, Any]], bool]] = None,
        wrap: bool = True,
    ) -> None:
        kept = [wrap_as_record(r) for r in records] if wrap else list(records)
        self._stubs.append(_SourceStub(source_type, kept, where))

    def find(self, source: Any) -> Optional[List[Any]]:
        """The records stubbed for this source; the latest matching stub wins."""
        for stub in reversed(self._stubs):
            if stub.matches(source):
                return copy.deepcopy(stub.records)
        return None


def stored_url(url: str, redact_query: Sequence[str] = ()) -> str:
    """``url`` as a fixture keeps it: credential values masked.

    A URL password and credential-named query values (``api_key``, ``token``,
    ``key``…) are masked, and so are the query parameters named in
    ``redact_query``. The same masking is applied to a live request before it is
    looked up, so a fixture still replays. Fixture URLs used to be stored as sent,
    with an ``?api_key=`` in the clear even under ``--redact api_key``.
    """
    masked = mask_url_password(url)
    if not redact_query or "?" not in masked:
        return masked
    base, _, rest = masked.partition("?")
    query, hash_sep, fragment = rest.partition("#")
    pairs: List[str] = []
    for pair in query.split("&"):
        key, sep, _value = pair.partition("=")
        pairs.append(f"{key}={REDACTED}" if sep and key in redact_query else pair)
    return f"{base}?{'&'.join(pairs)}{hash_sep}{fragment}"


class Session:
    """What answers for the outside world during one run (see the module docstring)."""

    def __init__(
        self,
        mode: str = "replay",
        *,
        http: Optional[List[Dict[str, Any]]] = None,
        source_calls: Optional[List[Dict[str, Any]]] = None,
        strict_sources: bool = False,
        max_body_bytes: Optional[int] = None,
        redact_query: Sequence[str] = (),
    ) -> None:
        if mode not in ("replay", "record", "passthrough"):
            raise ValueError(f"unknown mode {mode!r}")
        self.mode = mode
        self.http = MockHttp()
        self.sources = MockSources()
        self.strict_sources = strict_sources
        self.max_body_bytes = max_body_bytes
        # Query parameters masked in stored URLs besides the credential-named ones
        # (a fixture's ``--redact`` names), on recording and on lookup alike.
        self.redact_query = [name.rsplit(".", 1)[-1] for name in redact_query]
        self.recorded_http: List[Dict[str, Any]] = []
        self.recorded_source_calls: List[Dict[str, Any]] = []
        # Set by the runner. ``in_job`` is true from the moment a job's records are
        # fetched until the job ends: only what happens there is recorded, so the
        # main fetch and the planning never end up in a fixture twice.
        self.current_step: Optional[str] = None
        self.in_job = False
        # True while a frozen step runs during recording: its output is what the
        # fixture keeps, so its calls are neither needed nor wanted in the file.
        self.paused = False
        self.main_sources: Set[int] = set()
        self.main_fetches: Dict[int, List[Any]] = {}
        # Refusals a library may swallow (a Kafka health check returns False), kept so
        # the run still raises them to the test.
        self.refused: List[UnmockedCallError] = []
        self._lock = threading.Lock()
        self._http_queue: Dict[RequestKey, Deque[Dict[str, Any]]] = {}
        self._source_queue: Dict[Tuple[str, str], Deque[List[Any]]] = {}
        for exchange in http or []:
            request = exchange["request"]
            key = (
                str(request["method"]).upper(),
                stored_url(str(request["url"]), self.redact_query),
                request.get("body_sha256"),
            )
            self._http_queue.setdefault(key, deque()).append(exchange["response"])
        for call in source_calls or []:
            source = call["source"]
            self._source_queue.setdefault(
                (str(source["type"]), str(source["config_hash"])), deque()
            ).append(call["records"])

    # -- shared --------------------------------------------------------------

    @contextmanager
    def nested(self) -> Generator[None, None, None]:
        """A run inside a running job (``reflowfy test`` running a started pipeline at
        the call): the inner run resets the job state, so the outer job gets it back."""
        saved = (self.in_job, self.current_step)
        try:
            yield
        finally:
            self.in_job, self.current_step = saved

    def refuse(self, what: str, fix: str) -> UnmockedCallError:
        """The error for ``what``, kept in ``refused`` so the run raises it even if swallowed.

        A test setup problem, not an outcome of the pipeline: ``on_error="skip"``, an
        optional destination, a health check or the pipeline's own ``try`` used to turn
        it into a skip or a pass, and ``--update-fixture`` saved that as expected.
        """
        who = f"step '{self.current_step}'" if self.current_step else "the pipeline"
        refusal = UnmockedCallError(f"{who} made {what}, which nothing in this test answers. {fix}")
        self.refused.append(refusal)
        return refusal

    @staticmethod
    def _next(queue: Deque[Any]) -> Any:
        # The last recorded answer is kept, so a request repeated more often than
        # it was recorded (a retry) still gets the answer it got then.
        return queue[0] if len(queue) == 1 else queue.popleft()

    # -- HTTP ----------------------------------------------------------------

    def http_lookup(self, method: str, url: str, body: Optional[bytes]) -> Optional[RawResponse]:
        """The canned answer for a request, or ``None`` to send it for real."""
        self.http.calls.append(HttpCall(method, url, body, self.current_step))
        mocked = self.http.find(method, url)
        if mocked is not None:
            return mocked
        with self._lock:
            queue = self._http_queue.get(
                (method, stored_url(url, self.redact_query), body_hash(body))
            )
            stored = self._next(queue) if queue else None
        if stored is not None:
            return RawResponse(
                int(stored.get("status", 200)),
                dict(stored.get("headers") or {}),
                decode_body(stored),
            )
        if self.mode == "replay":
            raise self.refuse(
                f"{method} {stored_url(url, self.redact_query)}",
                "Mock it (mock_http), re-record the fixture, or pass allow_network=True."
                + self._near_misses(method, url),
            )
        return None

    def _near_misses(self, method: str, url: str) -> str:
        """What this test does answer that is close to ``url``: the same path with
        another query, or the same path on another host (a base URL taken from the
        environment that differs from when the fixture was recorded)."""
        # Compared as stored: a recorded URL has its redacted query values masked.
        wanted = urlsplit(stored_url(url, self.redact_query))
        known = [(route.method, route.url, "mock_http answers") for route in self.http.routes()]
        with self._lock:
            known += [(m, u, "the fixture recorded") for m, u, _ in self._http_queue]
        notes: List[str] = []
        for known_method, known_url, who in known:
            if known_method != method or not isinstance(known_url, str):
                continue
            seen = urlsplit(stored_url(known_url, self.redact_query))
            if seen.path != wanted.path:
                continue
            if seen.netloc != wanted.netloc:
                why = f"on {seen.scheme}://{seen.netloc}, not {wanted.scheme}://{wanted.netloc}"
            elif seen.query != wanted.query:
                why = "with another query string (a mock or a recording matches the whole URL)"
            else:
                why = "with another request body"
            note = f"{who} {method} {stored_url(known_url, self.redact_query)} {why}"
            if note not in notes:
                notes.append(note)
        return "".join(f" Close: {note}." for note in notes[:3])

    def records_http(self) -> bool:
        """Whether a response that came back just now belongs in the fixture."""
        return self._recording() and not _in_source_call.get()

    def _recording(self) -> bool:
        return self.mode == "record" and self.in_job and not self.paused

    def http_record(
        self, method: str, url: str, body: Optional[bytes], response: RawResponse
    ) -> RawResponse:
        """Keep one real exchange; returns the response to hand back to the caller."""
        if self.max_body_bytes is not None and len(response.body) > self.max_body_bytes:
            raise FixtureError(
                f"the response to {method} {stored_url(url, self.redact_query)} is {len(response.body) // 1024} KB, over the "
                f"{self.max_body_bytes // 1024} KB a fixture stores per response. Freeze the "
                "step that makes this call (--freeze-step), or raise --max-body-kb."
            )
        headers = {k.lower(): v for k, v in response.headers.items()}
        kept = {k: v for k, v in headers.items() if k not in _FRAMING_HEADERS}
        stored_headers = {
            k: v
            for k, v in kept.items()
            if k not in _UNSTORED_HEADERS and not k.startswith(_UNSTORED_PREFIXES)
        }
        stored: Dict[str, Any] = {"status": response.status, "headers": stored_headers}
        stored.update(encode_body(response.body, headers.get("content-type", "")))
        with self._lock:
            self.recorded_http.append(
                {
                    "request": {
                        "method": method,
                        "url": stored_url(url, self.redact_query),
                        "body_sha256": body_hash(body),
                    },
                    "response": stored,
                }
            )
        return RawResponse(response.status, kept, response.body)

    # -- sources -------------------------------------------------------------

    def _source_answer(self, source: Any) -> Any:
        """A stub or a stored answer for this fetch, else ``_MISSING``.

        Raises ``UnmockedCallError`` when replaying strictly and nothing answers.
        """
        self.sources.calls.append(
            SourceCall(type(source).__name__, getattr(source, "config", None), self.current_step)
        )
        stubbed = self.sources.find(source)
        if stubbed is not None:
            return literal(stubbed)
        key = source_key(source)
        with self._lock:
            queue = self._source_queue.get(key)
            stored = copy.deepcopy(self._next(queue)) if queue else None
        if stored is not None:
            return literal(from_stored(stored))
        if self.mode == "replay" and self.strict_sources and self.in_job:
            raise self.refuse(
                f"a fetch on {key[0]}",
                "Re-record the fixture, or stub it (mock_source).",
            )
        return _MISSING

    def _keep_source_records(self, source: Any, records: Any) -> Any:
        key = source_key(source)
        with self._lock:
            self.recorded_source_calls.append(
                {
                    "step": self.current_step,
                    "source": {"type": key[0], "config_hash": key[1]},
                    "records": to_stored(records, key[0]),
                }
            )
        return records

    def source_fetch(self, source: Any, fetch: Callable[[], Any]) -> Any:
        """Answer a ``fetch()`` made from inside a step, or let it through."""
        answer = self._source_answer(source)
        if answer is not _MISSING:
            return answer
        if not self._recording():
            return fetch()
        # Its HTTP is part of this call: storing both would only double the file.
        token = _in_source_call.set(True)
        try:
            records = fetch()
        finally:
            _in_source_call.reset(token)
        return self._keep_source_records(source, records)

    async def source_fetch_async(self, source: Any, fetch: Callable[[], Awaitable[Any]]) -> Any:
        """:meth:`source_fetch` for an ``AsyncSource.fetch_async`` made from inside a step."""
        answer = self._source_answer(source)
        if answer is not _MISSING:
            return answer
        if not self._recording():
            return await fetch()
        token = _in_source_call.set(True)
        try:
            records = await fetch()
        finally:
            _in_source_call.reset(token)
        return self._keep_source_records(source, records)


# ---------------------------------------------------------------------------
# Patching
# ---------------------------------------------------------------------------

_local = threading.local()
_active: Optional[Session] = None
_install_lock = threading.Lock()
# (class, method name) -> the original method, while a session is active.
_patched: Dict[Tuple[type, str], Any] = {}
_SOURCE_FETCH_METHODS = ("fetch", "fetch_async")
# Context variables, not thread-locals: an async fetch awaits, and other tasks run on
# the same thread meanwhile. Both travel into to_thread and run_coroutine_sync.
_in_fetch: ContextVar[bool] = ContextVar("reflowfy_in_fetch", default=False)
"""Inside a wrapped fetch: a nested one (``super().fetch``, AsyncSource's sync shim) passes through."""
_in_source_call: ContextVar[bool] = ContextVar("reflowfy_in_source_call", default=False)
"""Inside a recorded source call: its HTTP is not stored separately."""
_MISSING = object()

_httpx_sync = httpx.HTTPTransport.handle_request
_httpx_async = httpx.AsyncHTTPTransport.handle_async_request
_urllib3_urlopen = HTTPConnectionPool.urlopen


def refused_in_replay(
    connect: Callable[..., Awaitable[Any]], what: Callable[[Any], str], system: str, real: str
) -> Callable[..., Awaitable[Any]]:
    """``connect`` of a system that does not speak HTTP, so nothing mocks it.

    In replay mode the connection is refused like an unmocked request, else a test of
    ``destination="real"`` would write to the real system without ``allow_network=True``.
    ``what`` names the connection, from the object it is made on.
    """

    async def refusing(self: Any, *args: Any, **kwargs: Any) -> Any:
        session = _active
        if session is not None and session.mode == "replay":
            raise session.refuse(
                what(self),
                f"{system} is not mocked: leave the destination as the capture, or pass "
                f"allow_network=True to send to the real {real}.",
            )
        return await connect(self, *args, **kwargs)

    return refusing


def _guard_connection(destination: "connected.ConnectedDestination[Any]") -> None:
    """A destination about to connect, refused in replay mode as Kafka's.

    Every destination whose client none of the patches here covers: one more is refused
    without anything added here. IBM's client is a C library a test machine need not have.
    """
    session = _active
    if session is None or session.mode != "replay" or destination.mocked_by_its_client:
        return
    raise session.refuse(*destination.unmocked())


# aiokafka's first connection: every producer, consumer and admin client makes it.
_kafka_connect = refused_in_replay(
    AIOKafkaClient.bootstrap,
    lambda client: f"a Kafka connection to {getattr(client, '_bootstrap_servers', '?')}",
    "Kafka",
    "cluster",
)


def current_session() -> Optional[Session]:
    """The session answering for the outside world right now, if any."""
    return _active


def _to_httpx(raw: RawResponse) -> httpx.Response:
    return httpx.Response(raw.status, headers=raw.headers, content=raw.body)


def _sync_handle(self: httpx.HTTPTransport, request: httpx.Request) -> httpx.Response:
    session = _active
    if session is None:
        return _httpx_sync(self, request)
    method, url, body = request.method, str(request.url), request.read()
    found = session.http_lookup(method, url, body)
    if found is not None:
        return _to_httpx(found)
    response = _httpx_sync(self, request)
    if not session.records_http():
        return response
    try:
        response.read()
    finally:
        response.close()
    raw = RawResponse(response.status_code, dict(response.headers), response.content)
    return _to_httpx(session.http_record(method, url, body, raw))


async def _async_handle(self: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
    session = _active
    if session is None:
        return await _httpx_async(self, request)
    method, url, body = request.method, str(request.url), await request.aread()
    found = session.http_lookup(method, url, body)
    if found is not None:
        return _to_httpx(found)
    response = await _httpx_async(self, request)
    if not session.records_http():
        return response
    try:
        await response.aread()
    finally:
        await response.aclose()
    raw = RawResponse(response.status_code, dict(response.headers), response.content)
    return _to_httpx(session.http_record(method, url, body, raw))


def _pool_url(pool: HTTPConnectionPool, url: str) -> str:
    if url.startswith(("http://", "https://")):
        return url
    default_port = 443 if pool.scheme == "https" else 80
    port = "" if pool.port in (None, default_port) else f":{pool.port}"
    return f"{pool.scheme}://{pool.host}{port}{url}"


def _to_urllib3(raw: RawResponse, method: str, preload: bool) -> HTTPResponse:
    headers = dict(raw.headers)
    headers["content-length"] = str(len(raw.body))
    return HTTPResponse(
        body=io.BytesIO(raw.body),
        headers=headers,
        status=raw.status,
        preload_content=preload,
        decode_content=False,
        request_method=method,
    )


def _urlopen(
    self: HTTPConnectionPool,
    method: str,
    url: str,
    body: Any = None,
    headers: Any = None,
    *args: Any,
    **kwargs: Any,
) -> Any:
    # The logs (LOG_DESTINATION=elastic) go on while a test runs, as they do around it.
    session = None if shipping_logs.get() else _active
    # urlopen calls itself to retry and to follow a redirect: only the outer call counts.
    if session is None or getattr(_local, "in_urlopen", False):
        return _urllib3_urlopen(self, method, url, body, headers, *args, **kwargs)
    verb = method.upper()
    full_url = _pool_url(self, url)
    given: Any = body  # narrowed below; `body` itself goes on to urllib3 untouched
    if isinstance(given, str):
        sent: Optional[bytes] = given.encode("utf-8")
    else:
        sent = bytes(given) if isinstance(given, (bytes, bytearray)) else None
    preload = bool(kwargs.get("preload_content", True))
    found = session.http_lookup(verb, full_url, sent)
    if found is not None:
        return _to_urllib3(found, verb, preload)
    if not session.records_http():
        return _urllib3_urlopen(self, method, url, body, headers, *args, **kwargs)
    _local.in_urlopen = True
    try:
        response = _urllib3_urlopen(
            self, method, url, body, headers, *args, **{**kwargs, "preload_content": False}
        )
        try:
            data = response.read(decode_content=True)
        finally:
            response.release_conn()
    finally:
        _local.in_urlopen = False
    raw = RawResponse(response.status, {k: v for k, v in response.headers.items()}, data)
    return _to_urllib3(session.http_record(verb, full_url, sent, raw), verb, preload)


def _wrap_fetch(original: Callable[..., Any]) -> Callable[..., Any]:
    def fetch(self: Any, *args: Any, **kwargs: Any) -> Any:
        session = _active
        if session is None or _in_fetch.get():
            return original(self, *args, **kwargs)
        token = _in_fetch.set(True)
        try:
            if id(self) in session.main_sources:
                # The job's own source: let it run, and keep what it returned.
                records = materialize_fetch(original(self, *args, **kwargs), self)
                session.main_fetches[id(self)] = records
                return records
            return session.source_fetch(
                self, lambda: materialize_fetch(original(self, *args, **kwargs), self)
            )
        finally:
            _in_fetch.reset(token)

    return fetch


def _wrap_fetch_async(original: Callable[..., Any]) -> Callable[..., Any]:
    async def fetch_async(self: Any, *args: Any, **kwargs: Any) -> Any:
        session = _active
        if session is None or _in_fetch.get():
            return await original(self, *args, **kwargs)
        token = _in_fetch.set(True)
        try:
            if id(self) in session.main_sources:
                records = materialize_fetch(await original(self, *args, **kwargs), self)
                session.main_fetches[id(self)] = records
                return records

            async def fetch() -> List[Any]:
                return materialize_fetch(await original(self, *args, **kwargs), self)

            return await session.source_fetch_async(self, fetch)
        finally:
            _in_fetch.reset(token)

    return fetch_async


class Patch(NamedTuple):
    """One method a session puts itself in front of."""

    owner: type
    attribute: str
    replacement: Any


def _patch(owner: type, attribute: str, replacement: Any) -> None:
    """Replace a method until the session ends, which puts back what was there."""
    _patched[(owner, attribute)] = owner.__dict__[attribute]
    setattr(owner, attribute, replacement)


def _all_subclasses(cls: type) -> Iterator[type]:
    for sub in cls.__subclasses__():
        yield sub
        yield from _all_subclasses(sub)


def patch_sources() -> None:
    """Intercept ``fetch`` on every source class defined so far.

    Called when a session starts and again before each job, so a source class
    created in between (one defined in the test) is covered too.
    """
    with _install_lock:
        if _active is None:
            return
        for cls in _all_subclasses(BaseSource):
            for attr in _SOURCE_FETCH_METHODS:
                if (cls, attr) in _patched or attr not in cls.__dict__:
                    continue
                wrap = _wrap_fetch_async if attr == "fetch_async" else _wrap_fetch
                _patch(cls, attr, wrap(cls.__dict__[attr]))


def _client_patches() -> List[Patch]:
    """What stands in for each client, for those that are installed at all."""
    patches = [
        Patch(httpx.HTTPTransport, "handle_request", _sync_handle),
        Patch(httpx.AsyncHTTPTransport, "handle_async_request", _async_handle),
        Patch(HTTPConnectionPool, "urlopen", _urlopen),
        Patch(AIOKafkaClient, "bootstrap", _kafka_connect),
    ]
    for name in ("aiohttp_layer", "rabbitmq_layer"):
        try:
            layer = importlib.import_module(f"reflowfy.testing.{name}")
        except ImportError:  # without the client there is nothing to patch
            continue
        patches.append(layer.PATCH)
    return patches


@contextmanager
def activate(session: Session) -> Generator[Session, None, None]:
    """Put ``session`` between the pipeline and the outside world.

    One at a time: a run started inside an active session (``run_pipeline`` under
    the ``mock_http`` fixture) uses that session instead of starting its own.
    """
    global _active
    with _install_lock:
        if _active is not None:
            raise RuntimeError("a reflowfy.testing session is already active")
        _active = session
        for patch in _client_patches():
            _patch(*patch)
        connected.connection_guard = _guard_connection
    patch_sources()
    try:
        yield session
    finally:
        with _install_lock:
            _active = None
            connected.connection_guard = None
            for (cls, attr), original in _patched.items():
                setattr(cls, attr, original)
            _patched.clear()


@contextmanager
def session_in_use(mode: str) -> Generator[Session, None, None]:
    """The active session, or one of ``mode`` that ends with the block."""
    active = current_session()
    if active is not None:
        yield active
        return
    with activate(Session(mode)) as session:
        yield session


@contextmanager
def mock_network(allow_network: bool = False) -> Generator[Session, None, None]:
    """A session for a hand-written test, outside pytest.

    Example:
        >>> with mock_network() as net:
        ...     net.http.get("https://geo.internal/ip/1.2.3.4", json={"country": "IL"})
        ...     result = run_pipeline("users", records=[{"ip": "1.2.3.4"}])
    """
    with activate(Session("passthrough" if allow_network else "replay")) as session:
        yield session
