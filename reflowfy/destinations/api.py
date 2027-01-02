"""API destination for webhooks and REST endpoints."""

import asyncio
import functools
import hashlib
import json
import logging
import os
import re
import ssl
from contextvars import ContextVar
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Union,
    cast,
)
from urllib.parse import quote, urlsplit

import httpx

from reflowfy.core.async_utils import for_each_concurrently
from reflowfy.core.http_errors import (
    describe_response,
    is_permanent,
    log_response_body,
    retry_after_seconds,
)
from reflowfy.core.record_rate import pay_once
from reflowfy.core.retry import destination_defaults, retry_async
from reflowfy.destinations.delivered import in_one_send, still_to_send
from reflowfy.core.record_templates import (
    PLACEHOLDER,
    RecordAt,
    TemplateError,
    fill,
    fill_value,
    has_placeholders,
)
from reflowfy.destinations.base import RetryConfig
from reflowfy.destinations.connected import ConnectedDestination
from reflowfy.destinations.record_fields import (
    Body,
    computed,
    encode_body,
    payload_of,
    record_body,
    record_headers,
)
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.http_auth import build_auth_headers, check_auth_type, with_query
from reflowfy.observability.logging import get_logger
from reflowfy.core.health import log_unhealthy, note_unhealthy

logger = get_logger(__name__)

ApiHeadersFn = Callable[[Any], Optional[Mapping[str, str]]]
"""Per-record request headers: called with each record, returns that request's headers."""

ApiBodyFn = Callable[[Any], Any]
"""Per-record request body: called with each record, returns what that request sends."""

ApiHeaders = Union[Mapping[str, str], ApiHeadersFn]
"""What ``api_destination(headers=...)`` takes: a mapping (``{field}`` templates allowed
in per-record mode) or, in per-record mode, a function of the record."""


# (method, host) already warned about for sending no body, so a webhook that means it
# logs once per process, not once per job.
_warned_no_body: Set[str] = set()


def _refuse_placeholders(
    url: str, params: Optional[Dict[str, Any]], headers: Mapping[str, str]
) -> None:
    """``ValueError`` for a ``{field}`` nothing will fill: without ``per_record`` there is
    no record to fill it from, and it was sent to the server as written."""
    given = [("url", url)]
    given += [(f"params[{name!r}]", value) for name, value in (params or {}).items()]
    given += [(f"headers[{name!r}]", value) for name, value in headers.items()]
    for where, value in given:
        found = PLACEHOLDER.search(value) if isinstance(cast(object, value), str) else None
        if found:
            raise ValueError(
                f"api_destination: {where} has the placeholder {found.group()}, which is "
                "filled from each record: it needs per_record=True"
            )


TOTAL_TIMEOUT_FACTOR = 5
"""A request may take at most this many ``timeout``\\ s in all, its answer read.

httpx applies ``timeout`` to each step on the socket: connecting, a proxy's CONNECT, the
TLS handshake, writing the body, and each read of the answer. The first four and the wait
for the answer's first bytes fit in five, so a slow upload that ``timeout`` allows is
never cut short here; only an answer that trickles in is (each read of it succeeds, so
nothing else ever ends it).
"""

HEALTH_PROBE_TIMEOUT = 5.0
"""Seconds each step of a health probe may take."""

HEALTH_PROBE_DEADLINE = 10.0
"""Seconds one health probe may take in all."""


_OWNER = "api_destination"


def _full_url(url: str, params: Optional[Dict[str, Any]]) -> str:
    """:func:`with_query`, a URL that is not valid being a request never worth a retry."""
    try:
        return with_query(url, params)
    except ValueError as e:
        raise PermanentDestinationError("api", f"Invalid request: {e}", e) from None


class _Request(NamedTuple):
    """One request, fully built before anything is sent."""

    url: str  # with the query parameters
    body: Optional[Body]
    headers: Optional[Dict[str, str]]


#: What no HTTP header value may hold (a tab may be in one). httpx refuses it only when the
#: request goes out, after the records before it were sent.
_NOT_IN_A_HEADER = re.compile(r"[\x00-\x08\x0a-\x1f\x7f]")
#: What HTTP allows in a header's name.
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")


def wire_headers(headers: Mapping[str, str]) -> Dict[bytes, bytes]:
    """Headers as the bytes httpx sends, a value encoded as UTF-8.

    httpx encodes a ``str`` value as ASCII, so ``"café"`` raised ``UnicodeEncodeError``
    before the request left — failing the health check, and (as an "unexpected error")
    being retried. HTTP header values are bytes; UTF-8 is what servers expect, and it
    leaves an ASCII value as it was.
    """
    return {name.encode("utf-8"): value.encode("utf-8") for name, value in headers.items()}


# The answers (status and headers) the request running in this context has received, kept
# by the client's response hook: httpx drops them when reading the body then fails.
_answers: ContextVar[Optional[List[httpx.Response]]] = ContextVar(
    "reflowfy_api_answers", default=None
)


async def _keep_answer(response: httpx.Response) -> None:
    answers = _answers.get()
    if answers is not None:
        answers.append(response)


async def _answered(
    call: Awaitable[httpx.Response], deadline: Optional[float]
) -> Tuple[httpx.Response, Optional[Exception]]:
    """The answer to ``call``, and what broke its body, if anything did.

    The status is the server's decision, already made when the body stalls, is cut off or
    cannot be decoded. Without an answer the error is raised, a call over ``deadline``
    seconds as ``httpx.ReadTimeout``.
    """
    answers: List[httpx.Response] = []
    token = _answers.set(answers)
    try:
        return await asyncio.wait_for(call, deadline), None
    except Exception as e:
        if answers:
            return answers[-1], e
        if isinstance(e, asyncio.TimeoutError):
            raise httpx.ReadTimeout(f"no complete answer within {deadline:g}s") from None
        raise
    finally:
        _answers.reset(token)


@functools.lru_cache(maxsize=4)
def _ssl_context(cert_file: Optional[str], cert_dir: Optional[str]) -> ssl.SSLContext:
    """httpx's default TLS settings, loaded once per process and CA setting.

    Loading the CA bundle costs ~20 ms on the event loop and ~1.3 MB, per client. The
    arguments are what ``httpx.create_ssl_context`` reads from the environment.
    """
    return httpx.create_ssl_context()


def _as_text(value: Any) -> str:
    """A ``{field}`` in a query or a header, as httpx writes a query parameter's value:
    ``true``/``false``, nothing for None. A dict or list has no such text."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list, tuple)):
        raise ValueError(f"is a {type(cast(object, value)).__name__}, not a scalar")
    return str(value)


def _path_value(value: Any) -> str:
    """A ``{field}`` of a URL's host or path, URL-encoded."""
    if value is None:
        raise ValueError("is None")
    text = _as_text(value)
    if not text:
        raise ValueError("is empty")  # /users/{id} would write to /users/
    return quote(text, safe="")


def _host_has_placeholder(url: str) -> bool:
    _, found, rest = url.partition("://")
    return has_placeholders(re.split("[/?#]", rest if found else url, maxsplit=1)[0])


def origin(url: str) -> str:
    """``scheme://host[:port]`` of ``url``: no credentials, path or query (they can hold
    tokens and record values). A URL that cannot be parsed shows as ``(invalid URL)``."""
    try:
        parsed = httpx.URL(url.split("{", 1)[0])
    except Exception:
        return "(invalid URL)"
    if not parsed.host:
        return "(invalid URL)"
    # netloc: host and port only, an IPv6 address in its brackets.
    return f"{parsed.scheme}://{parsed.netloc.decode('ascii')}"


class ApiDestination(ConnectedDestination[httpx.AsyncClient]):
    """
    API destination for sending data to webhooks and REST endpoints.

    The request ``body`` is sent verbatim — build it yourself in
    ``define_destination(records, runtime_params)``. A ``dict``/``list`` is sent
    as JSON (``Content-Type: application/json``); a ``str`` or ``bytes`` is sent
    as a raw body (set your own ``Content-Type`` via ``headers``). ``body=None``
    sends a request with no body. Each ``send()`` issues exactly one request.

    With ``per_record=True`` it works like the Kafka destination instead: one
    request per record, the record itself as the body (or only
    ``record[body_field]`` when ``body_field`` is set and present on the record, or
    what ``body`` says: a function of the record, or one value for every request),
    and ``{field}`` placeholders in ``url`` filled from each record
    (URL-encoded), e.g. ``url="https://api.example.com/users/{user_id}"``.
    Query parameters are per record too: ``{field}`` placeholders in ``params``
    values are filled the same way, and ``params_field="query"`` merges the dict
    in ``record["query"]`` over ``params`` (and leaves that field out of the
    body), and so are headers: ``{field}`` in a ``headers`` value, or a function
    of the record. Up to 16 requests are in flight at once (``TRANSFORM_CONCURRENCY``,
    or a ``@destination(per_record=True)``'s ``concurrency``).

    Supports:
    - Configurable authentication (Bearer, API key, Basic)
    - URL query parameters
    - Timeout configuration
    - Custom headers
    """

    mocked_by_its_client = True

    def __init__(
        self,
        url: str,
        method: str = "POST",
        headers: Optional[ApiHeaders] = None,
        auth_type: Optional[str] = None,
        auth_token: Optional[str] = None,
        timeout: float = 30.0,
        params: Optional[Dict[str, Any]] = None,
        body: Union[ApiBodyFn, object, None] = None,
        retry_config: Optional[RetryConfig] = None,
        health_check_enabled: bool = True,
        per_record: bool = False,
        params_field: Optional[str] = None,
        body_field: Optional[str] = None,
    ):
        """
        Initialize API destination.

        Args:
            url: Target URL.
            method: HTTP method (POST, PUT, PATCH).
            headers: Custom headers. In per-record mode a value may hold ``{field}``
                placeholders filled from each record (``{"X-Tenant": "{tenant}"}``),
                or ``headers`` may be a function called with each record that returns
                that request's headers (or None). A missing field, or a function that
                raises, fails the job before its first request.
            auth_type: ``"bearer"``, ``"apikey"``, or ``"basic"``.
            auth_token: Credential. For ``"basic"`` pass ``"user:password"``.
            timeout: Seconds each step of a request may take: connecting, sending the
                body, each read of the answer. A whole request may take at most five
                times that (:data:`TOTAL_TIMEOUT_FACTOR`), so an answer that trickles in
                cannot hold the job for ever.
            params: URL query parameters appended to every request. In
                per-record mode a value may hold ``{field}`` placeholders filled
                from each record: ``"{field}"`` alone passes the record's value
                as is (a list repeats the parameter), anything else is
                formatted as text, e.g. ``{"v": "{version}", "q": "id:{id}"}``.
                A missing field fails the job. Values are URL-encoded by httpx.
            body: Request body sent verbatim. ``dict``/``list`` → JSON;
                ``str``/``bytes`` → raw body (set ``Content-Type`` via
                ``headers``). ``None`` sends no body. In per-record mode it replaces
                the record as the body: a function called with each record
                (``lambda record: record["x"]``; ``None`` from it sends no body), or a
                value every request sends as it is (``{field}`` in it is not filled).
                A function that raises fails the job before its first request. It may be
                called more than once for a record, so it must not change it.
            retry_config: Optional retry configuration.
            health_check_enabled: Enable/disable destination health check.
            per_record: Send one request per record, with the record as the
                body (unless ``body`` or ``body_field`` says otherwise) and
                ``{field}`` placeholders in ``url`` filled from it.
            params_field: Per-record mode only. Name of a record field holding a
                dict of query parameters for that record's request, merged over
                ``params`` (the record wins on a shared key; a ``None`` value
                removes the parameter). The field is not sent in the body. A
                record without the field uses ``params`` alone; a field that is
                not a dict fails the job.
            body_field: Per-record mode only. When set and present on a dict
                record, only that field's value is sent as the body (instead
                of the whole record). Records missing the field, or non-dict
                records, are sent unchanged (minus ``params_field``). Cannot be
                combined with ``body``.
        """
        headers_fn: Optional[ApiHeadersFn] = None
        static_headers: Dict[str, str] = {}
        if callable(headers):
            if not per_record:
                raise ValueError(
                    "api_destination: a headers function needs per_record=True "
                    "(without it there is no single record to call it with)"
                )
            headers_fn = headers
        elif headers is not None:
            static_headers = dict(headers)
            for name, value in cast(Dict[Any, Any], static_headers).items():
                if not isinstance(name, str) or not isinstance(value, str):
                    raise TypeError(
                        f"api_destination: header {name!r} must map str to str, got "
                        f"{type(value).__name__}"
                    )
        if callable(body) and not per_record:
            raise ValueError(
                "api_destination: a body function needs per_record=True "
                "(without it there is no single record to call it with)"
            )
        if body is not None and body_field is not None:
            raise ValueError("api_destination: pass body= or body_field=, not both")
        if body_field is not None and not per_record:
            raise ValueError("api_destination: body_field= requires per_record=True")
        if params_field is not None and not per_record:
            raise ValueError("api_destination: params_field= requires per_record=True")
        if not per_record:
            _refuse_placeholders(url, params, static_headers)
        if params_field is not None and params_field == body_field:
            raise ValueError("api_destination: params_field= and body_field= must differ")
        if body is not None and method.upper() in ("GET", "HEAD"):
            # Many servers drop or refuse it, so it was a silent mistake.
            raise ValueError(
                f"api_destination: method={method.upper()} sends no body; pass the values "
                "as params= or use POST/PUT/PATCH"
            )
        check_auth_type(auth_type)
        _check_timeout(timeout)
        config = {
            "url": url,
            "method": method.upper(),
            "headers": static_headers,
            "auth_type": auth_type,
            "auth_token": auth_token,
            "timeout": timeout,
            "params": params,
            "body": None if callable(body) else body,
            "health_check_enabled": health_check_enabled,
            "per_record": per_record,
            "body_field": body_field,
            "params_field": params_field,
        }
        super().__init__(config, retry_config)
        # A record rate limit: one token per request; a single batch request cannot follow one.
        self.record_pacing = "per_request" if per_record else "refuse"
        # Without per_record the body is the request, whatever records it is sent for.
        self.sends_its_records = per_record
        # A function is not config: its repr is an address (like Kafka's headers=).
        self._headers_fn = headers_fn
        self._body_fn: Optional[ApiBodyFn] = body if callable(body) else None
        self._client_replaced = False
        self._body_error_logged = False

    def _client_headers(self) -> Dict[str, str]:
        """Headers every request carries: the static ones, plus auth.

        In per-record mode a header with a ``{field}`` placeholder is per request
        instead (see :meth:`_build_requests`).
        """
        static: Dict[str, str] = self.config["headers"]
        if self.config.get("per_record"):
            static = {k: v for k, v in static.items() if not has_placeholders(v)}
        return build_auth_headers(
            static, self.config.get("auth_type"), self.config.get("auth_token")
        )

    def _connection_key(self) -> str:
        """Same key, same client: the host, plus everything the client is built with."""
        url = httpx.URL(self.config["url"].split("{", 1)[0])
        return "http:" + json.dumps(
            [
                f"{url.scheme}://{url.netloc.decode('ascii')}",
                self._client_headers(),
                self.config["timeout"],
            ],
            sort_keys=True,
        )

    async def _open(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            headers=wire_headers(self._client_headers()),
            timeout=self.config["timeout"],
            # The first job to reach a host builds the client every later one shares, so
            # no job's size may limit it: requests in flight are capped by each job.
            limits=httpx.Limits(max_connections=None, max_keepalive_connections=None),
            verify=_ssl_context(os.getenv("SSL_CERT_FILE"), os.getenv("SSL_CERT_DIR")),
            # Accepts none: a session cookie one record's credentials were given would go
            # out with the next record's, and the server may follow the cookie.
            cookies=CookieJar(DefaultCookiePolicy(allowed_domains=[])),
            event_hooks={"response": [_keep_answer]},
        )

    @staticmethod
    async def _close_connection(connection: httpx.AsyncClient) -> None:
        await connection.aclose()

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Send to the API endpoint.

        By default the body is ``config["body"]`` verbatim in a single request;
        ``records``/``metadata`` are accepted for interface compatibility but
        the body is authored by the user in ``define_destination``. With
        ``per_record`` each record is sent in its own request instead.

        Raises:
            DestinationError: If a request fails.
            ValueError: If a per-record URL names a field a record lacks.
        """
        if self.config.get("per_record"):
            await self._send_per_record(records, metadata)
            return
        if self.config.get("body") is None and records:
            self._warn_no_body(len(records))
        # In a thread: encoding a large body takes seconds.
        await self._request(await asyncio.to_thread(self._build_request))

    def _build_request(self) -> _Request:
        """The one request of a job, without ``per_record``."""
        try:
            given = self.config.get("body")
            body = None if given is None else encode_body(given)
        except (TypeError, ValueError) as e:
            # The type only: the message can hold record values.
            raise PermanentDestinationError("api", f"Invalid request: {type(e).__name__}", e)
        return _Request(_full_url(self.config["url"], self.config.get("params")), body, None)

    def _warn_no_body(self, count: int) -> None:
        """Say once that the job's records are not in the request: a forgotten ``body=`` or
        ``per_record=True`` looked like a delivery."""
        method, host = self.config["method"], origin(self.config["url"])
        if method not in ("POST", "PUT", "PATCH") or f"{method} {host}" in _warned_no_body:
            return
        _warned_no_body.add(f"{method} {host}")
        logger.warning(
            "api_destination: %s to %s has no body, so the job's %d record(s) are not sent; "
            "pass body= or per_record=True (fine if the request is only a trigger)",
            method,
            host,
            count,
            extra={"event": "api_request_without_body", "records_count": count},
        )

    async def _send_per_record(
        self, records: List[Any], metadata: Optional[Dict[str, Any]] = None
    ) -> None:
        """One request per record, many in flight; the first failure stops the rest.

        Every request is built first, body included (in a thread: a large job takes
        seconds), so a record whose request cannot be built fails the job (a ValueError,
        not retried) before anything is sent.

        Each request has its own retries (``retry_config``): shared by the whole job,
        three attempts were used up by three records' one-off errors, however many records
        the job had. Once a request has failed for good no new one starts, and those
        waiting (for a token, a slot or a retry) stop; the ones on the wire finish, since
        cancelling one the server already got would leave it unmarked. Then the first
        failure is raised.
        """
        requests = await asyncio.to_thread(self._build_requests, records)
        total = len(requests)
        concurrency = self._concurrency()
        # A bare send() is one attempt: send_with_retry is what retries.
        retry = self.retry_config if in_one_send(self) else None
        pending = still_to_send(self, total, _OWNER)

        failures: List[DestinationError] = []
        # The tasks whose request is not on the wire right now, which a failure may stop.
        waiting: Set["asyncio.Task[Any]"] = set()
        stopped: Set["asyncio.Task[Any]"] = set()
        tried: Set[int] = set()
        retried: Set[int] = set()

        async def deliver(index: int, task: "asyncio.Task[Any]") -> None:
            # The record rate limit, if any: one token per request, its first attempt only.
            await pay_once(index)

            async def attempt() -> bool:
                """Whether the record was written; False: no longer worth trying again."""
                # A record destination's limit covers all its destinations together.
                async with self._request_slot():
                    (retried if index in tried else tried).add(index)
                    waiting.discard(task)
                    try:
                        await self._request(requests[index])
                    except DestinationError:
                        if not failures:
                            raise
                        return False  # another failed meanwhile: the job fails with that
                    finally:
                        waiting.add(task)
                return True

            written = await retry_async(
                attempt,
                retry,
                step=f"destination:{type(self).__name__}",
                defaults=destination_defaults,
                log_level=logging.DEBUG,  # per record; summed up below
            )
            waiting.discard(task)
            if not written:
                return
            await self._acknowledged(records, [index], metadata)

        async def send_one(_: int, index: int) -> None:
            if failures:
                return
            task = cast("asyncio.Task[Any]", asyncio.current_task())
            waiting.add(task)
            try:
                await deliver(index, task)
            except asyncio.CancelledError:
                if task not in stopped:
                    raise
            except DestinationError as e:
                # Say which record, not what it held (URL and body are record data).
                # Same class and Retry-After: a 404 stays permanent.
                failure = type(e)(
                    "api",
                    f"record {index + 1} of {total}: {e.reason}",
                    e.original_error,
                    retry_after=e.retry_after,
                )
                failure.__cause__ = e
                if retry is not None:
                    failure.retried_by = self
                failures.append(failure)
                waiting.discard(task)
                stopped.update(waiting)
                for waiter in waiting:
                    waiter.cancel()
            finally:
                waiting.discard(task)

        try:
            await for_each_concurrently(pending, concurrency, send_one)
        finally:
            if retried:
                logger.info(
                    "api_destination: %d of %d requests were retried",
                    len(retried),
                    total,
                    extra={
                        "event": "api_requests_retried",
                        "requests": total,
                        "requests_retried": len(retried),
                    },
                )
        if failures:
            raise failures[0]
        logger.debug(
            "Sent %d per-record requests (concurrency %d)",
            total,
            concurrency,
            extra={
                "event": "api_per_record_sent",
                "requests": total,
                "concurrency": concurrency,
            },
        )

    def check_messages(self, records: List[Any]) -> None:
        if self.config.get("per_record"):
            self._build_requests(records)
        else:
            self._build_request()

    def record_place(self, record: Any) -> Optional[str]:
        """A digest of the body a function makes: two destinations on one URL that send
        different parts of a record are two writes, and their config is the same. As for a
        ``body`` value, which is config: what is sent counts, in any order of its keys."""
        if self._body_fn is None or self.dedup_identity is not None:
            return None
        try:
            payload = self._body_fn(record)
            if payload is None:
                return "no body"
            # What the send would write, or refuse: then only its keys are put in order.
            body = encode_body(payload)
            sent = body.encoded()
            if body.is_json:
                sent = json.dumps(json.loads(sent), sort_keys=True).encode()
        except Exception:  # the send says it, with the record's position
            return None
        # 1 goes out as JSON and "1" as text: the same bytes, two requests.
        return f"{'json' if body.is_json else 'text'} {hashlib.sha256(sent).hexdigest()}"

    def _record_payload(self, record: Any, at: RecordAt) -> Any:
        """What ``record``'s request sends, before encoding; None: no body."""
        if self._body_fn is not None:
            return computed(self._body_fn, record, what="body", at=at)
        if self.config.get("body") is not None:
            return self.config["body"]
        payload = payload_of(record, self.config.get("body_field"))
        params_field = self.config.get("params_field")
        if params_field and payload is record and isinstance(record, dict):
            # The field is request metadata, not part of the record sent.
            fields = cast(Dict[str, Any], record)
            return {k: v for k, v in fields.items() if k != params_field}
        return payload

    def _build_requests(self, records: List[Any]) -> List[_Request]:
        params_field = self.config.get("params_field")
        total = len(records)
        requests: List[_Request] = []
        for index, record in enumerate(records):
            at = RecordAt(_OWNER, index, total)
            payload = self._record_payload(record, at)
            keep = self._body_fn is not None and not _is_part_of(record, payload)
            requests.append(
                _Request(
                    # The body first: a record with two faults is told of that one.
                    body=None if payload is None else record_body(payload, at=at, keep=keep),
                    url=_full_url(self._record_url(record, at), self._record_params(record, at)),
                    headers=self._record_headers(record, at),
                )
            )
        if (
            params_field
            and records
            and not any(isinstance(r, dict) and params_field in r for r in records)
        ):
            # A params_field is a top-level key: one nested under "data" (mock_source,
            # TypedRecord) was ignored without a word.
            logger.warning(
                "api_destination: params_field %r is on none of the %d records; no "
                "query params were taken from them (it is a top-level key, not a path)",
                params_field,
                total,
                extra={"event": "api_params_field_unmatched", "records": total},
            )
        return requests

    def _record_url(self, record: Any, at: RecordAt) -> str:
        """``config["url"]`` filled from ``record``, still naming the resource it was written for.

        A None, ``.`` or ``..`` in the path would write somewhere else: ``/users/{id}/notes``
        became ``/users/None/notes``, or ``/notes`` once the client resolved the dots.
        """
        template: str = self.config["url"]
        if "{" not in template:
            return template

        def filled(text: str, encode: Callable[[Any], str]) -> str:
            return fill(text, record, what="url", at=at, encode=encode)

        path, mark, query = template.partition("?")
        path_url = filled(path, _path_value)
        # Values are encoded ("/" too), so the segments are the template's own.
        for written, segment in zip(path.split("/"), path_url.split("/")):
            if segment in (".", "..") and segment != written:
                raise TemplateError(
                    f"api_destination: url path segment {written} is {segment!r} on {at}, "
                    "which would change the path"
                )
        return path_url + mark + filled(query, lambda value: quote(_as_text(value), safe=""))

    def _record_headers(self, record: Any, at: RecordAt) -> Optional[Dict[str, str]]:
        """This request's own headers: the function's, or the filled templates."""
        templates: Dict[str, str] = {
            k: v for k, v in self.config["headers"].items() if has_placeholders(v)
        }
        own: Dict[str, str] = record_headers(
            record, self._headers_fn, templates, at=at, check=_check_header, encode=_as_text
        )
        # A space at either end is not part of the value in HTTP, and the client refuses it.
        own = {name: value.strip(" \t") for name, value in own.items()}
        for name, value in own.items():
            if not _HEADER_NAME.fullmatch(name):  # a name can be made from a record too
                raise ValueError(
                    f"api_destination: a header name on {at} holds a character HTTP does not "
                    "allow in one"
                )
            if _NOT_IN_A_HEADER.search(value):
                raise ValueError(
                    f"api_destination: header {name!r} on {at} holds a line break or another "
                    "control character, which HTTP does not allow"
                )
        return own or None

    def _record_params(self, record: Any, at: RecordAt) -> Optional[Dict[str, Any]]:
        """``config["params"]`` with placeholders filled, then ``record[params_field]`` over it."""
        static: Optional[Dict[str, Any]] = self.config.get("params")
        fields = cast(Dict[str, Any], record) if isinstance(record, dict) else {}
        params: Optional[Dict[str, Any]] = None
        if static is not None:
            params = {
                name: fill_value(value, record, what=f"params[{name!r}]", at=at, encode=_as_text)
                for name, value in static.items()
            }

        params_field: Optional[str] = self.config.get("params_field")
        if params_field and params_field in fields:
            own = fields[params_field]
            if own is not None and not isinstance(own, dict):
                raise ValueError(
                    f"api_destination: params_field {params_field!r} on {at} must be a dict of "
                    f"query parameters, got {type(own).__name__}"
                )
            merged = dict(params or {})
            for name, value in cast(Dict[str, Any], own or {}).items():
                if value is None:
                    merged.pop(str(name), None)
                else:
                    merged[str(name)] = value
            params = merged if own is not None else params
        for name, value in (params or {}).items():
            _check_query_value(name, value, at)
        return params

    async def _request(self, request: _Request) -> None:
        """Issue one request, built and encoded already.

        The status decides. A 2xx is written even when its body then stalls, is cut off
        or cannot be decoded: sending the record again would write it twice.

        Raises:
            PermanentDestinationError: a redirect, or a 4xx other than 408/425/429 (not retried).
            DestinationError: any other failure; a 429/503 carries its Retry-After.
        """
        client = await self._connection()
        # Only this request's own; the client has the rest.
        own = dict(request.headers or {})
        body = request.body
        if (
            body is not None
            and body.is_json
            and not any(name.lower() == "content-type" for name in (*self.config["headers"], *own))
        ):
            own["Content-Type"] = "application/json"
        extra: Dict[str, Any] = {"headers": wire_headers(own)} if own else {}
        content = body.content if body is not None else None
        if body is not None and content is None:
            content = await asyncio.to_thread(body.encoded)
        timeout: Optional[float] = self.config["timeout"]
        try:
            response, body_error = await _answered(
                client.request(
                    self.config["method"],
                    request.url,
                    content=content,
                    **extra,
                ),
                None if timeout is None else timeout * TOTAL_TIMEOUT_FACTOR,
            )
            response.raise_for_status()
            if body_error is not None and not self._body_error_logged:
                self._body_error_logged = True  # once per job, not per record
                logger.warning(
                    "API destination %s answered HTTP %d but its body could not be read (%s): "
                    "counted as written",
                    origin(request.url),
                    response.status_code,
                    type(body_error).__name__,
                    extra={
                        "event": "api_response_body_error",
                        "status_code": response.status_code,
                        "error_type": type(body_error).__name__,
                    },
                )
        except httpx.HTTPStatusError as e:
            # The status, type and size — never the body, which can echo the request
            # (record values) and be any size. It goes to a debug log, truncated.
            response = e.response
            log_response_body(logger, response, "api_destination")
            message = describe_response(response)
            if is_permanent(response.status_code):
                if response.status_code < 400:
                    raise PermanentDestinationError(
                        "api",
                        f"{message} — not retried: the URL redirects, and redirects are not "
                        "followed (use the address it redirects to)",
                        e,
                    )
                raise PermanentDestinationError(
                    "api",
                    f"{message} — not retried: a 4xx means the request itself was "
                    "rejected (check the URL, payload and credentials)",
                    e,
                )
            raise DestinationError("api", message, e, retry_after=retry_after_seconds(response))
        except (httpx.LocalProtocolError, httpx.UnsupportedProtocol, httpx.InvalidURL) as e:
            # A request httpx refuses to send (a header value with a newline, a URL with
            # no or a wrong scheme) fails the same way every time: not retried, and the
            # type only — httpx quotes the header value, a token or a record value.
            # `from None`: the stored traceback printed httpx's error (and the value) too.
            raise PermanentDestinationError(
                "api", f"Invalid request: {type(e).__name__}", e
            ) from None
        except httpx.RequestError as e:
            if isinstance(e, httpx.TransportError):
                await self._drop_client(client)
            # The type always: a timeout's message is empty ("Request failed: ").
            detail = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            # The host, never the path or query (record values, tokens).
            raise DestinationError("api", f"Request failed: {detail} (to {origin(request.url)})", e)
        except (ValueError, TypeError) as e:
            # A request httpx cannot build (a header it cannot encode, a bad URL) fails the
            # same way every time: not retried. The type only — the message can hold record
            # values.
            raise PermanentDestinationError("api", f"Invalid request: {type(e).__name__}", e)
        except Exception as e:
            raise DestinationError("api", f"Unexpected error: {e}", e)

    async def _drop_client(self, client: httpx.AsyncClient) -> None:
        """After a connection error: the host is probed again, and the client replaced once.

        Once per destination: httpx drops the connection that broke by itself, and every
        replaced client stays open until the job ends. Never one of this destination's own:
        that is closed at once, and its other requests are still using it.
        """
        if self._client_replaced or self._own_pool is not None:
            self._forget_health()
        else:
            self._client_replaced = True
            await self._replace(client)

    health_retry_delay: float = 1.0
    """Seconds between a failed health probe and its one retry."""

    async def health_check(self) -> bool:
        """Check if the API endpoint is accessible.

        One probe per host and client settings (:meth:`health_key`) per worker: a
        healthy result is reused for 30 s by every job. A failed probe is tried once
        more after :attr:`health_retry_delay` before the job fails, so one dropped
        connection does not fail it. A URL whose host holds a ``{field}`` is not probed:
        the host is only known per record.
        """
        if not self.config["health_check_enabled"]:
            return True
        if self.config.get("per_record") and _host_has_placeholder(self.config["url"]):
            logger.debug(
                "API destination host is filled from each record: nothing to probe",
                extra={"event": "health_check_skipped"},
            )
            return True

        async def probe_with_retry() -> bool:
            if await self._probe():
                return True
            await asyncio.sleep(self.health_retry_delay)
            return await self._probe()

        return await self._cached_health(probe_with_retry)

    async def _probe(self) -> bool:
        try:
            client = await self._connection()
            # A per-record URL template is probed up to its first placeholder.
            url = self.config["url"].split("{", 1)[0]
            try:
                response, _ = await _answered(
                    client.head(url, timeout=HEALTH_PROBE_TIMEOUT), HEALTH_PROBE_DEADLINE
                )
            except Exception:
                # Some servers refuse HEAD outright; OPTIONS is the second probe.
                response, _ = await _answered(
                    client.request("OPTIONS", url, timeout=HEALTH_PROBE_TIMEOUT),
                    HEALTH_PROBE_DEADLINE,
                )
            # 501: the server is up and does not implement the probe's method (a stub
            # sink with no HEAD/OPTIONS handler); it used to fail every job.
            if response.status_code < 500 or response.status_code == 501:
                return True
            probed = origin(str(response.request.url))
            # A 5xx used to fail the job with "destination health check failed" alone.
            logger.warning(
                "API destination health check failed: %s %s answered HTTP %d "
                "(a status below 500, or 501, is healthy)",
                response.request.method,
                probed,
                response.status_code,
                extra={
                    "event": "health_check_failed",
                    "status_code": response.status_code,
                    "probe": response.request.method,
                },
            )
            note_unhealthy(
                f"API destination: {response.request.method} {probed} "
                f"answered HTTP {response.status_code}"
            )
            return False
        except Exception as exc:
            return log_unhealthy(logger, f"API destination {origin(self.config['url'])}", exc)

    def span_target(self) -> Dict[str, Any]:
        """The host of the URL as written: a ``{field}`` in it stays a placeholder."""
        return {"host": urlsplit(str(self.config["url"])).hostname}

    def health_key(self) -> Optional[str]:
        """One probe per host (and client settings) per job."""
        return f"{self._connection_key()}|{self.config['health_check_enabled']}"


def _is_part_of(record: Any, payload: Any) -> bool:
    """Whether a body function returned the record, a field of it or of its ``data`` (where
    the built-in sources put a row). That is the record's own, so it need not be held twice
    when it is large; anything else may be one object, filled anew for each record."""
    fields = cast(Dict[str, Any], record) if isinstance(record, dict) else {}
    data = fields.get("data")
    row = cast(Dict[str, Any], data) if isinstance(data, dict) else {}
    parts: List[Any] = [record, *fields.values(), *row.values()]
    return any(payload is part for part in parts)


def _check_header(name: Any, value: Any, at: RecordAt) -> None:
    if not isinstance(name, str) or not isinstance(value, str):
        raise ValueError(f"api_destination: headers on {at} must map str to str")


def _check_query_value(name: str, value: Any, at: RecordAt) -> None:
    """``ValueError`` for a filled ``params`` value httpx would send as a Python repr.

    ``params={"v": "{version}"}`` with a dict ``version`` sent ``v={'a': 1}``.
    """
    items: List[object] = (
        list(cast(List[object], value)) if isinstance(value, (list, tuple)) else [value]
    )
    kinds = [k.__name__ for k in map(type, items) if issubclass(k, (dict, list, tuple))]
    bad = kinds[0] if kinds else None
    if bad is not None:
        raise ValueError(
            f"api_destination: params[{name!r}] on {at} is a "
            f"{bad}; a query parameter is a scalar or a list of scalars "
            "(send it in the body, or JSON-encode it in a transformation)"
        )


def _check_timeout(timeout: object) -> None:
    """``ValueError`` now, in ``define_destination``, for a timeout httpx would refuse.

    It used to be found at the first request, as ``Invalid request: TypeError`` naming
    no option, and that error is permanent: the job failed, never retried.
    """
    number = isinstance(timeout, (int, float)) and not isinstance(timeout, bool)
    if not (timeout is None or (number and cast(float, timeout) > 0)):
        raise ValueError(
            f"api_destination: timeout= must be a number of seconds > 0 (or None for "
            f"none); got {type(timeout).__name__} {timeout!r}"
        )


def api_destination(
    url: str,
    method: str = "POST",
    headers: Optional[ApiHeaders] = None,
    auth_type: Optional[str] = None,
    auth_token: Optional[str] = None,
    timeout: float = 30.0,
    params: Optional[Dict[str, Any]] = None,
    body: Union[ApiBodyFn, object, None] = None,
    retry_config: Optional[RetryConfig] = None,
    health_check_enabled: bool = True,
    dedup_identity: Optional[Any] = None,
    per_record: bool = False,
    params_field: Optional[str] = None,
    body_field: Optional[str] = None,
) -> ApiDestination:
    """
    Factory function for API destination.

    Build the body in ``define_destination(records, runtime_params)``::

        def define_destination(self, records, runtime_params):
            body = {"events": records, "tenant": runtime_params["tenant"]}
            return api_destination(url="https://api.example.com/ingest", body=body,
                                   auth_type="basic", auth_token="user:pass")

    With ``enable_duplicate_records=False`` the destination's whole config, body included,
    is part of every record's dedup hash ("where this record is written"). If the body
    carries the records themselves, or something that changes on every run (a timestamp,
    a request id), pass ``dedup_identity`` — any JSON-able value naming the real target,
    e.g. ``{"url": url, "tenant": tenant}`` — so dedup can match.

    Or send each record on its own, like ``kafka_destination``::

        def define_destination(self, records, runtime_params):
            return api_destination(
                url="https://api.example.com/users/{user_id}",  # filled per record
                method="PUT",
                per_record=True,
                body=lambda record: record["payload"],  # optional: not the whole record
                headers={"X-Tenant": "{tenant}"},  # optional: per-record headers
            )

    Query parameters per record, two ways (they combine)::

        api_destination(
            url="https://api.example.com/users/{user_id}",
            per_record=True,
            params={"tenant": runtime_params["tenant"],  # same for every record
                    "version": "{version}"},             # from record["version"]
            params_field="query",  # record["query"] = {"dry_run": "true"} → merged in,
        )                          # and "query" is left out of the body

    Per-record mode needs no ``dedup_identity``, unless ``body=`` holds something that
    changes on every run: what it sends counts there too. Up to 16 requests are in flight at
    once (``TRANSFORM_CONCURRENCY``; inside a ``@destination(per_record=True)`` its
    ``concurrency``), so they may land out of order. Each
    request has ``retry_config``'s attempts to itself, and a record already accepted is not
    sent again within the job. A job that runs again (``job_retry``, ``/retry-failed``)
    sends every record again: make the endpoint idempotent (PUT/upsert) when that matters.
    Every request is built before the first is sent, so a record whose body is not JSON, or
    whose ``None``, ``.`` or ``..`` would change the URL's path, fails the job with nothing
    written.

    Errors: a 4xx other than 408/425/429 raises ``PermanentDestinationError`` and is
    not retried (the request itself is wrong); 5xx, 408/425/429 and connection errors
    are retried, and a 429/503 ``Retry-After`` is waited out, within
    ``retry_config``'s ``min_wait_seconds`` and ``max_wait_seconds``. A 2xx is written, even
    when its body cannot be read. Cookies are never kept. Messages name the status, content
    type and size (``HTTP 404 Not Found (application/json, 812 bytes)``), never the body, which is
    logged at debug level only (first 200 characters).
    """
    destination = ApiDestination(
        url=url,
        method=method,
        headers=headers,
        auth_type=auth_type,
        auth_token=auth_token,
        timeout=timeout,
        params=params,
        body=body,
        retry_config=retry_config,
        health_check_enabled=health_check_enabled,
        per_record=per_record,
        params_field=params_field,
        body_field=body_field,
    )
    destination.dedup_identity = dedup_identity
    return destination
