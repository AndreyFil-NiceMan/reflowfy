"""API destination for webhooks and REST endpoints."""

import asyncio
import json
from typing import Any, Callable, Dict, List, Mapping, NamedTuple, Optional, Set, Union, cast
from urllib.parse import quote, urlsplit

import httpx

from reflowfy.core.async_utils import for_each_concurrently
from reflowfy.core.http_errors import (
    describe_response,
    is_permanent,
    log_response_body,
    retry_after_seconds,
)
from reflowfy.core.record_rate import current_pacer, observing_sends, pay_once, report_sent
from reflowfy.destinations.delivered import mark_written, still_to_send
from reflowfy.core.record_templates import PLACEHOLDER, fill, fill_value, has_placeholders
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.http_auth import build_auth_headers, check_auth_type
from reflowfy.observability.logging import get_logger
from reflowfy.core.record_steps import default_record_concurrency
from reflowfy.core.health import log_unhealthy, note_unhealthy

logger = get_logger(__name__)

ApiHeadersFn = Callable[[Any], Optional[Mapping[str, str]]]
"""Per-record request headers: called with each record, returns that request's headers."""

ApiHeaders = Union[Mapping[str, str], ApiHeadersFn]
"""What ``api_destination(headers=...)`` takes: a mapping (``{field}`` templates allowed
in per-record mode) or, in per-record mode, a function of the record."""


# (method, host) already warned about for sending no body, so a webhook that means it
# logs once per process, not once per job.
_warned_no_body: Set[str] = set()


def _refuse_placeholders(url: str, params: Optional[Dict[str, Any]], headers: Any) -> None:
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


class _Request(NamedTuple):
    """One per-record request, fully built before anything is sent."""

    url: str
    payload: Any
    params: Optional[Dict[str, Any]]
    headers: Optional[Dict[str, str]]


def wire_headers(headers: Mapping[str, str]) -> Dict[bytes, bytes]:
    """Headers as the bytes httpx sends, a value encoded as UTF-8.

    httpx encodes a ``str`` value as ASCII, so ``"café"`` raised ``UnicodeEncodeError``
    before the request left — failing the health check, and (as an "unexpected error")
    being retried. HTTP header values are bytes; UTF-8 is what servers expect, and it
    leaves an ASCII value as it was.
    """
    return {name.encode("utf-8"): value.encode("utf-8") for name, value in headers.items()}


def origin(url: str) -> str:
    """``scheme://host[:port]`` of ``url``: no credentials, path or query (they can hold
    tokens and record values). A URL that cannot be parsed shows as ``(invalid URL)``."""
    try:
        parsed = httpx.URL(url.split("{", 1)[0])
    except Exception:
        return "(invalid URL)"
    if not parsed.host:
        return "(invalid URL)"
    port = f":{parsed.port}" if parsed.port is not None else ""
    return f"{parsed.scheme}://{parsed.host}{port}"


class ApiDestination(BaseDestination):
    """
    API destination for sending data to webhooks and REST endpoints.

    The request ``body`` is sent verbatim — build it yourself in
    ``define_destination(records, runtime_params)``. A ``dict``/``list`` is sent
    as JSON (``Content-Type: application/json``); a ``str`` or ``bytes`` is sent
    as a raw body (set your own ``Content-Type`` via ``headers``). ``body=None``
    sends a request with no body. Each ``send()`` issues exactly one request.

    With ``per_record=True`` it works like the Kafka destination instead: one
    request per record, the record itself as the body (or only
    ``record[body_field]`` when ``body_field`` is set and present on the record),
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

    def __init__(
        self,
        url: str,
        method: str = "POST",
        headers: Optional[ApiHeaders] = None,
        auth_type: Optional[str] = None,
        auth_token: Optional[str] = None,
        timeout: float = 30.0,
        params: Optional[Dict[str, Any]] = None,
        body: Optional[Any] = None,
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
            timeout: Request timeout in seconds.
            params: URL query parameters appended to every request. In
                per-record mode a value may hold ``{field}`` placeholders filled
                from each record: ``"{field}"`` alone passes the record's value
                as is (a list repeats the parameter), anything else is
                formatted as text, e.g. ``{"v": "{version}", "q": "id:{id}"}``.
                A missing field fails the job. Values are URL-encoded by httpx.
            body: Request body sent verbatim. ``dict``/``list`` → JSON;
                ``str``/``bytes`` → raw body (set ``Content-Type`` via
                ``headers``). ``None`` sends no body.
            retry_config: Optional retry configuration.
            health_check_enabled: Enable/disable destination health check.
            per_record: Send one request per record, with the record as the
                body and ``{field}`` placeholders in ``url`` filled from it.
                Cannot be combined with ``body``.
            params_field: Per-record mode only. Name of a record field holding a
                dict of query parameters for that record's request, merged over
                ``params`` (the record wins on a shared key; a ``None`` value
                removes the parameter). The field is not sent in the body. A
                record without the field uses ``params`` alone; a field that is
                not a dict fails the job.
            body_field: Per-record mode only. When set and present on a dict
                record, only that field's value is sent as the body (instead
                of the whole record). Records missing the field, or non-dict
                records, are sent unchanged (minus ``params_field``).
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
        if per_record and body is not None:
            raise ValueError(
                "api_destination: per_record=True sends each record as the body; "
                "do not pass body= as well"
            )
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
            "body": body,
            "health_check_enabled": health_check_enabled,
            "per_record": per_record,
            "body_field": body_field,
            "params_field": params_field,
        }
        super().__init__(config, retry_config)
        # A record rate limit: one token per request; a single batch request cannot follow one.
        self.reports_acks = bool(per_record)
        self.record_pacing = "per_request" if per_record else "refuse"
        # A function is not config: its repr is an address (like Kafka's headers=).
        self._headers_fn = headers_fn
        self._client: Optional[httpx.AsyncClient] = None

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

    def _concurrency(self) -> int:
        """Requests in flight per job: the record destination's limit, else the default."""

        return self.send_concurrency or default_record_concurrency()

    def _new_client(self) -> httpx.AsyncClient:
        # Enough kept-alive connections for every request in flight: httpx keeps 20
        # by default, and above that each request opens (and drops) a connection.
        size = max(self._concurrency(), 20)
        return httpx.AsyncClient(
            headers=wire_headers(self._client_headers()),
            timeout=self.config["timeout"],
            limits=httpx.Limits(max_connections=max(size, 100), max_keepalive_connections=size),
        )

    async def _get_client(self) -> httpx.AsyncClient:
        """The HTTP client: the pool's one for this host and settings, else this destination's."""
        pool = self._active_pool()
        if pool is not None:

            async def create() -> httpx.AsyncClient:
                return self._new_client()

            async def close(client: httpx.AsyncClient) -> None:
                await client.aclose()

            return await self._pooled(pool, self._connection_key(), create, close)
        if self._client is None:
            self._client = self._new_client()
        return self._client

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
        await self._request(self.config["url"], self.config.get("body"), self.config.get("params"))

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

        Every request is built first, so a record whose URL, params or headers cannot
        be filled fails the job (a ValueError, not retried) before anything is sent.
        After a failure no new request starts, but the ones in flight are let finish
        (cancelling one the server already got would leave it unmarked, and a retry
        would send it again); then the first failure is raised.
        """
        requests = self._build_requests(records)
        total = len(requests)
        concurrency = self._concurrency()

        budget = self.connection_pool.requests if self.connection_pool is not None else None

        # On a retry, only the requests the failed attempt did not complete.
        pending = still_to_send(self, total, "api_destination")

        failures: List[DestinationError] = []
        # Only token waiters may be interrupted. A request already on the wire must
        # settle and be marked written before retrying the remaining requests.
        waiting: set[asyncio.Task[None]] = set()

        async def send_one(_: int, index: int) -> None:
            if failures:
                return
            request = requests[index]
            # The record rate limit, if any: one token per request, its first attempt only.
            if current_pacer() is not None:
                payment = asyncio.create_task(pay_once(index))
                waiting.add(payment)
                try:
                    await payment
                except asyncio.CancelledError:
                    if failures and payment.cancelled():
                        return
                    raise
                finally:
                    waiting.discard(payment)
                if failures:
                    return
            try:
                if budget is None:
                    await self._request(
                        request.url, request.payload, request.params, request.headers
                    )
                else:
                    # A record destination's limit covers all its destinations together.
                    async with budget:
                        if failures:
                            return
                        await self._request(
                            request.url, request.payload, request.params, request.headers
                        )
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
                failures.append(failure)
                for waiter in waiting:
                    waiter.cancel()
                return
            mark_written(self, index)
            if observing_sends():
                await report_sent(type(self).__name__, [records[index]], metadata)

        await for_each_concurrently(pending, concurrency, send_one)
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
        # A batch request's body is the pipeline's own value: only per-record mode fills
        # templates from the records.
        if self.config.get("per_record"):
            self._build_requests(records)

    def _build_requests(self, records: List[Any]) -> List[_Request]:
        body_field = self.config.get("body_field")
        params_field = self.config.get("params_field")
        total = len(records)
        requests: List[_Request] = []
        for index, record in enumerate(records):
            payload: Any = record
            if isinstance(record, dict):
                fields = cast(Dict[str, Any], record)
                if body_field and body_field in fields:
                    payload = fields[body_field]
                elif params_field and params_field in fields:
                    # The field is request metadata, not part of the record sent.
                    payload = {k: v for k, v in fields.items() if k != params_field}
            requests.append(
                _Request(
                    url=fill(
                        self.config["url"],
                        record,
                        owner="api_destination",
                        what="url",
                        index=index,
                        total=total,
                        encode=lambda text: quote(text, safe=""),
                    ),
                    payload=payload,
                    params=self._record_params(record, index, total),
                    headers=self._record_headers(record, index, total),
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

    def _record_headers(self, record: Any, index: int, total: int) -> Optional[Dict[str, str]]:
        """This request's own headers: filled templates, then the function's (which win)."""
        own: Dict[str, str] = {
            name: fill(
                template,
                record,
                owner="api_destination",
                what=f"header {name!r}",
                index=index,
                total=total,
            )
            for name, template in cast(Dict[str, str], self.config["headers"]).items()
            if has_placeholders(template)
        }
        if self._headers_fn is not None:
            try:
                produced: Any = self._headers_fn(record)
            except Exception as e:
                raise ValueError(
                    f"api_destination: headers function failed on record {index + 1} of "
                    f"{total}: {type(e).__name__}"
                ) from e
            if produced is not None:
                if not isinstance(produced, Mapping):
                    raise ValueError(
                        f"api_destination: headers function returned "
                        f"{type(produced).__name__} for record {index + 1} of {total}; "
                        "expected a mapping or None"
                    )
                for name, value in cast(Mapping[Any, Any], produced).items():
                    if not isinstance(name, str) or not isinstance(value, str):
                        raise ValueError(
                            f"api_destination: headers on record {index + 1} of {total} "
                            "must map str to str"
                        )
                    own[name] = value
        return own or None

    def _record_params(self, record: Any, index: int, total: int) -> Optional[Dict[str, Any]]:
        """``config["params"]`` with placeholders filled, then ``record[params_field]`` over it."""
        static: Optional[Dict[str, Any]] = self.config.get("params")
        fields = cast(Dict[str, Any], record) if isinstance(record, dict) else {}
        params: Optional[Dict[str, Any]] = None
        if static is not None:
            params = {
                name: fill_value(
                    value,
                    record,
                    owner="api_destination",
                    what=f"params[{name!r}]",
                    index=index,
                    total=total,
                )
                for name, value in static.items()
            }
            for name, value in params.items():
                _check_query_value(name, value, index, total)

        params_field: Optional[str] = self.config.get("params_field")
        if params_field and params_field in fields:
            own = fields[params_field]
            if own is None:
                return params
            if not isinstance(own, dict):
                raise ValueError(
                    f"api_destination: params_field {params_field!r} on record "
                    f"{index + 1} of {total} must be a dict of query parameters, got "
                    f"{type(own).__name__}"
                )
            merged = dict(params or {})
            for name, value in cast(Dict[str, Any], own).items():
                if value is None:
                    merged.pop(str(name), None)
                else:
                    merged[str(name)] = value
            params = merged
        return params

    async def _request(
        self,
        url: str,
        body: Any,
        params: Optional[Dict[str, Any]],
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        """Issue one request; ``body`` follows the dict/list → JSON, str/bytes → raw rule.

        Raises:
            PermanentDestinationError: a 4xx other than 408/425/429 (not retried).
            DestinationError: any other failure; a 429/503 carries its Retry-After.
        """
        client = await self._get_client()
        method = self.config["method"]

        extra: Dict[str, Any] = {"params": params}
        if headers:
            # Only this request's own; the client has the rest.
            extra["headers"] = wire_headers(headers)
        try:
            if body is None:
                response = await client.request(method, url, **extra)
            elif isinstance(body, (str, bytes)):
                response = await client.request(method, url, content=body, **extra)
            else:
                response = await client.request(method, url, json=body, **extra)
            response.raise_for_status()
        except httpx.HTTPStatusError as e:
            # The status, type and size — never the body, which can echo the request
            # (record values) and be any size. It goes to a debug log, truncated.
            response = e.response
            log_response_body(logger, response, "api_destination")
            message = describe_response(response)
            if is_permanent(response.status_code):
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
            if isinstance(e, httpx.TransportError) and self._used_pool is not None:
                # The connection may be what broke: the next attempt gets a new client.
                await self._used_pool.evict(self._connection_key(), client)
            # The type always: a timeout's message is empty ("Request failed: ").
            detail = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            # The host, never the path or query (record values, tokens).
            raise DestinationError("api", f"Request failed: {detail} (to {origin(url)})", e)
        except (ValueError, TypeError) as e:
            # A request httpx cannot build (a header it cannot encode, a bad URL) fails the
            # same way every time: not retried. The type only — the message can hold record
            # values.
            raise PermanentDestinationError("api", f"Invalid request: {type(e).__name__}", e)
        except Exception as e:
            raise DestinationError("api", f"Unexpected error: {e}", e)

    health_retry_delay: float = 1.0
    """Seconds between a failed health probe and its one retry."""

    async def health_check(self) -> bool:
        """Check if the API endpoint is accessible.

        One probe per host and client settings (:meth:`health_key`) per worker: a
        healthy result is reused for 30 s by every job. A failed probe is tried once
        more after :attr:`health_retry_delay` before the job fails, so one dropped
        connection does not fail it.
        """
        if not self.config.get("health_check_enabled", True):
            return True

        async def probe_with_retry() -> bool:
            if await self._probe():
                return True
            await asyncio.sleep(self.health_retry_delay)
            return await self._probe()

        return await self._cached_health(probe_with_retry)

    async def _probe(self) -> bool:
        try:
            client = await self._get_client()
            # A per-record URL template is probed up to its first placeholder.
            url = self.config["url"].split("{", 1)[0]
            try:
                response = await client.head(url, timeout=5.0)
            except Exception:
                # Some servers refuse HEAD outright; OPTIONS is the second probe.
                response = await client.request("OPTIONS", url, timeout=5.0)
            # 501: the server is up and does not implement the probe's method (a stub
            # sink with no HEAD/OPTIONS handler); it used to fail every job.
            if response.status_code < 500 or response.status_code == 501:
                return True
            # A 5xx used to fail the job with "destination health check failed" alone.
            logger.warning(
                "API destination health check failed: %s %s answered HTTP %d "
                "(a status below 500, or 501, is healthy)",
                response.request.method,
                f"{response.request.url.scheme}://{response.request.url.netloc.decode()}",
                response.status_code,
                extra={
                    "event": "health_check_failed",
                    "status_code": response.status_code,
                    "probe": response.request.method,
                },
            )
            note_unhealthy(
                f"API destination: {response.request.method} "
                f"{response.request.url.scheme}://{response.request.url.netloc.decode()} "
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
        return f"{self._connection_key()}|{self.config.get('health_check_enabled', True)}"

    async def close(self) -> None:
        """Close this destination's own client; a pooled one is only released."""
        await self._release_pooled()
        if self._client:
            await self._client.aclose()
            self._client = None


def _check_query_value(name: str, value: Any, index: int, total: int) -> None:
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
            f"api_destination: params[{name!r}] on record {index + 1} of {total} is a "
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
    body: Optional[Any] = None,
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
                body_field="payload",  # optional: send only record["payload"]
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

    Per-record mode needs no ``dedup_identity``: the records are not part of the
    config. Up to 16 requests are in flight at once (``TRANSFORM_CONCURRENCY``; inside a
    ``@destination(per_record=True)`` its ``concurrency``), so they may land out of order, and a
    retry (``retry_config``) re-sends the whole job, records already accepted included —
    make the endpoint idempotent (PUT/upsert) when that matters.

    Errors: a 4xx other than 408/425/429 raises ``PermanentDestinationError`` and is
    not retried (the request itself is wrong); 5xx, 408/425/429 and connection errors
    are retried, and a 429/503 ``Retry-After`` is waited out, up to
    ``retry_config.max_wait_seconds``. Messages name the status, content type and size
    (``HTTP 404 Not Found (application/json, 812 bytes)``), never the body, which is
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
