"""REST API sources."""

import re
from typing import Any, Dict, Iterator, List, Optional, Union, cast
from urllib.parse import quote

import httpx

from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.http_errors import describe_response, log_response_body
from reflowfy.core.record_templates import key_names
from reflowfy.core.runtime_params import PUSHED_RECORDS
from reflowfy.core.types import Records, wrap_as_record
from reflowfy.http_auth import build_auth_headers, check_auth_type, with_query
from reflowfy.observability.logging import get_logger
from reflowfy.sources.base import (
    WHOLE_RECORD_HINT,
    ConnectedSource,
    SourceContractError,
    with_positive_ints,
)
from reflowfy.core.exceptions import SourceError
from reflowfy.core.retry import RetryConfig
from reflowfy.core.health import log_unhealthy

logger = get_logger(__name__)

#: What a per-id request gives for a 404 (None is an answer: JSON's null).
_NOT_FOUND = object()


def _refuse_objects(ids: List[Any]) -> None:
    """An object among the ids: a whole record (``pipeline_destination`` pushes those).

    It was put in the URL as text; the API answered 404, which is skipped, and the job
    completed with nothing. Names the position and the keys, never a value.
    """
    for index, value in enumerate(ids):
        if isinstance(value, dict):
            raise SourceContractError(
                f"id_based_api: id {index + 1} of {len(ids)} is a whole record "
                f"(keys: {key_names(cast(Dict[str, Any], value))}), not an id. " + WHOLE_RECORD_HINT
            )


_ID = re.compile(r"\{id(?:[:!][^{}]*)?\}")


def _with_id(template: str, id_value: Any) -> str:
    """``template`` with ``{id}`` (or ``{id:05d}``) filled; any other brace is text, as a
    value a Jinja template brought may hold one."""
    return _ID.sub(lambda found: found.group().format(id=id_value), template)


def _url_id(id_value: Any) -> Any:
    """An id as one piece of a URL: percent-encoded, so ``A1#red`` or ``A1?x=2`` does not
    ask for ``A1``, nor ``../B9`` for another path."""
    if not isinstance(id_value, str):
        return id_value  # a number: also keeps a format spec such as {id:05d} working
    if id_value in (".", ".."):
        return id_value.replace(".", "%2E")  # quote() leaves dots, httpx resolves them
    return quote(id_value, safe="")


class IDBasedAPISource(ConnectedSource[httpx.Client]):
    """
    ID-based REST API source with full HTTP method and body control.

    Behaviour is auto-detected from the endpoint template:
    - ``{id}`` in ``endpoint_template`` → **per-ID mode**: one request per ID,
      ID substituted into the URL, percent-encoded (and, as it is, into string values
      of ``body``).
    - No ``{id}`` in template → **batch mode**: one request whose body is the
      ``body`` you built (e.g. ``{"ids": ids}``).

    The request ``body`` is sent verbatim. Build it yourself in
    ``define_source`` from the IDs you already have, e.g.
    ``body={"ids": ids}`` or ``body=ids``
    for a raw list. A ``dict``/``list`` is sent as JSON; a ``str`` or ``bytes`` is
    sent as a raw body (set your own ``Content-Type`` via ``headers``).
    ``body=None`` sends no request body.
    """

    # auth_token, and the credential-named headers (Authorization, X-Api-Key…).
    secret_fields = ("auth_token", "headers")

    def __init__(
        self,
        base_url: str,
        endpoint_template: str,
        ids: Optional[List[Union[str, int]]] = None,
        method: str = "GET",
        headers: Optional[Dict[str, str]] = None,
        auth_type: Optional[str] = None,
        auth_token: Optional[str] = None,
        batch_size: int = 50,
        timeout: float = 30.0,
        response_key: Optional[str] = None,
        body: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        health_check_enabled: bool = True,
    ):
        """
        Initialize ID-based API source.

        Note: there is intentionally **no** ``**kwargs``: an unknown keyword argument
        raises ``TypeError``, so a typo fails loudly.

        Args:
            base_url: Base API URL (e.g. ``"https://api.example.com"``).
            endpoint_template: Endpoint path. Include ``{id}`` for per-ID mode
                (e.g. ``"/users/{id}"``); omit it for batch mode.
            ids: Static list of IDs (``[]``: none). Left out, they come from the runtime
                params (``pushed_records`` on a PushPipeline job, else ``ids``).
            method: HTTP method.
            headers: Custom request headers.
            auth_type: ``"bearer"``, ``"apikey"``, or ``"basic"``.
            auth_token: Credential. For ``"basic"`` pass ``"user:password"``.
            batch_size: Per-ID mode: IDs per job. Batch mode is one job.
            timeout: HTTP request timeout in seconds.
            response_key: Dotted key to extract the records list from the
                response JSON (e.g. ``"data.users"``). ``None`` means the
                response itself is the list.
            body: Request body sent verbatim. ``dict``/``list`` → JSON;
                ``str``/``bytes`` → raw body (set ``Content-Type`` via
                ``headers``, sent as-is with no ``{id}`` substitution). In per-ID
                mode, string values of a *dict* body support ``{id}``
                substitution. ``None`` sends no body.
            params: Extra query-string parameters appended to every request.
            health_check_enabled: Enable/disable source health check.
        """
        check_auth_type(auth_type)
        config = {
            "base_url": base_url,
            "endpoint_template": endpoint_template,
            "ids": ids,
            "method": method.upper(),
            "headers": headers or {},
            "auth_type": auth_type,
            "auth_token": auth_token,
            "batch_size": batch_size,
            "timeout": timeout,
            "response_key": response_key,
            "body": body,
            "params": params or {},
            "health_check_enabled": health_check_enabled,
        }
        super().__init__(config)

    @staticmethod
    def _is_per_id_mode(config: Dict[str, Any]) -> bool:
        """True when :func:`_with_id` has something to fill (not Jinja's ``{{id}}``)."""
        return _ID.search(config["endpoint_template"].replace("{{id}}", "")) is not None

    def _checked_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        return with_positive_ints("id_based_api", config, "batch_size")

    def connection_settings(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """The arguments of ``httpx.Client``."""
        return {
            "base_url": config["base_url"],
            "headers": build_auth_headers(
                config["headers"], config.get("auth_type"), config.get("auth_token")
            ),
            "timeout": config["timeout"],
        }

    def _connect(self, settings: Dict[str, Any], shared: bool) -> httpx.Client:
        return httpx.Client(**settings)

    @staticmethod
    def _get_all_ids(
        config: Dict[str, Any], runtime_params: Dict[str, Any]
    ) -> List[Union[str, int]]:
        """Get all IDs from config or runtime params.

        ``pushed_records`` is a PushPipeline job's share of its pushed records; ``ids``
        is what a plain AbstractPipeline names its own list (see api_example_pipeline).
        """
        if config["ids"] is not None:  # [] is no ids, not "take the pushed ones"
            ids = config["ids"]
        else:
            ids = runtime_params.get(PUSHED_RECORDS) or runtime_params.get("ids", [])
        _refuse_objects(cast(List[Any], ids))
        return cast(List[Union[str, int]], ids)

    @staticmethod
    def _extract_records(data: Any, response_key: Optional[str]) -> List[Any]:
        """Extract records list from a response using ``response_key``.

        With no ``response_key``, anything but a list (or null) raises
        :class:`SourceContractError`, and so does an object that does not hold the key. The
        error names the type or the keys, never a value: these used to give 0 records and a
        job that completed with nothing.
        """
        if not response_key:
            if isinstance(data, dict):
                raise SourceContractError(
                    "id_based_api: the response is a JSON object, not a list; set "
                    "response_key to the key that holds the records "
                    f"(keys: {key_names(cast(Dict[str, Any], data))})"
                )
            if data is None:
                return []
            if not isinstance(data, list):
                raise SourceContractError(
                    f"id_based_api: the response is a JSON {type(data).__name__}, not a list"
                )
            return cast(List[Any], data)
        result: Any = data
        for depth, key in enumerate(response_key.split(".")):
            where = ".".join(response_key.split(".")[:depth]) or "the response"
            if not isinstance(result, dict):
                raise SourceContractError(
                    f"id_based_api: response_key {response_key!r}: {where} is "
                    f"{type(result).__name__}, not a JSON object"
                )
            mapping = cast(Dict[str, Any], result)
            if key not in mapping:
                raise SourceContractError(
                    f"id_based_api: response_key {response_key!r}: {where} has no key "
                    f"{key!r} (keys: {key_names(mapping)})"
                )
            result = mapping[key]
        if result is None:
            return []
        return cast(List[Any], result) if isinstance(result, list) else [result]

    @staticmethod
    def _fetch_by_id(
        client: httpx.Client, config: Dict[str, Any], id_value: Union[str, int]
    ) -> Any:
        """Fetch a single resource by ID (per-ID mode): what the answer holds.

        ``_NOT_FOUND`` only for a 404 — the API says that ID does not exist, so there is nothing
        to deliver. Any other failure (5xx, 429, 401/403, a timeout or dropped connection)
        means the data *could not be read*, and raises ``SourceError`` so the job fails and
        can be retried. Counting those as not found, as this once did, completed the job
        with that ID silently missing.
        """
        endpoint = with_query(
            _with_id(config["endpoint_template"], _url_id(id_value)), config["params"]
        )
        body = config.get("body")
        if config["method"] in ("GET", "HEAD"):
            body = None
        elif isinstance(body, dict):
            body = {
                k: _with_id(v, id_value) if isinstance(v, str) else v
                for k, v in cast(Dict[str, Any], body).items()
            }
        where = f" for id {id_value}"
        response = _send(client, config["method"], endpoint, body, where)
        if response.status_code == 404:
            return _NOT_FOUND
        return _answer(response, where)

    def _fetch_batch(
        self, client: httpx.Client, config: Dict[str, Any], limit: Optional[int] = None
    ) -> Records:
        """Send the batch request and return the extracted records, at most ``limit``.

        The request body is ``config["body"]`` verbatim — the caller is
        expected to have placed any IDs into it.
        """
        endpoint = with_query(config["endpoint_template"], config["params"])
        response = _send(client, config["method"], endpoint, config.get("body"))
        found = self._extract_records(_answer(response), config.get("response_key"))
        return [wrap_as_record(item) for item in found[: limit or None]]

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Records:
        """Fetch this job's resources, by ID or in one batch request."""
        client, resolved = self._opened(runtime_params)
        if not self._is_per_id_mode(resolved):
            return self._fetch_batch(client, resolved, limit)

        ids = self._get_all_ids(resolved, runtime_params)
        if limit:
            ids = ids[:limit]

        records: Records = []
        not_found = 0
        for id_value in ids:
            record = self._fetch_by_id(client, resolved, id_value)
            if record is _NOT_FOUND:
                not_found += 1
            else:  # {}, [], 0 and null too: each answer is one record
                records.append(wrap_as_record(record))
        if not_found:
            # A 404 is skipped by design, but the job used to complete one record short
            # with nothing saying why. A count only: the ids are record values.
            logger.info(
                "id_based_api: %d of %d id(s) not found (HTTP 404), skipped",
                not_found,
                len(ids),
                extra={
                    "event": "ids_not_found",
                    "ids_not_found": not_found,
                    "ids_requested": len(ids),
                },
            )
        return records

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["IDBasedAPISource"]:
        """Per-ID mode: group ids into batch_size chunks, one source each.

        Batch mode (no ``{id}`` in the template) is a single request, so it
        yields one job (self).
        """
        # Not resolved: the worker's params hold more (each slice fills its own templates).
        if not self._is_per_id_mode(self.config):
            yield self
            return

        ids = self._get_all_ids(self.config, runtime_params)
        batch_size = parameter_resolver.resolve(self.config["batch_size"], runtime_params)
        size = self._checked_config({"batch_size": batch_size})["batch_size"]
        for i in range(0, len(ids), size):
            yield IDBasedAPISource._narrowed(self.config, ids=ids[i : i + size])

    def health_check(self) -> bool:
        """Check if the API is accessible."""
        if not self.config.get("health_check_enabled", True):
            return True
        try:
            client = self._get_client()
            response = client.request("HEAD", "/", timeout=5.0)
            return response.status_code < 500
        except Exception as exc:
            return log_unhealthy(logger, "API source", exc)


# Factory functions
def id_based_api_source(
    base_url: str,
    endpoint_template: str,
    ids: Optional[List[Union[str, int]]] = None,
    batch_size: int = 50,
    method: str = "GET",
    headers: Optional[Dict[str, str]] = None,
    auth_type: Optional[str] = None,
    auth_token: Optional[str] = None,
    response_key: Optional[str] = None,
    body: Optional[Any] = None,
    params: Optional[Dict[str, Any]] = None,
    health_check_enabled: bool = True,
    retry: Optional[RetryConfig] = None,
    timeout: float = 30.0,
) -> IDBasedAPISource:
    """
    Factory for the ID-based API source.

    Mode is auto-detected from ``endpoint_template``:
    - ``{id}`` present → per-ID mode (one request per ID)
    - no ``{id}``      → batch mode (one request; you build the body)

    Build the request body yourself from the IDs you have::

        # batch object body
        id_based_api_source(base_url="...", endpoint_template="/users/batch",
            method="POST", body={"ids": ids}, response_key="users")

        # batch raw-list body
        id_based_api_source(base_url="...", endpoint_template="/users/batch",
            method="POST", body=ids)

        # per-ID GET (no body)
        id_based_api_source(base_url="...", endpoint_template="/users/{id}",
            ids=[1, 2, 3])

    ``retry`` (a :class:`RetryConfig`) retries a failed fetch inside the job. ``timeout``
    is how long a request may wait, in seconds.
    """
    return IDBasedAPISource(
        base_url=base_url,
        endpoint_template=endpoint_template,
        ids=ids,
        method=method,
        headers=headers,
        batch_size=batch_size,
        timeout=timeout,
        auth_type=auth_type,
        auth_token=auth_token,
        response_key=response_key,
        body=body,
        params=params,
        health_check_enabled=health_check_enabled,
    ).with_retry(retry)


def _send(
    client: httpx.Client, method: str, endpoint: str, body: Any, where: str = ""
) -> httpx.Response:
    """One request (``where``: which, in an error); ``SourceError`` when it got no answer."""
    sent: Dict[str, Any] = {}
    if body is not None:
        sent = {"content" if isinstance(body, (str, bytes)) else "json": body}
    try:
        return client.request(method, endpoint, **sent)
    except httpx.RequestError as e:
        error = SourceError("id_based_api", f"Request failed{where}: {_what(e)}", e)
        raise error from (None if _withheld(e) else e)


def _answer(response: httpx.Response, where: str = "") -> Any:
    """The JSON of a successful answer, or an error saying which request got something else
    (never what)."""
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as e:
        log_response_body(logger, e.response, "id_based_api")  # never in the message
        raise SourceError("id_based_api", f"{describe_response(e.response)}{where}", e)
    try:
        return response.json()
    except ValueError:  # undecodable text too
        raise SourceContractError(
            f"id_based_api: the answer{where} is not JSON: {describe_response(response)}"
        ) from None


def _withheld(error: httpx.RequestError) -> bool:
    """httpx refused to build the request: its text quotes the header value (the auth
    token). Not in the message, nor in the stored traceback (``raise … from None``)."""
    return isinstance(error, (httpx.LocalProtocolError, httpx.UnsupportedProtocol))


def _what(error: httpx.RequestError) -> str:
    """``ConnectError: ...``; the type alone when httpx refused to build the request
    (:func:`_withheld`) or said nothing."""
    if _withheld(error) or not str(error):
        return type(error).__name__
    return f"{type(error).__name__}: {error}"
