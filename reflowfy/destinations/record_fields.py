"""What a destination builds from each record: its body, its headers, and the errors.

One owner for every built-in destination that writes records one by one or as messages, so
``value_field=`` / ``body_field=``, ``headers=`` and the errors mean the same in each. What a
name or a value may be stays each destination's own rule. Everything is built for every record
before the first send, and raises a ``ValueError`` (not retried) naming the destination and
the record's position, never its contents.
"""

import json
from typing import Any, Callable, Dict, List, Mapping, NamedTuple, Optional, Tuple, TypeVar, cast

from reflowfy.core.record_templates import RecordAt, fill, json_problem

T = TypeVar("T")

HeadersFn = Callable[[Any], Optional[Mapping[str, Any]]]
"""Per-record headers: called with each record, returns that message's headers."""


# ---------------------------------------------------------------- headers


def check_headers(
    headers: object, *, owner: str
) -> Tuple[Optional[HeadersFn], Optional[Dict[str, str]]]:
    """Split ``headers=`` into (function, static mapping), rejecting bad shapes early.

    Takes ``object``: the annotation on the factory is not enforced for untyped
    callers, and a wrong shape should fail here, not on the first send.
    """
    if headers is None:
        return None, None
    if callable(headers):
        return cast(HeadersFn, headers), None
    if not isinstance(headers, Mapping):
        raise TypeError(
            f"{owner}: headers must be a mapping of name to string value, "
            f"or a function of the record; got {type(headers).__name__}"
        )
    static: Dict[str, str] = {}
    for name, value in cast(Mapping[Any, Any], headers).items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise TypeError(
                f"{owner}: static headers must map str to str; use a "
                "function of the record for any other value"
            )
        static[name] = value
    return None, static


def computed(fn: Callable[[Any], T], record: Any, *, what: str, at: RecordAt) -> T:
    """``fn(record)``; an error in it names the record's position, not its contents."""
    try:
        return fn(record)
    except Exception as e:
        raise ValueError(f"{at.owner}: {what} function failed on {at}: {type(e).__name__}") from e


def filled(
    templates: Mapping[str, str],
    record: Any,
    *,
    what: str,
    at: RecordAt,
    encode: Optional[Callable[[Any], str]] = None,
) -> Dict[str, str]:
    """Each of ``templates`` filled from ``record``; ``what`` is one of them in an error."""
    return {
        name: fill(template, record, what=f"{what} {name!r}", at=at, encode=encode)
        for name, template in templates.items()
    }


def record_headers(
    record: Any,
    headers_fn: Optional[HeadersFn],
    static: Mapping[str, str],
    *,
    at: RecordAt,
    check: Callable[[Any, Any, RecordAt], None],
    encode: Optional[Callable[[Any], str]] = None,
) -> Dict[str, Any]:
    """The headers of ``record`` alone: what the function returns, else the filled templates.

    ``check(name, value, at)`` refuses what the function returned and the destination cannot
    send.
    """
    if headers_fn is None:
        return filled(static, record, what="header", at=at, encode=encode)
    produced: Any = computed(headers_fn, record, what="headers", at=at)
    if produced is None:
        return {}
    if not isinstance(produced, Mapping):
        raise ValueError(
            f"{at.owner}: headers function returned {type(produced).__name__} "
            f"for {at}; expected a mapping or None"
        )
    headers = dict(cast(Mapping[Any, Any], produced))
    for name, value in headers.items():
        check(name, value, at)
    return headers


def message_headers(
    records: List[Any],
    headers_fn: Optional[HeadersFn],
    static: Optional[Mapping[str, str]],
    *,
    owner: str,
    allowed: Tuple[type, ...] = (str, bytes),
) -> Optional[List[Dict[str, Any]]]:
    """Each record's own headers for a message broker, or None when no message has any.

    ``allowed``: the types a headers function may return as values, beside None.
    """
    if headers_fn is None and not static:
        return None

    def check(name: Any, value: Any, at: RecordAt) -> None:
        if not isinstance(name, str):
            raise ValueError(
                f"{owner}: header name {type(name).__name__} on {at}; header names must be str"
            )
        if value is not None and not isinstance(value, allowed):
            raise ValueError(
                f"{owner}: header {name!r} on {at} "
                f"is {type(value).__name__}; header values must be "
                f"{', '.join(t.__name__ for t in allowed)} or None"
            )

    total = len(records)
    return [
        record_headers(
            record, headers_fn, static or {}, at=RecordAt(owner, index, total), check=check
        )
        for index, record in enumerate(records)
    ]


# ---------------------------------------------------------------- bodies


def payload_of(record: Any, field: Optional[str]) -> Any:
    """What is sent of ``record``: ``record[field]`` when set and present, else the record."""
    if field and isinstance(record, dict) and field in record:
        return cast(Dict[str, Any], record)[field]
    return cast(Any, record)


def not_serializable(at: RecordAt, error: Exception, what: str = "JSON") -> ValueError:
    return ValueError(f"{at.owner}: {at} is not {what} serializable: {json_problem(error)}")


def json_value(record: Any, value_field: Optional[str], *, at: RecordAt) -> bytes:
    """A message broker's body. Not :func:`compact_json`: consumers have the spaces and the
    escaped non-ASCII text of ``json.dumps``."""
    try:
        return json.dumps(payload_of(record, value_field), allow_nan=False).encode("utf-8")
    except (TypeError, ValueError) as e:
        raise not_serializable(at, e) from e


def compact_json(value: Any) -> bytes:
    """``value`` as httpx's own ``json=`` writes it."""
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return text.encode("utf-8")


KEEP_ENCODED_BYTES = 64 * 1024
"""A per-record body up to this size stays encoded from the check until it is sent."""


class Body(NamedTuple):
    """A body as it goes on the wire: str and bytes as they are, the rest JSON."""

    content: Optional[bytes]
    is_json: bool
    #: A large body's value, encoded again when it is sent (``content`` is None): a job of
    #: 200 records of 5 MB would hold another GB of encoded bodies until its end.
    value: Any = None

    def encoded(self) -> bytes:
        return encode_body(self.value).encoded() if self.content is None else self.content


def encode_body(value: Any) -> Body:
    if isinstance(value, bytes):
        return Body(value, False)
    if isinstance(value, str):
        return Body(value.encode("utf-8"), False)
    return Body(compact_json(value), True)


def record_body(value: Any, *, at: RecordAt, keep: bool = False) -> Body:
    """One record's body, checked now and kept encoded unless it is large.

    ``keep``: a large one too, for a value that may be another one by the time it is sent.
    """
    try:
        body = encode_body(value)
    except (TypeError, ValueError) as e:
        raise not_serializable(at, e) from e
    if not keep and body.content is not value and len(body.encoded()) > KEEP_ENCODED_BYTES:
        return Body(None, body.is_json, value)
    return body
