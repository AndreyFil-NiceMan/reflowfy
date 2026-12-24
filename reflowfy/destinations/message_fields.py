"""What a message broker destination builds from each record: its value and its headers.

One owner for ``kafka_destination``, ``rabbitmq_destination`` and ``ibm_mq_destination``, so
``value_field=``, ``headers=`` (the first two) and the errors mean the same in each.
Everything is built for every record before the first send, and raises a ``ValueError`` (not
retried) naming the destination and the record's position, never its contents.
"""

import json
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple, TypeVar, cast

from reflowfy.core.record_templates import fill, json_problem

T = TypeVar("T")

HeadersFn = Callable[[Any], Optional[Mapping[str, Any]]]
"""Per-record headers: called with each record, returns that message's headers."""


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


def computed(
    fn: Callable[[Any], T], record: Any, *, owner: str, what: str, index: int, total: int
) -> T:
    """``fn(record)``; an error in it names the record's position, not its contents."""
    try:
        return fn(record)
    except Exception as e:
        raise ValueError(
            f"{owner}: {what} function failed on record {index + 1} of {total}: {type(e).__name__}"
        ) from e


def build_headers(
    records: List[Any],
    headers_fn: Optional[HeadersFn],
    static: Optional[Mapping[str, str]],
    *,
    owner: str,
    allowed: Tuple[type, ...] = (str, bytes),
) -> Optional[List[Dict[str, Any]]]:
    """Each record's own headers, or None when no message has any.

    ``allowed``: the types a headers function may return as values, beside None.
    """
    if headers_fn is None and not static:
        return None
    total = len(records)
    result: List[Dict[str, Any]] = []
    for index, record in enumerate(records):
        if headers_fn is not None:
            produced = computed(
                headers_fn, record, owner=owner, what="headers", index=index, total=total
            )
            result.append(_checked(produced, index, total, owner, allowed))
        else:
            result.append(
                {
                    name: fill(
                        template,
                        record,
                        owner=owner,
                        what=f"header {name!r}",
                        index=index,
                        total=total,
                    )
                    for name, template in (static or {}).items()
                }
            )
    return result


def _checked(
    produced: Any, index: int, total: int, owner: str, allowed: Tuple[type, ...]
) -> Dict[str, Any]:
    """A headers function's result, refused where a value has no form in a message."""
    if produced is None:
        return {}
    if not isinstance(produced, Mapping):
        raise ValueError(
            f"{owner}: headers function returned {type(produced).__name__} "
            f"for record {index + 1} of {total}; expected a mapping or None"
        )
    headers: Dict[str, Any] = {}
    for name, value in cast(Mapping[Any, Any], produced).items():
        if not isinstance(name, str):
            raise ValueError(
                f"{owner}: header name {type(name).__name__} on record "
                f"{index + 1} of {total}; header names must be str"
            )
        if value is not None and not isinstance(value, allowed):
            raise ValueError(
                f"{owner}: header {name!r} on record {index + 1} of {total} "
                f"is {type(value).__name__}; header values must be "
                f"{', '.join(t.__name__ for t in allowed)} or None"
            )
        headers[name] = value
    return headers


def json_value(
    record: Any, value_field: Optional[str], *, owner: str, index: int, total: int
) -> bytes:
    """The message body: ``record[value_field]`` when set and present, else the record."""
    value = record
    if value_field and isinstance(record, dict) and value_field in record:
        value = cast(Dict[str, Any], record)[value_field]
    try:
        return json.dumps(value, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError) as e:
        raise ValueError(
            f"{owner}: record {index + 1} of {total} is not JSON serializable: {json_problem(e)}"
        ) from e
