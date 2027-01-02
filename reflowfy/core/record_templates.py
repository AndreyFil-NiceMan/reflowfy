"""``{field}`` templates filled from a record — one implementation for every destination.

Used by ``kafka_destination`` (``headers=``, ``key=``) and ``api_destination`` (``url``,
``params``, ``headers=``) so that a template means the same thing everywhere:

- ``{field}`` is replaced by ``record["field"]``; ``{data.region}`` walks nested dicts
  (records from a source are ``{"data": {...}}``). A key that itself contains a dot
  is matched first, so ``{a.b}`` still finds ``record["a.b"]``.
- Only ``{`` + a dotted identifier + ``}`` is a placeholder: other braces (JSON in a
  header, say) are kept, and nothing is evaluated (deliberately not ``str.format``,
  which would run ``{a[0]}`` and format specs against record data).
- A placeholder naming a field the record lacks raises :class:`TemplateError` (a
  ``ValueError``, so destinations do not retry it) naming the template and the
  record's position — never the record's values.
"""

import re
from typing import Any, Callable, Dict, NamedTuple, Optional, cast

PLACEHOLDER = re.compile(r"\{(\w+(?:\.\w+)*)\}")

_MISSING = object()


class TemplateError(ValueError):
    """A template names a field the record does not have."""


class RecordAt(NamedTuple):
    """Which record of a send something is built from, for the errors about it."""

    owner: str
    position: int  # from 0
    total: int

    def __str__(self) -> str:
        return f"record {self.position + 1} of {self.total}"


_JSON_TYPE = re.compile(r"Object of type (\w+) is not JSON serializable")


def json_problem(exc: Exception) -> str:
    """What json.dumps refused, by type name only (its other messages can quote a value)."""
    found = _JSON_TYPE.search(str(exc))
    if found:
        return f"a {found.group(1)} value (convert it to a str, number, list or dict)"
    return type(exc).__name__


def has_placeholders(template: object) -> bool:
    """Whether ``template`` is a string with at least one ``{field}``."""
    return isinstance(template, str) and PLACEHOLDER.search(template) is not None


def lookup(record: Any, path: str) -> Any:
    """``record[path]``, walking dots through nested dicts; ``_MISSING`` when absent."""
    if not isinstance(record, dict):
        return _MISSING
    fields = cast(Dict[str, Any], record)
    if path in fields:
        return fields[path]
    value: Any = fields
    for part in path.split("."):
        if not isinstance(value, dict) or part not in value:
            return _MISSING
        value = cast(Dict[str, Any], value)[part]
    return value


def field_value(record: Any, path: str) -> Any:
    """The value at ``path`` with its own type, in the record or else under ``data``, where a
    source puts what it fetched. ``KeyError`` when neither has it."""
    for place in (record, lookup(record, "data")):
        value = lookup(place, path)
        if value is not _MISSING:
            return value
    raise KeyError(path)


def key_value(record: Any, path: str) -> Optional[str]:
    """What identifies ``record``, for a person: its value at ``path``, looked up under
    ``data`` too, where a source puts what it fetched. None when it has none there."""
    for place in (path, f"data.{path}"):
        value = lookup(record, place)
        if isinstance(value, (str, int, float)) and value != "":
            return str(value)
    return None


def key_names(mapping: Dict[str, Any], limit: int = 10) -> str:
    """The first ``limit`` keys of an object, for an error message (never a value)."""
    names = [str(k) for k in list(mapping)[:limit]]
    more = f", … +{len(mapping) - limit}" if len(mapping) > limit else ""
    return (", ".join(names) or "none") + more


def _missing(what: str, field: str, at: RecordAt) -> TemplateError:
    return TemplateError(
        f"{at.owner}: {what} placeholder {{{field}}} has no matching field on {at}"
    )


def fill(
    template: str,
    record: Any,
    *,
    what: str,
    at: RecordAt,
    encode: Optional[Callable[[Any], str]] = None,
) -> str:
    """``template`` with every ``{field}`` replaced by the record's value, as text.

    ``encode`` turns each value into text (``quote`` for a URL path; ``str`` without one),
    or raises ``ValueError`` saying what is wrong with it; the template's own text is left
    as written.
    """
    if "{" not in template:
        return template

    def substitute(match: "re.Match[str]") -> str:
        value = lookup(record, match.group(1))
        if value is _MISSING:
            raise _missing(what, match.group(1), at)
        if encode is None:
            return str(value)
        try:
            return encode(value)
        except ValueError as e:
            # A UnicodeError's own message quotes the value.
            problem = "cannot be encoded" if isinstance(e, UnicodeError) else e
            raise TemplateError(
                f"{at.owner}: {what} placeholder {{{match.group(1)}}} {problem} on {at}"
            ) from None

    return PLACEHOLDER.sub(substitute, template)


def fill_value(
    value: Any,
    record: Any,
    *,
    what: str,
    at: RecordAt,
    encode: Optional[Callable[[Any], str]] = None,
) -> Any:
    """Like :func:`fill`, but ``"{field}"`` alone keeps the value's own type.

    For query parameters: an int stays an int, a list stays a list (httpx repeats
    the parameter). Anything that is not a string is returned unchanged.
    """
    if not isinstance(value, str) or "{" not in value:
        return value
    whole = PLACEHOLDER.fullmatch(value)
    if whole:
        found = lookup(record, whole.group(1))
        if found is _MISSING:
            raise _missing(what, whole.group(1), at)
        return found
    return fill(value, record, what=what, at=at, encode=encode)
