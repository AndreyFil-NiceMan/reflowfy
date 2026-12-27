"""Text that is data, not a template.

Every string of a source's config is a Jinja2 template, so a record value put into a
query used to be rendered too: a pushed id ``{{ 6*7 }}`` was sent as ``42``. A string
marked here is passed through as it is. Only strings holding template syntax are ever
marked, so for nearly all data nothing changes, not even its type.
"""

from typing import Any, Callable, Dict, List, Set, TypeVar, cast

T = TypeVar("T")


class LiteralStr(str):
    """A string that is never rendered as a template (see :func:`literal`)."""


def has_template(text: str) -> bool:
    """Whether ``text`` holds anything the template engine would act on."""
    return "{{" in text or "{%" in text


# Exact types (not subclasses: a str subclass is looked into) that hold no text.
_NO_TEXT = frozenset({int, float, bool, type(None)})


def _holds_template(value: Any) -> bool:
    """Whether a string anywhere in ``value``, dict keys too, holds template syntax.

    Every job's records are walked by this several times, so a plain scalar costs no call
    and no place on the stack: only the containers in ``value`` go there.
    """
    stack: List[Any] = [(value,)]
    seen: Set[int] = set()  # a value shared, or holding itself, is looked at once
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            fields = cast(Dict[Any, Any], item)
            children: List[Any] = [*fields, *fields.values()]
        else:
            children = item
        for child in children:
            kind = type(child)
            if kind is str:
                if "{" in child and has_template(child):
                    return True
            elif kind in _NO_TEXT:
                continue
            elif isinstance(child, str):
                if has_template(child):
                    return True
            elif isinstance(child, (dict, list, tuple)) and id(cast(Any, child)) not in seen:
                seen.add(id(cast(Any, child)))
                stack.append(child)
    return False


def _mapped(value: Any, change: Callable[[str], str]) -> Any:
    """``value`` with ``change`` applied to its strings, in new containers."""
    if isinstance(value, str):
        return change(value)
    if isinstance(value, dict):
        items = cast(Dict[Any, Any], value).items()
        # Keys too: a field name may end up in a query (``"fields": list(record)``).
        return {change(k) if isinstance(k, str) else k: _mapped(v, change) for k, v in items}
    if isinstance(value, list):
        return [_mapped(v, change) for v in cast(List[Any], value)]
    if type(value) is tuple:
        return tuple(_mapped(v, change) for v in cast(List[Any], value))
    return value


def _mark(text: str) -> str:
    return LiteralStr(text) if type(text) is str and has_template(text) else text


def _unmark(text: str) -> str:
    return str(text) if isinstance(text, LiteralStr) else text


def literal(value: T) -> T:
    """``value`` with its strings kept as they are when a source's config is rendered.

    For a value from outside that you put into a query yourself::

        elastic_source(..., base_query={"query": {"term": {"name": literal(name)}}})

    Records a job fetches and a PushPipeline's pushed records are marked already. The mark
    is on the string itself: a new string made from it (``f"{name}*"``) is not marked, so
    mark the result: ``literal(f"{name}*")``. Dicts and lists are marked all the way down.
    An ``sql_source`` query itself is always a template: give it values as ``{{ name }}``
    or ``params=``, which are bound.
    """
    if not _holds_template(value):
        return value
    if not isinstance(value, list):
        return cast(T, _mapped(value, _mark))
    # Records: only those that hold a template are copied.
    items = cast(List[Any], value)
    return cast(T, [_mapped(v, _mark) if _holds_template(v) else v for v in items])


def literal_params(pipeline: Any, params: Dict[str, Any]) -> Dict[str, Any]:
    """A run's params with the caller's values marked. One equal to the parameter's
    default is the author's own text, which may be a template (``logs-{{ env }}``)."""
    declare: Any = getattr(pipeline, "get_all_parameters", None)
    declared: Any = declare() if declare else ()
    defaults = {p.name: p.default for p in declared}
    return {
        key: value if key in defaults and value == defaults[key] else literal(value)
        for key, value in params.items()
    }


def own_records(records: List[Any]) -> List[Any]:
    """``records`` with those :func:`unmark_records` will change copied (one level): a step
    may have returned a dict it also keeps."""
    return [
        dict(cast(Dict[Any, Any], r)) if type(r) is dict and _holds_template(r) else r
        for r in records
    ]


def unmark_records(records: List[Any]) -> None:
    """Make the marked strings in each record plain again, for the send: a serializer may
    look a value's type up exactly (PyYAML does).

    The records stay the same objects, since a per-record destination knows them by
    identity (so one that is itself a string keeps its mark); what they hold is replaced,
    not changed, since a step may share it between records and jobs.
    """
    for record in records:
        if isinstance(record, dict) and _holds_template(record):
            fields = cast(Dict[Any, Any], record)
            plain = unmarked(fields)
            fields.clear()
            fields.update(plain)


def unmarked(value: Any) -> Any:
    """``value`` as plain strings: a database driver may look a value's type up exactly."""
    return _mapped(value, _unmark) if _holds_template(value) else value
