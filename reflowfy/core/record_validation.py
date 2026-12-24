"""Check records against the TypedDict that describes them, at runtime.

A pipeline's ``record_type`` (e.g. ``TypedRecord[Order]``) and a transformation's
return annotation (``-> List[TaxedOrder]``) are what the type checker trusts. This
module checks the actual records against the same declarations with pydantic, so
one type gives both editor/type-checker help and a runtime check.

Validation only: records are never replaced by pydantic's output, which would
coerce values and silently drop keys the type does not declare. The check is
strict (``"3.5"`` is not a float, an ``int`` is), so what passes is exactly what
the annotated code will see.

Reasons name a field path and pydantic's error type (``data.amount: missing``),
never a value: they end up in logs, job stats and skip-reason counts.
"""

from typing import (
    Any,
    Dict,
    List,
    Sequence,
    cast,
    get_args,
    get_origin,
)

from typing_extensions import NotRequired, Required, TypedDict, TypeVar, is_typeddict

MAX_INVALID_SHOWN = 3
"""Invalid records named in one failure message; the rest are counted."""

_adapters: Dict[Any, Any] = {}


def _adapter(record_type: Any) -> Any:
    """A cached ``TypeAdapter(List[record_type])``; building one costs milliseconds."""
    try:
        return _adapters[record_type]
    except KeyError:
        pass
    except TypeError:  # unhashable type (e.g. Annotated with a dict): build each time
        return _build_adapter(record_type)
    adapter = _adapters[record_type] = _build_adapter(record_type)
    return adapter


def _build_adapter(record_type: Any) -> Any:
    # Imported here: pydantic is heavy, and only pipelines that opt in pay for it.
    from pydantic import TypeAdapter

    # Subscripted at run time: the item type is a value here, not an annotation.
    list_of: Any = List
    return TypeAdapter(list_of[concrete_typeddict(record_type)])


def _type_arguments(typed_dict: Any) -> Dict[Any, Any]:
    """The type variables a TypedDict class's generic bases were given, base first.

    ``class TaxedOrder(TypedRecord[Order])`` gives ``{T: Order}``; a subclass of
    ``TaxedOrder`` inherits it.
    """
    found: Dict[Any, Any] = {}
    for base in getattr(typed_dict, "__orig_bases__", ()):
        origin = get_origin(base)
        if origin is None:
            if is_typeddict(base):
                found.update(_type_arguments(base))
            continue
        params = getattr(origin, "__parameters__", ())
        args = get_args(base)
        if len(params) == len(args):
            found.update(zip(params, args))
    return found


def _substitute(annotation: Any, arguments: Dict[Any, Any]) -> Any:
    if isinstance(annotation, TypeVar):
        return arguments.get(annotation, annotation)
    params = getattr(annotation, "__parameters__", ())
    if params:
        return annotation[tuple(arguments.get(p, p) for p in params)]
    return annotation


def concrete_typeddict(record_type: Any) -> Any:
    """A TypedDict subclass of a generic TypedDict, with its type variables filled in.

    ``class TaxedOrder(TypedRecord[Order])`` keeps ``data: T`` in its annotations at
    runtime (Python does not substitute a generic base's variables into a subclass),
    so pydantic read ``data`` as ``Any`` and every record passed. The class is
    rebuilt here with ``data: Order``. Any other type is returned unchanged.
    """
    if not is_typeddict(record_type) or get_origin(record_type) is not None:
        return record_type
    arguments = _type_arguments(record_type)
    if not arguments:
        return record_type
    annotations: Dict[str, Any] = dict(record_type.__annotations__)
    filled: Dict[str, Any] = {}
    for key, annotation in annotations.items():
        if get_origin(annotation) in (Required, NotRequired):
            annotation = get_args(annotation)[0]
        value = _substitute(annotation, arguments)
        required = key in record_type.__required_keys__
        filled[key] = Required[value] if required else NotRequired[value]
    # The functional form: the keys are only known at runtime.
    make_typed_dict = cast(Any, TypedDict)
    return make_typed_dict(record_type.__name__, filled)


def type_label(record_type: Any) -> str:
    """``TypedRecord[Order]`` rather than ``reflowfy.core.types.TypedRecord[mod.Order]``."""
    origin, args = get_origin(record_type), get_args(record_type)
    if origin is None or not args:
        return str(getattr(record_type, "__name__", record_type))
    name = getattr(origin, "__name__", None) or str(origin).replace("typing.", "")
    return f"{name}[{', '.join(type_label(arg) for arg in args)}]"


def _describe(loc: Sequence[Any], error_type: str) -> str:
    # List positions inside a record become "[]" so reasons group: "data.items[].price".
    path = ""
    for part in loc:
        path += "[]" if isinstance(part, int) else (f".{part}" if path else str(part))
    return f"{path or '<record>'}: {error_type}"


def find_invalid_records(record_type: Any, records: List[Any]) -> Dict[int, str]:
    """Which ``records`` do not match ``record_type``: ``{index: "data.amount: missing"}``.

    The first problem found is reported per record. Empty means all records match.
    """
    from pydantic import ValidationError

    try:
        # A step may return a tuple, which is not a list to a strict check.
        _adapter(record_type).validate_python(list(records), strict=True)
    except ValidationError as exc:
        invalid: Dict[int, str] = {}
        for err in exc.errors(include_url=False, include_input=False, include_context=False):
            # A list was validated, so every error starts at the record's index.
            index, *path = err["loc"]
            invalid.setdefault(cast(int, index), _describe(path, err["type"]))
        return invalid
    return {}


def describe_invalid(invalid: Dict[int, str], total: int, record_type: Any) -> str:
    """``record 3 of 50 does not match Order: data.amount: missing (+2 more invalid)``."""
    shown = sorted(invalid.items())[:MAX_INVALID_SHOWN]
    text = "; ".join(
        f"record {index + 1} of {total} does not match {type_label(record_type)}: {reason}"
        for index, reason in shown
    )
    more = len(invalid) - len(shown)
    return f"{text} (+{more} more invalid)" if more > 0 else text
