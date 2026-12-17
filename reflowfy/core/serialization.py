"""JSON-safe normalization for records and payloads."""

from typing import Any, Dict, Sequence, cast

# Exact types returned as they are (the isinstance check below takes subclasses too).
_PLAIN = frozenset({str, int, float, bool, type(None)})


def to_json_safe(obj: Any) -> Any:
    """Recursively convert an object to a JSON-serializable form.

    Mirrors the normalization the manager historically applied to job
    payloads so that non-JSON-native values (e.g. ``datetime``) become
    strings before reaching a destination's ``json.dumps``.
    """
    if isinstance(obj, (str, int, float, bool, type(None))):
        return obj
    elif isinstance(obj, dict):
        # isinstance narrows Any to dict[Unknown, Unknown]; name the element types.
        # Plain scalars are kept without a call each: a job payload can hold its records.
        mapping = cast(Dict[Any, Any], obj)
        return {k: v if type(v) in _PLAIN else to_json_safe(v) for k, v in mapping.items()}
    elif isinstance(obj, (list, tuple)):
        items = cast(Sequence[Any], obj)
        return [item if type(item) in _PLAIN else to_json_safe(item) for item in items]
    elif isinstance(obj, memoryview):
        # A PostgreSQL bytea column: str() gave "<memory at 0x…>", an address that
        # differs every run (so the bytes were lost and every dedup hash changed).
        # Shown as bytes are.
        return to_json_safe(obj.tobytes())
    elif hasattr(obj, "to_dict"):
        return to_json_safe(obj.to_dict())
    elif hasattr(obj, "__dict__"):
        return to_json_safe(obj.__dict__)
    else:
        return str(obj)
