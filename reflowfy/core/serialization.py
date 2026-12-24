"""JSON-safe normalization for records and payloads."""

import base64
import json
from enum import Enum
from typing import Any, Collection, Dict, Sequence, cast

# Exact types returned as they are (the isinstance check below takes subclasses too).
_PLAIN = frozenset({str, int, float, bool, type(None)})


def to_json_safe(obj: Any) -> Any:
    """Recursively convert an object to a JSON-serializable form.

    Mirrors the normalization the manager historically applied to job
    payloads so that non-JSON-native values (e.g. ``datetime``) become
    strings before reaching a destination's ``json.dumps``.
    """
    if isinstance(obj, Enum):
        # Its __dict__ is the class's internals, addresses included: another text (and
        # dedup hash) in every process.
        return to_json_safe(obj.value)
    elif isinstance(obj, (str, int, float, bool, type(None))):
        return obj
    elif isinstance(obj, dict):
        # isinstance narrows Any to dict[Unknown, Unknown]; name the element types.
        # Plain scalars are kept without a call each: a job payload can hold its records.
        mapping = cast(Dict[Any, Any], obj)
        return {k: v if type(v) in _PLAIN else to_json_safe(v) for k, v in mapping.items()}
    elif isinstance(obj, (list, tuple)):
        items = cast(Sequence[Any], obj)
        return [item if type(item) in _PLAIN else to_json_safe(item) for item in items]
    elif isinstance(obj, (set, frozenset)):
        # In one order: a set's own depends on the process.
        members = [to_json_safe(item) for item in cast(Collection[Any], obj)]
        return sorted(members, key=lambda member: json.dumps(member, sort_keys=True))
    elif isinstance(obj, memoryview):
        # A PostgreSQL bytea column: str() gave "<memory at 0x…>", an address that
        # differs every run (so the bytes were lost and every dedup hash changed).
        return to_json_safe(obj.tobytes())
    elif isinstance(obj, (bytes, bytearray)):
        # str() gave Python's own "b'\\x89PNG'", which nothing but Python reads back.
        return base64.b64encode(obj).decode("ascii")
    elif hasattr(obj, "to_dict"):
        return to_json_safe(obj.to_dict())
    elif hasattr(obj, "__dict__") and (obj.__dict__ or not _has_slots(obj)):
        return to_json_safe(obj.__dict__)
    else:
        return str(obj)


def _has_slots(obj: object) -> bool:
    """Whether instances keep data outside ``__dict__``: psycopg2's ranges do, and their
    empty ``__dict__`` was sent as the value. (``__weakref__`` and the like hold none.)"""
    for base in type(obj).__mro__:
        slots: Any = base.__dict__.get("__slots__", ())
        names = [slots] if isinstance(slots, str) else [str(name) for name in slots]
        if any(not name.startswith("__") for name in names):
            return True
    return False
