"""Text as Postgres can store it.

A string from user code (an error message, a skip reason) may hold a NUL or a lone
surrogate. A ``text`` column refuses both. A ``json`` column takes their escapes, and then
every ``->`` on that value fails, so one such reason broke every later read of its run.
"""

import re
from typing import Any, Dict, List, Optional, cast

from sqlalchemy import Text
from sqlalchemy.engine import Dialect
from sqlalchemy.types import TypeDecorator

_SURROGATE = re.compile("[\ud800-\udfff]")


def storable(value: Any) -> Any:
    """``value`` without the characters Postgres refuses, in every string of a dict or list at
    any depth, keys included: a NUL is dropped, a lone surrogate becomes ``?``."""
    if isinstance(value, str):
        return _SURROGATE.sub("?", value.replace("\x00", ""))
    if isinstance(value, dict):
        return {storable(k): storable(v) for k, v in cast(Dict[Any, Any], value).items()}
    if isinstance(value, (list, tuple)):
        return [storable(item) for item in cast(List[Any], value)]
    return value


class StorableText(TypeDecorator[str]):
    """A ``text`` column for messages the code did not write itself."""

    impl = Text
    cache_ok = True

    def process_bind_param(self, value: Optional[str], dialect: Dialect) -> Optional[str]:
        return cast(Optional[str], storable(value))
