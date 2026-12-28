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

from reflowfy.core.secrets import mask_error_text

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


class ErrorText(StorableText):
    """A column for the text of an error, masked as it is written (``mask_error_text``).

    An error quotes passwords and records, whoever raised it, and every reader of the
    database saw them: the routes mask only what they return. Masked here, no writer
    has to remember it. A value inside a SQL expression is not masked.
    """

    cache_ok = True

    def process_bind_param(self, value: Optional[str], dialect: Dialect) -> Optional[str]:
        return super().process_bind_param(mask_error_text(value), dialect)

    def coerce_compared_value(self, op: Any, value: Any) -> StorableText:
        # A text to look for is taken as it is: masking can leave nothing of it but the
        # wildcards around it, which match every row.
        return StorableText()
