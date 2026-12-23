"""SQL over JSON columns that Postgres and the unit tests' SQLite both run.

A ``JSON`` column given ``None`` stores the JSON ``null``, not SQL ``NULL``
(SQLAlchemy's ``none_as_null`` is off), and Postgres's ``json_array_length`` raises on a
scalar where SQLite's returns 0.
"""

from typing import Any

from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.expression import FunctionElement
from sqlalchemy.types import Integer


class json_list_length(FunctionElement[int]):
    """The length of a JSON list; ``NULL`` for anything else (``null``, an object)."""

    type = Integer()
    inherit_cache = True
    name = "json_list_length"


@compiles(json_list_length, "postgresql")
def _postgres_json_list_length(element: json_list_length, compiler: Any, **kw: Any) -> str:
    value = compiler.process(element.clauses, **kw)
    return f"CASE WHEN json_typeof({value}) = 'array' THEN json_array_length({value}) END"


@compiles(json_list_length)
def _sqlite_json_list_length(element: json_list_length, compiler: Any, **kw: Any) -> str:
    value = compiler.process(element.clauses, **kw)
    return f"CASE WHEN json_type({value}) = 'array' THEN json_array_length({value}) END"
