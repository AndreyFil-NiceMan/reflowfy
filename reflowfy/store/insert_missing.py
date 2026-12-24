"""Insert a row unless its key is taken: ``INSERT … ON CONFLICT DO NOTHING``.

A row created on first use ("read it, add it if missing") races: ``SELECT … FOR UPDATE``
of a row that does not exist locks nothing, so two sessions both find it missing and the
second insert fails on the primary key. Inserting it this way and then reading it (locked
if need be) cannot fail that way. Postgres in the services, SQLite in the unit tests.
"""

from typing import Any, Dict

from sqlalchemy import CursorResult
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session


def insert_missing(db: Session, model: Any, values: Dict[str, Any], *key: str) -> bool:
    """Insert ``values`` into ``model``'s table unless a row with that ``key`` (its columns) exists.

    True when this call inserted it. Not committed: the caller's transaction holds it.
    """
    insert = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
    result = db.execute(insert(model).values(**values).on_conflict_do_nothing(index_elements=key))
    return isinstance(result, CursorResult) and result.rowcount > 0
