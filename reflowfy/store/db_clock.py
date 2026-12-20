"""The database's clock, for timestamps that several processes compare.

``jobs.completed_at`` is written by workers, by the manager's cancel and lease sweep
and by the routes; ``executions.completed_at`` by whichever manager ends the run. Each
used its own ``datetime.now()``, so a worker whose clock ran behind stamped its jobs
earlier than they finished, out of order with the others (a history read by
``completed_at`` would skip them). :func:`utc_now` is the time on the database, the
one clock every writer shares.

The columns are ``TIMESTAMP`` without a time zone holding UTC, so it is the UTC wall
time, not ``now()`` (a ``timestamptz``, converted to the session's ``TimeZone`` when
stored). ``statement_timestamp()`` rather than ``now()``: the time of the write, not
of the transaction's start.
"""

from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session
from sqlalchemy.sql.expression import FunctionElement
from sqlalchemy.types import DateTime


class utc_now(FunctionElement[datetime]):
    """The database's current UTC time, as a naive ``TIMESTAMP``: ``utc_now()``."""

    type = DateTime()
    inherit_cache = True
    name = "utc_now"


@compiles(utc_now, "postgresql")
def _postgres_utc_now(element: utc_now, compiler: Any, **kw: Any) -> str:
    return "timezone('UTC', statement_timestamp())"


@compiles(utc_now)
def _sqlite_utc_now(element: utc_now, compiler: Any, **kw: Any) -> str:
    # The unit tests' SQLite: its 'now' is UTC; %f is seconds with milliseconds.
    return "strftime('%Y-%m-%d %H:%M:%f', 'now')"


def database_now(db: Session) -> datetime:
    """The database's UTC time now: the "now" to compare times stamped with
    :func:`utc_now` against (this process's clock may be off from it)."""
    return db.execute(select(utc_now())).scalar_one()
