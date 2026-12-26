"""The database's clock, for timestamps that several processes compare.

``jobs.completed_at`` is written by workers, by the manager's cancel and lease sweep
and by the routes; ``executions.completed_at`` by whichever manager ends the run. Each
used its own ``datetime.now()``, so a worker whose clock ran behind stamped its jobs
earlier than they finished, out of order with the others (a history read by
``completed_at`` would skip them). :func:`utc_now` is the time on the database, the
one clock every writer shares. ``jobs.next_attempt_at`` (:func:`utc_in`) is written by a
worker and read by the manager, which sends the job, then by the worker that claims it: with a
second between their clocks the claim refused a job that had just been sent.

The columns are ``TIMESTAMP`` without a time zone holding UTC, so it is the UTC wall
time, not ``now()`` (a ``timestamptz``, converted to the session's ``TimeZone`` when
stored). ``statement_timestamp()`` rather than ``now()``: the time of the write, not
of the transaction's start.
"""

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import Float, literal, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session
from sqlalchemy.sql.expression import FunctionElement
from sqlalchemy.types import DateTime


def host_now() -> datetime:
    """This host's clock, in the form the columns hold (naive UTC). Never compare it with a
    column stamped with :func:`utc_now`, and never write one with it."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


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


class utc_in(FunctionElement[datetime]):
    """The database's UTC time ``seconds`` from now: ``utc_in(30)``."""

    type = DateTime()
    inherit_cache = True
    name = "utc_in"

    def __init__(self, seconds: float):
        super().__init__(literal(float(seconds), Float()))


@compiles(utc_in, "postgresql")
def _postgres_utc_in(element: utc_in, compiler: Any, **kw: Any) -> str:
    seconds = compiler.process(element.clauses, **kw)
    return f"timezone('UTC', statement_timestamp() + make_interval(secs => {seconds}))"


@compiles(utc_in)
def _sqlite_utc_in(element: utc_in, compiler: Any, **kw: Any) -> str:
    seconds = compiler.process(element.clauses, **kw)
    return f"strftime('%Y-%m-%d %H:%M:%f', 'now', {seconds} || ' seconds')"


def database_now(db: Session) -> datetime:
    """The database's UTC time now: the "now" to compare times stamped with
    :func:`utc_now` against (this process's clock may be off from it)."""
    return db.execute(select(utc_now())).scalar_one()
