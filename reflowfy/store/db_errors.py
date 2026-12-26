"""What a database error means, for the manager and the worker.

They wait for different ones on purpose. The manager also waits out statements the server
refused (``TRANSIENT_DB_ERRORS`` holds every ``DBAPIError``): the rows are its state, so
doing it again is all it can do. The worker holds a job in hand and waits only while the
server is unreachable (:func:`is_unreachable`); a refused statement is an answer.
"""

import asyncio
from typing import Dict, Tuple, Type

from sqlalchemy.exc import DataError, DBAPIError, PendingRollbackError
from sqlalchemy.exc import TimeoutError as PoolTimeout

# The database (or a connection to it) went away or did not answer in time. What was being
# done is safe to do again: the rows are the state, and every write is a compare-and-set.
#
# - DBAPIError: the server refused, dropped or failed the statement (a restart, a failover).
# - PoolTimeout: every pooled connection was busy for the whole pool timeout. It is no
#   DBAPIError, so a 40 s stall of PostgreSQL failed healthy runs for good.
# - PendingRollbackError: the session still holds the transaction an earlier error broke;
#   it works again after a rollback.
TRANSIENT_DB_ERRORS: Tuple[Type[Exception], ...] = (
    DBAPIError,
    PoolTimeout,
    PendingRollbackError,
)

# The value itself is refused (too long for its column, no valid number): it is refused again
# every time. A subclass of DBAPIError, so caught before the ones above.
PERMANENT_DB_ERRORS: Tuple[Type[Exception], ...] = (DataError,)

_DEADLOCK_DETECTED = "40P01"


def sqlstate(error: BaseException) -> str:
    """The driver's SQLSTATE ("" without one)."""
    driver = getattr(error, "orig", error)
    return getattr(driver, "sqlstate", None) or getattr(driver, "pgcode", "") or ""


def database_error_fields(error: Exception) -> Dict[str, str]:
    """What a log line may say of the error: no SQL, parameters or DSN."""
    driver = getattr(error, "orig", error)
    return {"db_error_type": type(driver).__name__, "db_sqlstate": sqlstate(error) or "unknown"}


def is_unreachable(error: BaseException) -> bool:
    """Disconnect, pool timeout or PostgreSQL refusing connections during restart."""
    # asyncio.TimeoutError: the driver's connect timeout (an OSError only since Python 3.11).
    if isinstance(error, (OSError, asyncio.TimeoutError, PoolTimeout)):
        return True
    code = sqlstate(error)
    return (
        isinstance(error, DBAPIError)
        and error.connection_invalidated
        or code.startswith("08")
        or code in {"53300", "57P01", "57P02", "57P03"}
    )


def is_deadlock(error: BaseException) -> bool:
    """PostgreSQL ended this transaction to let the other one of a deadlock go on."""
    return sqlstate(error) == _DEADLOCK_DETECTED


def next_backoff(previous: float, longest: float = 60.0) -> float:
    """Seconds to wait before trying again: 5, doubling up to ``longest``."""
    return min(max(previous * 2, 5.0), longest)
