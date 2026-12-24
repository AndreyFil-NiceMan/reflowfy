"""Which database errors pass on their own: the one definition for the manager."""

from typing import Tuple, Type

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


def next_backoff(previous: float, longest: float = 60.0) -> float:
    """Seconds to wait before trying again: 5, doubling up to ``longest``."""
    return min(max(previous * 2, 5.0), longest)
