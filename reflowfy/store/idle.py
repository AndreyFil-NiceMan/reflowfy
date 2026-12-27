"""The times a run lay ended before a retry opened it again (``executions.idle_periods``)."""

from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, Mapping, NamedTuple, Optional

_MILLISECOND = timedelta(milliseconds=1)


class Retry(NamedTuple):
    """What a retry put back in the queue."""

    jobs: int
    records: Optional[int] = None
    """How many failed records, when those ran again and not whole jobs."""
    error_type: Optional[str] = None
    """The one error type it was limited to."""


def idle_period(ended: datetime, reopened: datetime) -> Dict[str, str]:
    """One of them as the row keeps it: to the millisecond, as the run lists compare times, so
    Postgres (``idle_ms``) and :func:`idle_millis` of a listed row sort a run alike."""
    return {
        "ended_at": ended.isoformat(timespec="milliseconds"),
        "reopened_at": reopened.isoformat(timespec="milliseconds"),
    }


def idle_millis(periods: Iterable[Mapping[str, Any]]) -> int:
    """How long they are together."""
    return sum(
        (datetime.fromisoformat(p["reopened_at"]) - datetime.fromisoformat(p["ended_at"]))
        // _MILLISECOND
        for p in periods
    )
