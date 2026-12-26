"""Times between Postgres (naive UTC, to the microsecond) and ClickHouse (``DateTime64(3)``)."""

from datetime import datetime, timezone
from typing import Optional


def aware(moment: datetime) -> datetime:
    """``moment`` in UTC; one without a zone is UTC already, as Postgres stores it (the
    ClickHouse client would read it in this process's local timezone)."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def to_ms(moment: datetime) -> datetime:
    """``moment`` in UTC at ClickHouse's precision, so a Postgres time orders, pages and
    compares like the copy history holds."""
    moment = aware(moment)
    return moment.replace(microsecond=moment.microsecond // 1000 * 1000)


def at(moment: datetime) -> str:
    """A time as a ``DateTime64(3, 'UTC')`` parameter: text, which the server parses to
    the millisecond whatever the client's version (a ``datetime`` was sent to the second
    by older clickhouse-connect releases, and a cursor then skipped the rest of it)."""
    return aware(moment).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def iso(moment: datetime) -> str:
    return aware(moment).isoformat()


def maybe_iso(moment: Optional[datetime]) -> Optional[str]:
    return None if moment is None else iso(moment)
