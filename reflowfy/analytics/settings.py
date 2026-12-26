"""The analytics settings, read from the environment once per use."""

import os
from dataclasses import Field, dataclass, field, fields, replace
from typing import Any, Dict, Mapping, Optional, Union
from urllib.parse import urlsplit

from reflowfy.core.secrets import mask_url_password

TRUE = frozenset({"1", "true", "yes", "on"})


def _int(env: Mapping[str, str], name: str, default: int, minimum: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name}={raw!r} is not a whole number") from None
    if value < minimum:
        raise ValueError(f"{name}={value} is below {minimum}")
    return value


def _env(
    variable: str, default: Union[str, int], minimum: int = 0, as_written: bool = False
) -> Any:
    """A setting read from ``variable``; unset or blank: ``default``."""
    metadata = {"variable": variable, "minimum": minimum, "as_written": as_written}
    return field(default=default, metadata=metadata)


def _read(env: Mapping[str, str], setting: "Field[Any]") -> Any:
    name, default = setting.metadata["variable"], setting.default
    if isinstance(default, bool):
        return env.get(name, "").strip().lower() in TRUE
    if isinstance(default, int):
        return _int(env, name, default, setting.metadata["minimum"])
    value = env.get(name, "")
    return value if setting.metadata["as_written"] else value.strip() or str(default)


@dataclass(frozen=True)
class AnalyticsSettings:
    """Where history goes and how it is copied.

    ``url`` is ClickHouse's HTTP interface (``https://ch.internal:8443``), checked when
    the settings are made: a URL that cannot work is a settings error naming it, not a
    failed connect. ``cluster`` set means a replicated cluster: tables are created ``ON
    CLUSTER`` with the ``Replicated`` engines.
    """

    enabled: bool = _env("ANALYTICS_ENABLED", False)
    url: str = _env("CLICKHOUSE_URL", "")
    user: str = _env("CLICKHOUSE_USER", "default")
    password: str = _env("CLICKHOUSE_PASSWORD", "", as_written=True)
    database: str = _env("CLICKHOUSE_DATABASE", "reflowfy")
    cluster: str = _env("CLICKHOUSE_CLUSTER", "")
    ca_certs: str = _env("CLICKHOUSE_CA_CERTS", "")
    retention_days: int = _env("ANALYTICS_RETENTION_DAYS", 30, minimum=1)
    sync_interval_seconds: int = _env("ANALYTICS_SYNC_INTERVAL_SECONDS", 10, minimum=1)
    sync_batch: int = _env("ANALYTICS_SYNC_BATCH", 10_000, minimum=1)
    sync_overlap_seconds: int = _env("ANALYTICS_SYNC_OVERLAP_SECONDS", 30)
    lease_seconds: int = _env("ANALYTICS_SYNC_LEASE_SECONDS", 60, minimum=1)
    max_hold_hours: int = _env("ANALYTICS_MAX_HOLD_HOURS", 72)
    traceback_max_chars: int = _env("ANALYTICS_TRACEBACK_MAX_CHARS", 4000)
    #: Seconds one ClickHouse request may take; 0: half the lease (``request_timeout_seconds``).
    request_timeout: float = 0
    #: The ``/analytics/*`` routes' ClickHouse user: a read-only one, separate from the
    #: writer the sync uses. Unset: the writer's.
    query_user: str = _env("CLICKHOUSE_QUERY_USER", "")
    query_password: str = _env("CLICKHOUSE_QUERY_PASSWORD", "", as_written=True)
    #: The widest time range one ``/analytics/*`` request may ask for; 0: the retention.
    max_range_days: int = _env("ANALYTICS_MAX_RANGE_DAYS", 0)
    #: Seconds one ``/analytics/*`` query may run (ClickHouse's ``max_execution_time``).
    query_timeout_seconds: int = _env("ANALYTICS_QUERY_TIMEOUT_SECONDS", 10, minimum=1)
    #: Rows one ``/analytics/*`` query may return before ClickHouse refuses it.
    max_result_rows: int = _env("ANALYTICS_MAX_RESULT_ROWS", 100_000, minimum=1)
    #: Spans and metrics the collector writes to this ClickHouse (``telemetry.py``): their
    #: tables are made by ``analytics init`` and read by the trace and system routes.
    telemetry: bool = _env("TELEMETRY_ENABLED", False)
    telemetry_database: str = _env("TELEMETRY_DATABASE", "otel")
    telemetry_retention_days: int = _env("TELEMETRY_RETENTION_DAYS", 30, minimum=1)

    def __post_init__(self) -> None:
        if self.url:
            parts = urlsplit(self.url)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                raise ValueError(
                    "CLICKHOUSE_URL must be http(s)://host[:port] (ClickHouse's HTTP "
                    f"interface), not {mask_url_password(self.url)!r}"
                )

    @property
    def request_timeout_seconds(self) -> float:
        """How long one ClickHouse request may take: ``request_timeout`` when set (a
        caller with a budget of its own, the retry check), else half the sync's lease (at
        most 30 s), so a stalled insert gives up while this manager still holds the lease.
        A batch it gave up on is sent again with its token, so one that did land is kept
        once."""
        return self.request_timeout or max(1, min(30, self.lease_seconds // 2))

    @property
    def range_days(self) -> int:
        """The widest range a query may cover: ``max_range_days``, else the retention
        (older rows are gone)."""
        return self.max_range_days or self.retention_days

    def reader(self) -> "AnalyticsSettings":
        """These settings as the query routes' client sees them: the query user (the
        writer when none is set), each request given the query timeout."""
        own = bool(self.query_user)
        return replace(
            self,
            user=self.query_user if own else self.user,
            password=self.query_password if own else self.password,
            request_timeout=self.query_timeout_seconds + 5,
        )

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "AnalyticsSettings":
        env = os.environ if env is None else env
        settings = cls(**{f.name: _read(env, f) for f in fields(cls) if f.metadata})
        if settings.enabled and not settings.url:
            raise ValueError("ANALYTICS_ENABLED is set but CLICKHOUSE_URL is not")
        return settings

    def by_variable(self) -> Dict[str, Union[str, int]]:
        """The settings under the names of their variables."""
        return {f.metadata["variable"]: getattr(self, f.name) for f in fields(self) if f.metadata}
