"""The analytics settings, read from the environment once per use."""

import os
from dataclasses import dataclass
from typing import Mapping, Optional

TRUE = frozenset({"1", "true", "yes", "on"})


def _int(env: Mapping[str, str], name: str, default: int, minimum: int = 0) -> int:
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


@dataclass(frozen=True)
class AnalyticsSettings:
    """Where history goes and how it is copied.

    ``url`` is ClickHouse's HTTP interface (``https://ch.internal:8443``). The writer
    credentials are the sync's; the query user is for the read routes (phase 3), and
    falls back to the writer's. ``cluster`` set means a replicated cluster: tables are
    created ``ON CLUSTER`` with the ``Replicated`` engines.
    """

    enabled: bool = False
    url: str = ""
    user: str = "default"
    password: str = ""
    query_user: str = ""
    query_password: str = ""
    database: str = "reflowfy"
    cluster: str = ""
    ca_certs: str = ""
    retention_days: int = 30
    sync_interval_seconds: int = 10
    sync_batch: int = 10_000
    sync_overlap_seconds: int = 30
    lease_seconds: int = 60
    max_hold_hours: int = 72
    traceback_max_chars: int = 4000

    @property
    def request_timeout_seconds(self) -> int:
        """How long one ClickHouse request may take: half the sync's lease (at most 30 s),
        so a stalled insert gives up while this manager still holds the lease. A batch it
        gave up on is sent again with its token, so one that did land is kept once."""
        return max(1, min(30, self.lease_seconds // 2))

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "AnalyticsSettings":
        env = os.environ if env is None else env
        settings = cls(
            enabled=env.get("ANALYTICS_ENABLED", "").strip().lower() in TRUE,
            url=env.get("CLICKHOUSE_URL", "").strip(),
            user=env.get("CLICKHOUSE_USER", "").strip() or "default",
            password=env.get("CLICKHOUSE_PASSWORD", ""),
            query_user=env.get("CLICKHOUSE_QUERY_USER", "").strip(),
            query_password=env.get("CLICKHOUSE_QUERY_PASSWORD", ""),
            database=env.get("CLICKHOUSE_DATABASE", "").strip() or "reflowfy",
            cluster=env.get("CLICKHOUSE_CLUSTER", "").strip(),
            ca_certs=env.get("CLICKHOUSE_CA_CERTS", "").strip(),
            retention_days=_int(env, "ANALYTICS_RETENTION_DAYS", 30, minimum=1),
            sync_interval_seconds=_int(env, "ANALYTICS_SYNC_INTERVAL_SECONDS", 10, minimum=1),
            sync_batch=_int(env, "ANALYTICS_SYNC_BATCH", 10_000, minimum=1),
            sync_overlap_seconds=_int(env, "ANALYTICS_SYNC_OVERLAP_SECONDS", 30),
            lease_seconds=_int(env, "ANALYTICS_SYNC_LEASE_SECONDS", 60, minimum=1),
            max_hold_hours=_int(env, "ANALYTICS_MAX_HOLD_HOURS", 72),
            traceback_max_chars=_int(env, "ANALYTICS_TRACEBACK_MAX_CHARS", 4000),
        )
        if settings.enabled and not settings.url:
            raise ValueError("ANALYTICS_ENABLED is set but CLICKHOUSE_URL is not")
        return settings
