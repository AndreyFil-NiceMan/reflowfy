"""The chart values of run history (ClickHouse) and telemetry, from the environment or
``.env``: the variables the manager and ``reflowfy analytics`` read, read by the same
settings class, so what ``analytics init`` made is what the deployed services use."""

import os
from typing import Dict, List, Tuple, Union
from urllib.parse import urlsplit

from reflowfy.analytics.settings import TRUE, AnalyticsSettings


def _env(name: str) -> str:
    return os.getenv(name, "").strip()


def is_on(name: str) -> bool:
    """An on/off variable, read as the manager reads it."""
    return _env(name).lower() in TRUE


def check_address(url: str, setting: str) -> None:
    """The address is a plain chart value: printed, and on helm's command line. What is wrong
    with it is said without quoting it, since it can hold a password."""
    try:
        parts = urlsplit(url)
        usable = parts.scheme in ("http", "https") and bool(parts.hostname)
    except ValueError:  # urllib's own message quotes the address
        parts, usable = urlsplit(""), False
    if "@" in url or parts.query:
        raise ValueError(
            f"{setting} must be only http(s)://host[:port]. If it holds a user or password, put "
            "them in CLICKHOUSE_USER and CLICKHOUSE_PASSWORD"
        )
    if not usable:
        raise ValueError(f"{setting} must be http(s)://host[:port], ClickHouse's HTTP interface")


def history_values(telemetry: bool, address: str = "") -> Dict[str, str]:
    """Chart value -> its setting, for a release with history on. ``address``: ClickHouse's, when
    a values file or ``--set`` has it. Raises ``ValueError`` for settings that cannot work."""
    url = _env("CLICKHOUSE_URL")
    if not (address or url):
        raise ValueError(
            "Run history is on but CLICKHOUSE_URL is not set (nor clickhouse.endpoint in a "
            "values file)"
        )
    check_address(address or url, "clickhouse.endpoint" if address else "CLICKHOUSE_URL")
    # Whether it is on and where it goes are settled above, and not by the environment alone.
    settings = AnalyticsSettings.from_env(
        {**os.environ, "ANALYTICS_ENABLED": "", "CLICKHOUSE_URL": ""}
    )
    # On in .env: its defaults too, the ones `reflowfy analytics init` used. On in a values file
    # alone: only what .env really sets, so the chart's own defaults stay.
    everything = is_on("ANALYTICS_ENABLED")
    rows: List[Tuple[str, str, Union[str, int]]] = [
        ("ANALYTICS_ENABLED", "analytics.enabled", "true" if everything else ""),
        ("ANALYTICS_RETENTION_DAYS", "analytics.retentionDays", settings.retention_days),
        (
            "ANALYTICS_TRACEBACK_MAX_CHARS",
            "analytics.tracebackMaxChars",
            settings.traceback_max_chars,
        ),
        (
            "ANALYTICS_SYNC_INTERVAL_SECONDS",
            "analytics.syncIntervalSeconds",
            settings.sync_interval_seconds,
        ),
        ("ANALYTICS_SYNC_BATCH", "analytics.syncBatch", settings.sync_batch),
        (
            "ANALYTICS_SYNC_OVERLAP_SECONDS",
            "analytics.syncOverlapSeconds",
            settings.sync_overlap_seconds,
        ),
        ("ANALYTICS_SYNC_LEASE_SECONDS", "analytics.syncLeaseSeconds", settings.lease_seconds),
        ("ANALYTICS_MAX_HOLD_HOURS", "analytics.maxHoldHours", settings.max_hold_hours),
        ("ANALYTICS_MAX_RANGE_DAYS", "analytics.maxRangeDays", settings.max_range_days),
        (
            "ANALYTICS_QUERY_TIMEOUT_SECONDS",
            "analytics.queryTimeoutSeconds",
            settings.query_timeout_seconds,
        ),
        ("ANALYTICS_MAX_RESULT_ROWS", "analytics.maxResultRows", settings.max_result_rows),
        ("CLICKHOUSE_URL", "clickhouse.endpoint", url),
        ("CLICKHOUSE_DATABASE", "clickhouse.database", settings.database),
        ("CLICKHOUSE_CLUSTER", "clickhouse.cluster", settings.cluster),
        ("CLICKHOUSE_CA_SECRET", "clickhouse.caSecret", _env("CLICKHOUSE_CA_SECRET")),
        ("CLICKHOUSE_USER", "clickhouse.users.writer", settings.user),
        ("CLICKHOUSE_QUERY_USER", "clickhouse.users.reader", settings.query_user),
        (
            "CLICKHOUSE_COLLECTOR_USER",
            "clickhouse.users.collector",
            _env("CLICKHOUSE_COLLECTOR_USER"),
        ),
        (
            "CLICKHOUSE_EXISTING_SECRET",
            "clickhouse.existingSecret",
            _env("CLICKHOUSE_EXISTING_SECRET"),
        ),
    ]
    if not _env("CLICKHOUSE_EXISTING_SECRET"):
        rows += [
            ("CLICKHOUSE_PASSWORD", "clickhouse.writerPassword", settings.password),
            ("CLICKHOUSE_QUERY_PASSWORD", "clickhouse.readerPassword", settings.query_password),
            (
                "CLICKHOUSE_COLLECTOR_PASSWORD",
                "clickhouse.collectorPassword",
                os.getenv("CLICKHOUSE_COLLECTOR_PASSWORD", ""),
            ),
        ]
    if telemetry:
        secret = _env("OTLP_TOKEN_SECRET")
        rows += [
            (
                "TELEMETRY_ENABLED",
                "telemetry.enabled",
                "true" if is_on("TELEMETRY_ENABLED") else "",
            ),
            ("TELEMETRY_DATABASE", "telemetry.database", settings.telemetry_database),
            (
                "TELEMETRY_RETENTION_DAYS",
                "telemetry.retentionDays",
                settings.telemetry_retention_days,
            ),
            ("OTEL_COLLECTOR_IMAGE", "telemetry.collector.image", _env("OTEL_COLLECTOR_IMAGE")),
            ("OTLP_TOKEN_SECRET", "telemetry.existingSecret", secret),
            ("OTLP_TOKEN", "telemetry.token", "" if secret else _env("OTLP_TOKEN")),
        ]
    return {
        key: str(value) for name, key, value in rows if value != "" and (everything or _env(name))
    }


def history_notes(values: Dict[str, str]) -> List[str]:
    """What this deploy does with run history, said before helm runs."""
    if not values:
        return [
            "Run history: off (ANALYTICS_ENABLED or analytics.enabled turns it on). A history "
            "turned on by hand on the release is turned off by this deploy."
        ]
    telemetry = "on" if "telemetry.enabled" in values else "off"
    writer = values.get("clickhouse.users.writer")
    user = f" as {writer}" if writer else ""
    notes = [
        f"Run history: {values['clickhouse.endpoint']}{user} "
        f"(telemetry {telemetry}). `reflowfy analytics init` makes its tables."
    ]
    if _env("CLICKHOUSE_CA_CERTS") and not values.get("clickhouse.caSecret"):
        notes.append(
            "⚠️  CLICKHOUSE_CA_CERTS is a file on this machine, not in the cluster: put the CA "
            "in a secret under the key ca.crt and name it in CLICKHOUSE_CA_SECRET."
        )
    return notes
