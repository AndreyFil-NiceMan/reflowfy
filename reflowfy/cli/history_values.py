"""The chart values of run history (ClickHouse) and telemetry, from the environment or
``.env``: the variables the manager and ``reflowfy analytics`` read, read by the same
settings class, so what ``analytics init`` made is what the deployed services use."""

import os
from typing import Dict, List
from urllib.parse import urlsplit

from reflowfy.analytics.settings import AnalyticsSettings


def _env(name: str) -> str:
    return os.getenv(name, "").strip()


def check_address(url: str, setting: str) -> None:
    """The address is a plain chart value: printed, and on helm's command line."""
    if "@" in urlsplit(url).netloc:
        raise ValueError(
            f"{setting} holds a user or password: put them in CLICKHOUSE_USER and "
            "CLICKHOUSE_PASSWORD"
        )


def history_values() -> Dict[str, str]:
    """Chart value -> its setting; empty when history is off. Raises ``ValueError`` for
    settings that cannot work."""
    settings = AnalyticsSettings.from_env()
    if not settings.enabled:
        if settings.telemetry:
            raise ValueError(
                "TELEMETRY_ENABLED needs ANALYTICS_ENABLED: the spans go to the same ClickHouse"
            )
        return {}
    check_address(settings.url, "CLICKHOUSE_URL")
    values = {
        "analytics.enabled": "true",
        "analytics.retentionDays": str(settings.retention_days),
        "analytics.tracebackMaxChars": str(settings.traceback_max_chars),
        "analytics.syncIntervalSeconds": str(settings.sync_interval_seconds),
        "analytics.syncBatch": str(settings.sync_batch),
        "analytics.syncOverlapSeconds": str(settings.sync_overlap_seconds),
        "analytics.syncLeaseSeconds": str(settings.lease_seconds),
        "analytics.maxHoldHours": str(settings.max_hold_hours),
        "analytics.maxRangeDays": str(settings.max_range_days),
        "analytics.queryTimeoutSeconds": str(settings.query_timeout_seconds),
        "analytics.maxResultRows": str(settings.max_result_rows),
        "clickhouse.endpoint": settings.url,
        "clickhouse.database": settings.database,
        "clickhouse.cluster": settings.cluster,
        "clickhouse.caSecret": _env("CLICKHOUSE_CA_SECRET"),
        "clickhouse.users.writer": settings.user,
        "clickhouse.users.reader": settings.query_user,
        "clickhouse.users.collector": _env("CLICKHOUSE_COLLECTOR_USER"),
        "clickhouse.existingSecret": _env("CLICKHOUSE_EXISTING_SECRET"),
    }
    if not values["clickhouse.existingSecret"]:
        values["clickhouse.writerPassword"] = settings.password
        values["clickhouse.readerPassword"] = settings.query_password
        values["clickhouse.collectorPassword"] = os.getenv("CLICKHOUSE_COLLECTOR_PASSWORD", "")
    if settings.telemetry:
        values["telemetry.enabled"] = "true"
        values["telemetry.database"] = settings.telemetry_database
        values["telemetry.retentionDays"] = str(settings.telemetry_retention_days)
        values["telemetry.collector.image"] = _env("OTEL_COLLECTOR_IMAGE")
        values["telemetry.existingSecret"] = _env("OTLP_TOKEN_SECRET")
        if not values["telemetry.existingSecret"]:
            values["telemetry.token"] = _env("OTLP_TOKEN")
    return {key: value for key, value in values.items() if value}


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
