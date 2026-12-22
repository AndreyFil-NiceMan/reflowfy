"""The chart values of run history (ClickHouse) and telemetry, from the environment or
``.env``: the variables the manager and ``reflowfy analytics`` read, read by the same
settings class, so what ``analytics init`` made is what the deployed services use."""

import os
from typing import Dict, List
from urllib.parse import urlsplit

from reflowfy.analytics.settings import AnalyticsSettings

#: Which jobs' traces the services keep; sent as set, the chart has the defaults.
_TRACES = {
    "observability.otel.tracesSamplerArg": "OTEL_TRACES_SAMPLER_ARG",
    "observability.otel.jobs.sampleRatio": "REFLOWFY_TRACE_SAMPLE_RATIO",
    "observability.otel.jobs.keepErrors": "REFLOWFY_TRACE_KEEP_ERRORS",
    "observability.otel.jobs.slowJobSeconds": "REFLOWFY_TRACE_SLOW_JOB_SECONDS",
    "observability.otel.jobs.steps": "REFLOWFY_TRACE_STEPS",
    "observability.otel.jobs.maxBufferedSpans": "REFLOWFY_TRACE_MAX_BUFFERED_SPANS",
}


def _env(name: str) -> str:
    return os.getenv(name, "").strip()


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
    if "@" in urlsplit(settings.url).netloc:
        # The address is a plain chart value: printed, and on helm's command line.
        raise ValueError(
            "CLICKHOUSE_URL holds a user or password: put them in CLICKHOUSE_USER and "
            "CLICKHOUSE_PASSWORD"
        )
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
        values.update({key: _env(name) for key, name in _TRACES.items()})
    return {key: value for key, value in values.items() if value}


def history_notes(values: Dict[str, str]) -> List[str]:
    """What this deploy does with run history, said before helm runs."""
    if not values:
        return [
            "Run history: off (ANALYTICS_ENABLED is not set). A history turned on by hand "
            "on the release is turned off by this deploy."
        ]
    telemetry = "on" if "telemetry.enabled" in values else "off"
    notes = [
        f"Run history: {values['clickhouse.endpoint']} as {values['clickhouse.users.writer']} "
        f"(telemetry {telemetry}). `reflowfy analytics init` makes its tables."
    ]
    if _env("CLICKHOUSE_CA_CERTS") and "clickhouse.caSecret" not in values:
        notes.append(
            "⚠️  CLICKHOUSE_CA_CERTS is a file on this machine, not in the cluster: put the CA "
            "in a secret under the key ca.crt and name it in CLICKHOUSE_CA_SECRET."
        )
    return notes
