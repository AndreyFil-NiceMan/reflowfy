"""The chart values of run history (ClickHouse) and telemetry, from the environment or
``.env``: the variables the manager and ``reflowfy analytics`` read, read by the same
settings class, so what ``analytics init`` made is what the deployed services use."""

import os
from typing import Dict, List
from urllib.parse import urlsplit

from reflowfy.analytics.settings import TRUE, AnalyticsSettings
from reflowfy.cli.deploy_values import HISTORY_VALUES

#: Credential -> the variable naming a Secret that holds it instead.
_IN_A_SECRET = {
    "CLICKHOUSE_PASSWORD": "CLICKHOUSE_EXISTING_SECRET",
    "CLICKHOUSE_QUERY_PASSWORD": "CLICKHOUSE_EXISTING_SECRET",
    "CLICKHOUSE_COLLECTOR_PASSWORD": "CLICKHOUSE_EXISTING_SECRET",
    "OTLP_TOKEN": "OTLP_TOKEN_SECRET",
}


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
    values = {name: _env(name) for name in HISTORY_VALUES}
    values.update((name, str(value)) for name, value in settings.by_variable().items())
    values["CLICKHOUSE_COLLECTOR_PASSWORD"] = os.getenv("CLICKHOUSE_COLLECTOR_PASSWORD", "")
    values["CLICKHOUSE_URL"] = url
    for name in ("ANALYTICS_ENABLED", "TELEMETRY_ENABLED"):
        values[name] = "true" if is_on(name) else ""
    for name, secret in _IN_A_SECRET.items():
        if values[secret]:
            values[name] = ""
    return {
        key: values[name]
        for name, key in HISTORY_VALUES.items()
        if values[name]
        and (everything or _env(name))
        and (telemetry or not key.startswith("telemetry."))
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
