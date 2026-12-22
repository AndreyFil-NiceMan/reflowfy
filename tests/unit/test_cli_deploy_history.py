"""`reflowfy deploy` sends run history, telemetry and Kibana to the chart on every deploy
(helm starts from the chart's defaults each time). Nothing is executed."""

from pathlib import Path
from typing import Any, Dict, List

import pytest
import yaml

from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.cli.commands.deploy import _set_pair
from reflowfy.cli.history_values import _TRACES, history_values
from tests.unit.test_cli_deploy_unit import BASE, calls, deploy, secrets, set_map

__all__ = ["calls"]  # the fixture, shared rather than copied

VALUES = Path(__file__).parents[2] / "reflowfy/helm/reflowfy/values.yaml"
TEMPLATE = Path(__file__).parents[2] / "reflowfy/templates/.env.template"

FULL = {
    "ANALYTICS_ENABLED": "true",
    "ANALYTICS_RETENTION_DAYS": "90",
    "ANALYTICS_MAX_RESULT_ROWS": "2000000",
    "CLICKHOUSE_URL": "https://ch.internal:8443",
    "CLICKHOUSE_USER": "writer",
    "CLICKHOUSE_PASSWORD": "w,{pw}",
    "CLICKHOUSE_QUERY_USER": "reader",
    "CLICKHOUSE_QUERY_PASSWORD": "r-pw",
    "CLICKHOUSE_COLLECTOR_USER": "collector",
    "CLICKHOUSE_COLLECTOR_PASSWORD": "c-pw",
    "CLICKHOUSE_CLUSTER": "{cluster}",
    "CLICKHOUSE_CA_SECRET": "ch-ca",
    "TELEMETRY_ENABLED": "yes",
    "OTLP_TOKEN": "otlp-t0ken",
    "OTEL_COLLECTOR_IMAGE": "mirror/otel:1",
    "REFLOWFY_TRACE_KEEP_ERRORS": "false",
}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in {*FULL, *_TRACES.values(), "KIBANA_URL"} | {
        "CLICKHOUSE_CA_CERTS",
        "CLICKHOUSE_DATABASE",
        "CLICKHOUSE_EXISTING_SECRET",
        "OTLP_TOKEN_SECRET",
    }:
        monkeypatch.delenv(name, raising=False)


def _set_env(monkeypatch: pytest.MonkeyPatch, **values: str) -> None:
    for name, value in values.items():
        monkeypatch.setenv(name, value)


def test_what_the_env_says_reaches_the_chart(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, **FULL)
    result = deploy(*BASE, "--kibana-url", " https://kibana.internal ")
    assert result.exit_code == 0, result.output
    helm = calls[0]
    sent = set_map(helm["cmd"])
    assert sent["analytics.enabled"] == "true" and sent["telemetry.enabled"] == "true"
    assert sent["analytics.retentionDays"] == "90"
    assert sent["analytics.maxResultRows"] == "2000000"
    assert sent["analytics.maxRangeDays"] == "0"  # a zero is a setting, not a blank
    assert sent["clickhouse.endpoint"] == "https://ch.internal:8443"
    assert sent["clickhouse.users.writer"] == "writer"
    assert sent["clickhouse.users.reader"] == "reader"
    assert sent["clickhouse.users.collector"] == "collector"
    assert sent["clickhouse.caSecret"] == "ch-ca"
    assert sent["clickhouse.cluster"] == r"\{cluster\}"  # not a helm list
    assert sent["telemetry.collector.image"] == "mirror/otel:1"
    assert sent["observability.otel.jobs.keepErrors"] == "false"
    assert sent["observability.kibanaUrl"] == "https://kibana.internal"
    hidden = secrets(helm)
    assert hidden["clickhouse.writerPassword"] == "w,{pw}"  # a file has no escapes
    assert hidden["clickhouse.readerPassword"] == "r-pw"
    assert hidden["clickhouse.collectorPassword"] == "c-pw"
    assert hidden["telemetry.token"] == "otlp-t0ken"
    seen = " ".join(helm["cmd"]) + result.output
    assert not [s for s in ("w,{pw}", "r-pw", "c-pw", "otlp-t0ken") if s in seen]
    assert "https://ch.internal:8443 as writer (telemetry on)" in result.output


def test_every_value_sent_is_one_the_chart_has(monkeypatch: pytest.MonkeyPatch) -> None:
    """Helm ignores a key the chart does not know: a typo would turn nothing on."""
    _set_env(monkeypatch, **{**FULL, **{name: "1" for name in _TRACES.values()}})
    sent = history_values()
    _set_env(monkeypatch, CLICKHOUSE_EXISTING_SECRET="ch", OTLP_TOKEN_SECRET="otlp")
    sent.update(history_values())
    chart = yaml.safe_load(VALUES.read_text())
    for key in [*sent, "observability.kibanaUrl"]:
        node: Any = chart
        for part in key.split("."):
            assert part in node, key
            node = node[part]


def test_existing_secrets_are_named_and_no_password_is_sent(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, **FULL, CLICKHOUSE_EXISTING_SECRET="ch", OTLP_TOKEN_SECRET="otlp")
    result = deploy(*BASE)
    assert result.exit_code == 0, result.output
    sent = set_map(calls[0]["cmd"])
    assert sent["clickhouse.existingSecret"] == "ch"
    assert sent["telemetry.existingSecret"] == "otlp"
    assert not [k for k in secrets(calls[0]) if k.startswith(("clickhouse.", "telemetry."))]


def test_the_user_is_the_one_analytics_init_connects_as(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not the chart's reflowfy_writer: `analytics init` with the same .env used `default`."""
    _set_env(monkeypatch, ANALYTICS_ENABLED="true", CLICKHOUSE_URL="http://ch:8123")
    values = history_values()
    assert values["clickhouse.users.writer"] == AnalyticsSettings.from_env().user == "default"
    assert not [k for k in values if k.startswith("telemetry.") or "assword" in k]


def test_off_sends_nothing_and_says_what_it_resets(calls: List[Dict[str, Any]]) -> None:
    result = deploy(*BASE)
    assert result.exit_code == 0, result.output
    sent = set_map(calls[0]["cmd"])
    prefixes = ("analytics.", "clickhouse.", "telemetry.", "observability.")
    assert not [k for k in sent if k.startswith(prefixes)]
    assert "Run history: off" in result.output and "turned off by this deploy" in result.output


@pytest.mark.parametrize(
    "env, said",
    [
        ({"ANALYTICS_ENABLED": "true"}, "CLICKHOUSE_URL is not"),
        ({"TELEMETRY_ENABLED": "true"}, "TELEMETRY_ENABLED needs ANALYTICS_ENABLED"),
        ({**FULL, "CLICKHOUSE_URL": "https://u:s3cret@ch:8443"}, "holds a user or password"),
        ({**FULL, "ANALYTICS_RETENTION_DAYS": "a month"}, "ANALYTICS_RETENTION_DAYS='a month'"),
    ],
)
def test_settings_that_cannot_work_stop_before_helm(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch, env: Dict[str, str], said: str
) -> None:
    _set_env(monkeypatch, **env)
    result = deploy(*BASE)
    assert result.exit_code == 1 and said in result.output, result.output
    assert "s3cret" not in result.output
    assert calls == []


def test_the_env_template_names_the_variables_that_are_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A name misspelt in the scaffolded ``.env`` would be a setting nothing reads."""
    named = {
        line.split("=", 1)[0]
        for line in TEMPLATE.read_text().splitlines()
        if "=" in line and not line.startswith("#")
    }
    read = {*FULL, *_TRACES.values(), "CLICKHOUSE_EXISTING_SECRET", "OTLP_TOKEN_SECRET"}
    fine_tuning = {"ANALYTICS_MAX_RESULT_ROWS", "CLICKHOUSE_CLUSTER", "OTEL_COLLECTOR_IMAGE"}
    assert read - fine_tuning - named == set()
    assert {"KIBANA_URL", "CLICKHOUSE_DATABASE", "ANALYTICS_RETENTION_DAYS"} <= named
    prefixes = ("ANALYTICS_", "CLICKHOUSE_", "TELEMETRY_", "OTLP_")
    known = read | {"CLICKHOUSE_DATABASE"}
    assert {n for n in named if n.startswith(prefixes)} <= known  # no misspelt one


def test_a_ca_file_of_this_machine_is_pointed_out(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, **{**FULL, "CLICKHOUSE_CA_SECRET": ""}, CLICKHOUSE_CA_CERTS="/ca.pem")
    assert "name it in CLICKHOUSE_CA_SECRET" in deploy(*BASE).output
    _set_env(monkeypatch, CLICKHOUSE_CA_SECRET="ch-ca")
    assert "name it in CLICKHOUSE_CA_SECRET" not in deploy(*BASE).output


def test_what_helm_would_read_as_syntax_is_escaped() -> None:
    assert _set_pair("a.b", "x,{y}\\z") == ["--set", r"a.b=x\,\{y\}\\z"]
    assert _set_pair("a.password", "x,{y}\\z") == ["--set", "a.password=x,{y}\\z"]
