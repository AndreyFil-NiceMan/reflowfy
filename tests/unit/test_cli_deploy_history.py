"""`reflowfy deploy` sends run history, telemetry and Kibana to the chart on every deploy
(helm starts from the chart's defaults each time). Nothing is executed."""

from pathlib import Path
from typing import Any, Dict, List

import pytest
import yaml

from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.cli.deploy_values import CHART_VALUES
from reflowfy.cli.history_values import history_values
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
    for name in {*FULL, *CHART_VALUES, "KIBANA_URL"} | {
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
    _set_env(monkeypatch, **FULL)
    sent = history_values(telemetry=True)
    _set_env(monkeypatch, CLICKHOUSE_EXISTING_SECRET="ch", OTLP_TOKEN_SECRET="otlp")
    sent.update(history_values(telemetry=True))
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
    values = history_values(telemetry=False)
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
    read = {*FULL, "CLICKHOUSE_EXISTING_SECRET", "OTLP_TOKEN_SECRET"}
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


def test_what_helm_would_read_as_syntax_is_escaped(calls: List[Dict[str, Any]]) -> None:
    assert deploy(*BASE, "--kafka-topic", "x,{y}\\z", "--kafka-password", "x,{y}\\z").exit_code == 0
    assert set_map(calls[0]["cmd"])["kafka.topic"] == r"x\,\{y\}\\z"
    assert secrets(calls[0])["kafka.sasl.password"] == "x,{y}\\z"  # a file has no escapes


# ----- deploy/values.yaml beats .env ---------------------------------------------------


def _values_file(text: str) -> None:
    Path("deploy").mkdir(exist_ok=True)
    Path("deploy/values.yaml").write_text(text)


def test_the_values_file_beats_the_history_settings_of_env(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, **FULL)
    _values_file(
        "analytics: {retentionDays: 7}\n"
        "clickhouse: {endpoint: 'https://mine:8443', users: {writer: me}}\n"
        "observability: {kibanaUrl: 'https://k', logLevel: DEBUG}\n"
    )
    _set_env(monkeypatch, KIBANA_URL="https://other", LOG_LEVEL="INFO")
    result = deploy(*BASE)
    assert result.exit_code == 0, result.output
    sent = set_map(calls[0]["cmd"])
    assert not {
        "analytics.retentionDays",
        "clickhouse.endpoint",
        "clickhouse.users.writer",
        "observability.kibanaUrl",
        "observability.logLevel",
    } & set(sent)
    assert sent["analytics.enabled"] == "true"
    said = " ".join(result.output.split())
    assert "Run history: https://mine:8443 as me (telemetry on)" in said
    assert "analytics.retentionDays = 7 from deploy/values.yaml; the run history settings" in said


def test_a_history_of_the_values_file_alone_is_on(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _values_file(
        "analytics: {enabled: true}\nclickhouse: {endpoint: 'https://mine:8443'}\n"
        "telemetry: {enabled: true}\n"
    )
    # The chart's own collector: it refuses an endpoint beside it.
    _set_env(monkeypatch, OTEL_EXPORTER_OTLP_ENDPOINT="http://apm:8200")
    result = deploy(*BASE)
    assert result.exit_code == 0, result.output
    assert "Run history: https://mine:8443 (telemetry on)" in result.output
    assert "observability.otel.endpoint" not in set_map(calls[0]["cmd"])


@pytest.mark.parametrize(
    "file, secret, password",
    [
        ("{existingSecret: mine}", None, False),  # the chart prefers the secret
        ("{writerPassword: mine}", None, False),
        ("{}", None, True),
    ],
)
def test_a_password_of_env_never_replaces_the_files(
    calls: List[Dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    file: str,
    secret: str,
    password: bool,
) -> None:
    _set_env(monkeypatch, **FULL)
    _values_file(f"clickhouse: {file}\n")
    assert deploy(*BASE).exit_code == 0
    assert set_map(calls[0]["cmd"]).get("clickhouse.existingSecret") == secret
    assert ("clickhouse.writerPassword" in secrets(calls[0])) is password


def test_the_files_password_beats_the_secret_env_names(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, **FULL, CLICKHOUSE_EXISTING_SECRET="envs")
    _values_file("clickhouse: {writerPassword: mine}\n")
    assert deploy(*BASE).exit_code == 0
    assert set_map(calls[0]["cmd"])["clickhouse.existingSecret"] == ""


def test_a_history_turned_off_in_the_file_sends_nothing_of_env(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, **FULL, OTEL_EXPORTER_OTLP_ENDPOINT="http://apm:8200")
    _values_file("analytics: {enabled: false}\n")
    result = deploy(*BASE)
    assert result.exit_code == 0 and "Run history: off" in result.output, result.output
    sent = set_map(calls[0]["cmd"])
    # The chart refuses telemetry without history.
    assert not [k for k in sent if k.startswith(("analytics.", "clickhouse.", "telemetry."))]
    assert sent["observability.otel.endpoint"] == "http://apm:8200"


def test_env_still_counts_when_the_file_turns_history_on(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The password belongs in .env. It was dropped, and the manager signed in without one."""
    names = ("CLICKHOUSE_USER", "CLICKHOUSE_PASSWORD", "OTLP_TOKEN", "OTEL_COLLECTOR_IMAGE")
    _set_env(monkeypatch, **{name: FULL[name] for name in names})
    _values_file(
        "analytics: {enabled: true}\nclickhouse: {endpoint: 'https://mine:8443'}\n"
        "telemetry: {enabled: true}\n"
    )
    result = deploy(*BASE)
    assert "https://mine:8443 as writer (telemetry on)" in result.output, result.output
    sent, hidden = set_map(calls[0]["cmd"]), secrets(calls[0])
    assert sent["clickhouse.users.writer"] == "writer"
    assert sent["telemetry.collector.image"] == "mirror/otel:1"
    assert hidden["clickhouse.writerPassword"] == "w,{pw}"
    assert hidden["telemetry.token"] == "otlp-t0ken"
    # What .env does not set stays the chart's.
    assert "clickhouse.database" not in sent and "analytics.retentionDays" not in sent


def test_the_files_address_is_enough_for_a_history_of_env(
    calls: List[Dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_env(monkeypatch, ANALYTICS_ENABLED="true")
    _values_file("clickhouse: {endpoint: 'https://mine:8443'}\n")
    assert "https://mine:8443 as default (telemetry off)" in deploy(*BASE).output


def test_telemetry_of_the_file_without_history_is_refused(calls: List[Dict[str, Any]]) -> None:
    _values_file("telemetry: {enabled: true}\n")
    result = deploy(*BASE)
    assert result.exit_code == 1 and calls == []
    assert "telemetry.enabled needs analytics.enabled" in " ".join(result.output.split())


@pytest.mark.parametrize("how", ["file", "--set"])
@pytest.mark.parametrize(
    "address, said",
    [
        ("https://u:hunter2@ch:8443", "holds a user or password"),
        ("u:hunter2@ch:8443", "holds a user or password"),
        ("https://ch:8443/?user=u&password=hunter2", "holds a user or password"),
        ("https://u:hunter2\u2100@ch", "holds a user or password"),  # urllib quotes this one
        ("ch:8443", "must be http(s)://host"),
    ],
)
def test_an_address_that_cannot_be_sent_is_refused_wherever_it_comes_from(
    calls: List[Dict[str, Any]], how: str, address: str, said: str
) -> None:
    if how == "file":
        _values_file(f"analytics: {{enabled: true}}\nclickhouse: {{endpoint: '{address}'}}\n")
        result = deploy(*BASE)
    else:
        result = deploy(*BASE, "--set", f"analytics.enabled=true,clickhouse.endpoint={address}")
    assert result.exit_code == 1 and calls == []
    said_all = " ".join(result.output.split())
    assert said in said_all and "clickhouse.endpoint must be " in said_all
    assert "hunter2" not in result.output
