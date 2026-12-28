"""The deploy files carry the analytics settings: the Helm chart (rendered for real in
review with ``helm template``) and the compose file ``reflowfy init`` writes."""

from pathlib import Path

import yaml

ROOT = Path(__file__).parents[2] / "reflowfy"
CHART = ROOT / "helm/reflowfy"


def test_the_chart_gives_the_manager_its_clickhouse_settings() -> None:
    templates = CHART / "templates"
    include = '{{- include "reflowfy.analytics.env" . | nindent 12 }}'
    assert include in (templates / "reflow-manager.yaml").read_text()
    # The sync runs on the manager only
    assert include not in (templates / "api.yaml").read_text()
    assert include not in (templates / "worker.yaml").read_text()
    helpers = (templates / "_helpers.tpl").read_text()
    for variable in (
        "ANALYTICS_ENABLED",
        "CLICKHOUSE_URL",
        "CLICKHOUSE_USER",
        "CLICKHOUSE_PASSWORD",
        "CLICKHOUSE_DATABASE",
        "CLICKHOUSE_CLUSTER",
        "CLICKHOUSE_CA_CERTS",
        "ANALYTICS_RETENTION_DAYS",
        "ANALYTICS_SYNC_INTERVAL_SECONDS",
        "ANALYTICS_SYNC_BATCH",
        "ANALYTICS_SYNC_OVERLAP_SECONDS",
        "ANALYTICS_SYNC_LEASE_SECONDS",
        "ANALYTICS_MAX_HOLD_HOURS",
        "ANALYTICS_TRACEBACK_MAX_CHARS",
        "CLICKHOUSE_QUERY_USER",
        "CLICKHOUSE_QUERY_PASSWORD",
        "ANALYTICS_MAX_RANGE_DAYS",
        "ANALYTICS_QUERY_TIMEOUT_SECONDS",
        "ANALYTICS_MAX_RESULT_ROWS",
    ):
        assert f"- name: {variable}" in helpers, variable
    assert 'required "analytics.enabled needs clickhouse.endpoint' in helpers
    secret = (templates / "secret.yaml").read_text()
    assert "writer-password" in secret and "reader-password" in secret
    # The /analytics/* reader is set only when named: blank, the writer reads
    assert "{{- if $ch.users.reader }}\n- name: CLICKHOUSE_QUERY_USER" in helpers
    values = (CHART / "values.yaml").read_text()
    assert "analytics:" in values and "  enabled: false" in values
    assert "writerPassword: ''" in values and "maxHoldHours: 72" in values
    assert "reader: ''" in values and "readerPassword: ''" in values
    assert "maxRangeDays: 0" in values and "queryTimeoutSeconds: 10" in values
    assert "maxResultRows: 100000" in values
    # A reader without a password: an existing Secret need not hold its key
    assert "      key: reader-password\n      optional: true" in helpers


def test_the_scaffolded_compose_forwards_analytics_from_env() -> None:
    compose = (ROOT / "templates/docker-compose.yml").read_text()
    assert "ANALYTICS_ENABLED: ${ANALYTICS_ENABLED:-false}" in compose
    assert "CLICKHOUSE_URL: ${CLICKHOUSE_URL:-http://clickhouse:8123}" in compose
    # The local ClickHouse runs only with --profile analytics
    assert "profiles: ['analytics']" in compose
    assert compose.count("CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD:-reflowfy}") == 3
    assert "CLICKHOUSE_QUERY_USER: ${CLICKHOUSE_QUERY_USER:-}" in compose
    assert "CLICKHOUSE_CLUSTER: ${CLICKHOUSE_CLUSTER:-}" in compose
    assert "CLICKHOUSE_QUERY_PASSWORD: ${CLICKHOUSE_QUERY_PASSWORD:-}" in compose
    assert "ANALYTICS_MAX_RESULT_ROWS: ${ANALYTICS_MAX_RESULT_ROWS:-100000}" in compose
    assert "ANALYTICS_QUERY_TIMEOUT_SECONDS: ${ANALYTICS_QUERY_TIMEOUT_SECONDS:-10}" in compose
    assert "ANALYTICS_MAX_RANGE_DAYS: ${ANALYTICS_MAX_RANGE_DAYS:-0}" in compose


def test_telemetry_is_off_by_default_and_wired_when_on() -> None:
    values = (CHART / "values.yaml").read_text()
    assert "telemetry:\n  enabled: false" in values and "collectorPassword: ''" in values
    collector = (CHART / "templates/otel-collector.yaml").read_text()
    assert collector.startswith("{{- if .Values.telemetry.enabled }}")
    assert "telemetry.enabled needs analytics.enabled" in collector
    helpers = (CHART / "templates/_helpers.tpl").read_text()
    for variable in ("TELEMETRY_ENABLED", "TELEMETRY_DATABASE", "TELEMETRY_RETENTION_DAYS"):
        assert f"- name: {variable}" in helpers, variable
    assert 'value: "authorization=Bearer%20$(OTLP_TOKEN)"' in helpers
    compose = (ROOT / "templates/docker-compose.yml").read_text()
    assert "profiles: ['telemetry']" in compose
    assert "TELEMETRY_ENABLED: ${TELEMETRY_ENABLED:-false}" in compose
    # No token set, no header: spans may go to an APM server that is not ours
    for service in ("reflow-manager", "api"):
        environment = yaml.safe_load(compose)["services"][service]["environment"]
        headers = environment["OTEL_EXPORTER_OTLP_HEADERS"]
        assert "${OTLP_TOKEN:+authorization=Bearer%20${OTLP_TOKEN}}" in headers, service
    assert "OTLP_TOKEN: ${OTLP_TOKEN:-}" in compose
    # Each password's key is there when that password is set, whichever others are not
    secret = (CHART / "templates/secret.yaml").read_text()
    for user in ("writer", "reader", "collector"):
        assert f"{{{{- if .Values.clickhouse.{user}Password }}}}\n  {user}-password:" in secret


def test_the_collector_pod_takes_the_settings_of_every_pod() -> None:
    """Private registries' pull secrets were left out of its own copy of them."""
    collector = (CHART / "templates/otel-collector.yaml").read_text()
    assert '{{- include "reflowfy.podCommon" . | nindent 6 }}' in collector
    assert '{{- include "reflowfy.containerSecurity" . | nindent 10 }}' in collector


def test_every_collector_configuration_is_closed_and_makes_no_tables() -> None:
    """The scaffold's and the chart's: the token is asked for, and the schema is ours."""
    for path in ("templates/otel-collector.yaml", "helm/reflowfy/templates/otel-collector.yaml"):
        text = (ROOT / path).read_text()
        assert "authenticator: bearertokenauth" in text and "token: ${env:OTLP_TOKEN}" in text
        assert "create_schema: false" in text, path


def test_one_collector_version_everywhere() -> None:
    """The otel tables have the columns of this version's exporter."""
    image = "otel/opentelemetry-collector-contrib:0.167.0"
    infra = ROOT.parent / "docker-compose.e2e-infra.yml"
    for path in (CHART / "values.yaml", ROOT / "templates/docker-compose.yml", infra):
        assert image in path.read_text(), path
