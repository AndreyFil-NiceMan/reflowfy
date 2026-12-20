"""The deploy files carry the analytics settings: the Helm chart (rendered for real in
review with ``helm template``) and the compose file ``reflowfy init`` writes."""

from pathlib import Path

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
        "ANALYTICS_MAX_HOLD_HOURS",
        "ANALYTICS_TRACEBACK_MAX_CHARS",
    ):
        assert f"- name: {variable}" in helpers, variable
    assert 'required "analytics.enabled needs clickhouse.endpoint' in helpers
    assert "writer-password" in (templates / "secret.yaml").read_text()
    values = (CHART / "values.yaml").read_text()
    assert "analytics:" in values and "  enabled: false" in values
    assert "writerPassword: ''" in values and "maxHoldHours: 72" in values


def test_the_scaffolded_compose_forwards_analytics_from_env() -> None:
    compose = (ROOT / "templates/docker-compose.yml").read_text()
    assert "ANALYTICS_ENABLED: ${ANALYTICS_ENABLED:-false}" in compose
    assert "CLICKHOUSE_URL: ${CLICKHOUSE_URL:-http://clickhouse:8123}" in compose
    # The local ClickHouse runs only with --profile analytics
    assert "profiles: ['analytics']" in compose
    assert compose.count("CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD:-reflowfy}") == 2
