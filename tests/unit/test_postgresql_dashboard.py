"""Validate the provisioned PostgreSQL dashboard structure."""

import json
from pathlib import Path


def test_postgresql_dashboard():
    path = (
        Path(__file__).resolve().parents[2]
        / "deploy/observability/grafana/dashboards/reflowfy-postgresql.json"
    )
    dashboard = json.loads(path.read_text())
    assert dashboard["uid"] == "reflowfy-postgresql"
    panels = dashboard["panels"]
    assert len({panel["id"] for panel in panels}) == len(panels)
    assert all(panel["datasource"]["uid"] == "prometheus" for panel in panels)
    queries = " ".join(panel["targets"][0]["expr"] for panel in panels)
    assert "pg_stat_database_" in queries
    assert "container_memory_working_set_bytes" in queries
    assert "kube_pod_container_resource_limits" in queries
