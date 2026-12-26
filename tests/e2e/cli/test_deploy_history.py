"""`reflowfy deploy` with run history on: the ClickHouse settings it gives the chart are
the ones that read what the E2E stack's manager wrote. helm is a stand-in (no cluster)."""

import time
import uuid
from pathlib import Path
from typing import Dict

import httpx

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import MANAGER, live_env
from tests.e2e.clickhouse_history import (
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_URL,
    DATABASE,
    wait_until_copied,
)
from tests.e2e.deployed_values import deployed_values, outcomes_read_with
from tests.e2e.polling import POLL_INTERVAL

DEPLOY = ["deploy", "--registry", "r.local", "--kafka", "k:9092", "--no-kafka-sasl"]


def _history(**extra: str) -> Dict[str, str]:
    return {
        **live_env(),
        "ANALYTICS_ENABLED": "true",
        "CLICKHOUSE_URL": CLICKHOUSE_URL,
        "CLICKHOUSE_PASSWORD": CLICKHOUSE_PASSWORD,
        "CLICKHOUSE_DATABASE": DATABASE,
        **extra,
    }


def _finished_run() -> str:
    records = [{"id": i} for i in range(3)]
    started = httpx.post(
        f"{MANAGER}/run",
        json={"pipeline_name": "e2e_analytics_history", "runtime_params": {"records": records}},
        timeout=30,
    )
    assert started.status_code == 202, started.text
    execution_id = str(started.json()["execution_id"])
    deadline = time.time() + 120
    state = ""
    while state != "completed" and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        state = httpx.get(f"{MANAGER}/executions/{execution_id}/stats", timeout=30).json()["state"]
    assert state == "completed"
    wait_until_copied([execution_id], "job_outcomes")  # its own stream, after executions
    return execution_id


def test_the_values_a_deploy_sends_read_the_managers_history(
    project: Project, tmp_path: Path
) -> None:
    token = uuid.uuid4().hex
    env = _history(
        TELEMETRY_ENABLED="true",
        OTLP_TOKEN=token,
        CLICKHOUSE_CLUSTER="{cluster}",
        KIBANA_URL="https://kibana.internal",
    )
    values = deployed_values(project, tmp_path / "seen", env)

    assert values["analytics.enabled"] == values["telemetry.enabled"] == "true"
    assert values["telemetry.token"] == token
    assert values["clickhouse.cluster"] == r"\{cluster\}"
    assert values["observability.kibanaUrl"] == "https://kibana.internal"
    outcomes = outcomes_read_with(values, _finished_run())
    assert outcomes and set(outcomes.values()) == {"completed"}


def test_existing_secrets_and_a_local_ca_file(project: Project) -> None:
    """No helm here: the command is shown, then the deploy stops."""
    env = _history(
        PATH="/usr/bin:/bin",
        TELEMETRY_ENABLED="true",
        CLICKHOUSE_EXISTING_SECRET="ch-users",
        OTLP_TOKEN_SECRET="otlp",
        CLICKHOUSE_CA_CERTS="/tmp/ca.pem",
    )
    shown = " ".join(project.cli(*DEPLOY, env=env).text.split())
    assert "clickhouse.writerPassword" not in shown and "telemetry.token" not in shown
    assert "clickhouse.existingSecret=" in shown and "telemetry.existingSecret=" in shown
    assert "name it in CLICKHOUSE_CA_SECRET" in shown, shown


def test_settings_that_cannot_work_stop_the_deploy(project: Project) -> None:
    alone = project.cli(*DEPLOY, env={**live_env(), "TELEMETRY_ENABLED": "true"})
    assert alone.code == 1 and "needs ANALYTICS_ENABLED" in alone.text, str(alone)
    nowhere = project.cli(*DEPLOY, env=_history(CLICKHOUSE_URL=""))
    assert nowhere.code == 1 and "CLICKHOUSE_URL is not" in nowhere.text, str(nowhere)
    inside = project.cli(*DEPLOY, env=_history(CLICKHOUSE_URL="https://u:s3cret@ch:8443"))
    assert inside.code == 1 and "holds a user or password" in inside.text, str(inside)
    assert "s3cret" not in inside.text
    assert "Helm Command" not in alone.text + nowhere.text + inside.text

    off = " ".join(project.cli(*DEPLOY, env={**live_env(), "PATH": "/usr/bin:/bin"}).text.split())
    assert "Run history: off" in off and "analytics.enabled=" not in off, off


def test_the_settings_and_the_pipelines_secret_of_env_reach_the_chart(
    project: Project, tmp_path: Path
) -> None:
    """From the scaffolded files, as a user edits them."""
    env_file = project.path / ".env"
    edited = env_file.read_text().replace("LOG_LEVEL=INFO", "LOG_LEVEL=DEBUG")
    edited = edited.replace("LOG_JSON=true", "LOG_JSON=false")
    # What `init` used to write for this machine.
    env_file.write_text(edited.replace('ENVIRONMENT=""', "ENVIRONMENT=local"))
    (project.path / ".env.pipelines").write_text("ORDERS_TOKEN=s3cret\nDB_POOL_SIZE=9\n")
    # A worker takes 1 for true, the chart does not.
    parks = {"PIPELINE_ENV_SECRET": "pipes", "REFLOWFY_PARK_CHUNKS": "1"}
    values = deployed_values(project, tmp_path / "seen", parks)
    assert values["observability.logLevel"] == "DEBUG"
    assert values["observability.logJson"] == "false"
    assert values["extraEnvFrom[0].secretRef.name"] == "pipes"
    assert values["worker.parkChunks"] == "true"
    assert "observability.environment" not in values  # the chart's production

    shown = " ".join(project.cli(*DEPLOY, env={"PATH": "/usr/bin:/bin"}).text.split())
    assert "Not used by the cluster: DB_POOL_SIZE" in shown, shown
    assert "Not sent to the cluster: ORDERS_TOKEN" in shown and "s3cret" not in shown, shown
