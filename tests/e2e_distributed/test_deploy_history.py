"""`reflowfy deploy` with run history on, against the deployment: the ClickHouse endpoint,
user, password and database it gives the chart read the outcome of every job the workers
ran. helm is a stand-in on PATH (``tests/e2e/deployed_values.py``)."""

from pathlib import Path
from typing import Any, Callable, Dict

from tests.cli import conftest as cli_harness
from tests.cli.conftest import Project
from tests.e2e.clickhouse_history import (
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_URL,
    DATABASE,
    wait_until_copied,
)
from tests.e2e.deployed_values import deployed_values, outcomes_read_with
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = vars(cli_harness)["_scaffold"]
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project


def test_the_values_a_deploy_sends_read_what_the_workers_did(
    project: Project,
    tmp_path: Path,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Callable[..., Dict[str, Any]],
) -> None:
    env_file = project.path / ".env"
    env_file.write_text(
        env_file.read_text().replace('CLICKHOUSE_CLUSTER=""', "CLICKHOUSE_CLUSTER=main")
    )
    values = deployed_values(
        project,
        tmp_path / "seen",
        {
            "ANALYTICS_ENABLED": "true",
            "CLICKHOUSE_URL": CLICKHOUSE_URL,
            "CLICKHOUSE_PASSWORD": CLICKHOUSE_PASSWORD,
            "CLICKHOUSE_DATABASE": DATABASE,
        },
    )
    assert values["clickhouse.cluster"] == "main"  # from the scaffolded .env
    execution_id = manager.run("dist_analytics", params(records=[{"id": i} for i in range(20)]))
    assert manager.wait(execution_id, timeout=180)["state"] == "completed"
    jobs = {str(j["job_id"]): str(j["state"]) for j in manager.jobs(execution_id)}
    wait_until_copied(jobs, "job_outcomes", "job_id")

    assert outcomes_read_with(values, execution_id) == jobs and len(jobs) == 10
    assert_exactly_once(sink, channel, list(range(20)))
