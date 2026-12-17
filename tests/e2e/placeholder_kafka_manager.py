"""Start the manager's own app on the scaffold's placeholder Kafka, and ask it for a run.

Shared by ``tests/e2e/test_kafka_placeholder.py`` and its distributed twin. The local
scaffold's compose file sets ``KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'``; the e2e stacks
rewrite it to a real broker, so no stack manager ever sees the placeholder. This runs
``reflowfy.reflow_manager.app`` itself (its real route, ``factory`` and logging) in a
subprocess with that environment against the stack's Postgres, without the lifespan: no
scheduler, poller or recovery of the shared stack starts, so nothing else is touched.
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict

REPO = Path(__file__).resolve().parents[2]

#: Prints one JSON line {"status", "detail", "rows"}; the manager's logs go to stdout too.
SCRIPT = """
import json, sys
from fastapi.testclient import TestClient
from sqlalchemy import text
from reflowfy import AbstractPipeline, RuntimeParams, mock_source
from reflowfy.observability.logging import setup_logging
from reflowfy.reflow_manager.app import app
from reflowfy.reflow_manager.database import engine

class PlaceholderKafkaProbe(AbstractPipeline[RuntimeParams]):
    name = "e2e_placeholder_kafka_probe"

    def define_source(self, params):
        return mock_source([{"id": 1}])

    def define_transformations(self, records, params):
        return []

    def define_destination(self, records, params):
        from reflowfy import console_destination
        return console_destination()

setup_logging(service_name="reflow-manager")
execution_id, mode = sys.argv[1], sys.argv[2]
body = {"pipeline_name": PlaceholderKafkaProbe.name, "runtime_params": {},
        "execution_id": execution_id}
if mode != "default":
    body["mode"] = mode
response = TestClient(app).post("/run", json=body)
with engine.connect() as connection:
    rows = connection.execute(
        text("select count(*) from executions where execution_id = :id"), {"id": execution_id}
    ).scalar()
print("RESULT " + json.dumps({"status": response.status_code,
                              "detail": response.json().get("detail"), "rows": rows}))
"""


def run_on_placeholder_kafka(
    database_url: str, execution_id: str, mode: str, execution_mode: str = "local"
) -> Dict[str, Any]:
    """``mode``: ``distributed``, ``local`` or ``default`` (no ``mode`` in the body)."""
    env = {k: v for k, v in os.environ.items() if k not in ("REFLOWFY_API_TOKEN",)}
    env.update(
        DATABASE_URL=database_url,
        EXECUTION_MODE=execution_mode,
        KAFKA_BOOTSTRAP_SERVERS="ignored:9092",
        LOG_DESTINATION="stdout",
        LOG_JSON="true",
    )
    # The e2e gate measures subprocesses it is told about (as tests/cli/conftest.py does).
    if os.environ.get("E2E_CLI_COVERAGE_RCFILE"):
        env["COVERAGE_PROCESS_START"] = os.environ["E2E_CLI_COVERAGE_RCFILE"]
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT, execution_id, mode],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    output = done.stdout + done.stderr
    lines = [line for line in done.stdout.splitlines() if line.startswith("RESULT ")]
    assert done.returncode == 0 and lines, output
    result: Dict[str, Any] = json.loads(lines[-1][len("RESULT ") :])
    result["logs"] = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
    return result


def events(result: Dict[str, Any]) -> list[Dict[str, Any]]:
    """The manager's log lines whose event is ``run_refused_no_kafka``."""
    return [line for line in result["logs"] if "run_refused_no_kafka" in json.dumps(line)]
