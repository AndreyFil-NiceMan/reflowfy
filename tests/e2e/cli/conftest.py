"""The real-CLI harness (tests/cli) pointed at the E2E stack's services.

`./scripts/run_e2e_tests.sh cli` runs this folder after the stack is up. Each test
scaffolds a project with `reflowfy init` (as tests/cli does) and runs the `reflowfy`
executable in it, but this time a pipeline reads from and sends to the real
Elasticsearch, Postgres, Kafka and mock API on localhost.
"""

import os
from typing import Dict

import pytest

# The harness's fixtures, shared rather than copied.
from tests.cli.conftest import (  # noqa: F401
    _scaffold,
    base_env,
    cli_anywhere,
    cli_command,
    import_root,
    latest_typer_python,
    project,
)

KAFKA = os.getenv("E2E_KAFKA_SERVERS", "localhost:9095")
ELASTICSEARCH = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
SQL = os.getenv("SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy")
WEBHOOK = os.getenv("E2E_WEBHOOK_URL", "http://localhost:8091")
MANAGER = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API = os.getenv("E2E_API_URL", "http://localhost:8003")


def live_env() -> Dict[str, str]:
    """The services are on localhost: no proxy for them (the harness points the proxy
    at a dead port so an unexpected call fails), and the connection settings."""
    return {
        "NO_PROXY": "localhost,127.0.0.1",
        "no_proxy": "localhost,127.0.0.1",
        "E2E_KAFKA_SERVERS": KAFKA,
        "KAFKA_SECURITY_PROTOCOL": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "KAFKA_SASL_MECHANISM": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        "KAFKA_SASL_USERNAME": os.getenv("KAFKA_SASL_USERNAME", "admin"),
        "KAFKA_SASL_PASSWORD": os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
        "ELASTICSEARCH_URL": ELASTICSEARCH,
        "SQL_CONNECTION_URL": SQL,
        "WEBHOOK_URL": WEBHOOK,
    }


@pytest.fixture(autouse=True)
def _stack_is_up(check_reflow_manager):  # noqa: F811 — from tests/e2e/conftest.py
    """Skip (like the rest of tests/e2e) when the stack is not running."""
