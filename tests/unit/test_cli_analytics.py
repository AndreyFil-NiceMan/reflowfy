"""`reflowfy analytics init | status` against a fake ClickHouse."""

import logging
from typing import Any, Iterator, List

import pytest
from typer.testing import CliRunner

from analytics_support import FakeClickHouse, Server
from reflowfy.analytics import client as client_mod
from reflowfy.analytics import one_shard
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.cli.commands import analytics_cmd
from reflowfy.cli.main import app
from reflowfy.cli.utils import console

runner = CliRunner()


class _Collect(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture
def clickhouse(monkeypatch: pytest.MonkeyPatch) -> FakeClickHouse:
    fake = FakeClickHouse()
    monkeypatch.setenv("CLICKHOUSE_URL", "http://ch:8123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "rf")
    monkeypatch.delenv("ANALYTICS_RETENTION_DAYS", raising=False)
    monkeypatch.setattr(client_mod, "connect", lambda settings: fake)
    monkeypatch.setattr(console, "_width", 250)
    return fake


@pytest.fixture
def logged() -> Iterator[List[logging.LogRecord]]:
    handler = _Collect()
    analytics_cmd.logger.addHandler(handler)
    level = analytics_cmd.logger.level
    analytics_cmd.logger.setLevel(logging.INFO)
    try:
        yield handler.records
    finally:
        analytics_cmd.logger.removeHandler(handler)
        analytics_cmd.logger.setLevel(level)


def run(*args: str) -> Any:
    return runner.invoke(app, ["analytics", *args])


def test_print_sql_needs_no_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CLICKHOUSE_URL", raising=False)
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "hist")
    result = run("init", "--print-sql")
    assert result.exit_code == 0
    assert result.output.startswith("CREATE DATABASE IF NOT EXISTS hist;")
    assert "INSERT INTO hist.schema_migrations (version) VALUES (1);" in result.output


def test_init_applies_once_and_logs(clickhouse: FakeClickHouse, logged: Any) -> None:
    first = run("init")
    assert first.exit_code == 0 and "Applied version(s) [1, 2]" in first.output
    again = run("init")
    assert again.exit_code == 0 and "Schema up to date" in again.output
    [event, _] = [r for r in logged if getattr(r, "event", "") == "analytics_schema_initialized"]
    assert event.versions_applied == [1, 2]
    assert clickhouse.closed == 2


def test_init_moves_the_retention(
    clickhouse: FakeClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    run("init")
    monkeypatch.setenv("ANALYTICS_RETENTION_DAYS", "7")
    result = run("init")
    assert "retention of executions set to 7 days" in result.output


def test_status_is_ready_after_init(clickhouse: FakeClickHouse) -> None:
    run("init")
    result = run("status")
    assert result.exit_code == 0, result.output
    assert "ClickHouse 25.8.1, database rf" in result.output
    assert "executions: kept 30 days" in result.output and "Ready" in result.output


def test_status_names_what_is_missing_and_exits_1(clickhouse: FakeClickHouse) -> None:
    result = run("status")
    assert result.exit_code == 1
    assert "Schema versions applied: none" in result.output
    assert "missing table job_outcomes" in result.output
    assert "Run `reflowfy analytics init`" in result.output


def test_status_names_a_table_that_would_keep_a_batch_twice(clickhouse: FakeClickHouse) -> None:
    run("init")
    engine, full = clickhouse.tables["job_steps"]
    clickhouse.tables["job_steps"] = (engine, full.replace("non_replicated", "x"))
    result = run("status")
    assert result.exit_code == 1
    assert "job_steps does not deduplicate retried inserts" in result.output


def test_status_names_a_version_left_to_apply(clickhouse: FakeClickHouse) -> None:
    run("init")
    clickhouse.versions.discard(2)
    result = run("status")
    assert result.exit_code == 1 and "version 2 not applied" in result.output


def test_telemetry_tables_are_made_checked_and_logged(
    clickhouse: FakeClickHouse, monkeypatch: pytest.MonkeyPatch, logged: Any
) -> None:
    run("init")
    monkeypatch.setenv("TELEMETRY_ENABLED", "true")
    monkeypatch.setenv("TELEMETRY_RETENTION_DAYS", "9")
    missing = run("status")
    assert missing.exit_code == 1 and "missing telemetry table otel_traces" in missing.output
    assert run("init").exit_code == 0
    assert [r.telemetry for r in logged if hasattr(r, "telemetry")] == [False, True]
    ready = run("status")
    assert ready.exit_code == 0, ready.output
    assert "✓ otel_traces: kept 9 days" in ready.output
    assert "✓ executions: kept 30 days" in ready.output


def test_status_marks_a_retention_other_than_configured(
    clickhouse: FakeClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    run("init")
    monkeypatch.setenv("ANALYTICS_RETENTION_DAYS", "9")
    result = run("status")
    assert result.exit_code == 0 and "! executions: kept 30 days" in result.output


def test_without_a_url_it_says_what_to_set(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CLICKHOUSE_URL", raising=False)
    monkeypatch.delenv("ANALYTICS_ENABLED", raising=False)
    result = run("status")
    assert result.exit_code == 2 and "Set CLICKHOUSE_URL" in result.output
    # The stack's own ClickHouse has an address only inside it.
    inside = "docker compose exec reflow-manager reflowfy analytics init"
    assert inside in " ".join(result.output.split())
    monkeypatch.setenv("ANALYTICS_ENABLED", "true")
    enabled = run("init")
    assert enabled.exit_code == 2 and inside in " ".join(enabled.output.split())


def test_bad_settings_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANALYTICS_RETENTION_DAYS", "soon")
    monkeypatch.setenv("CLICKHOUSE_URL", "http://ch:8123")
    result = run("init")
    assert result.exit_code == 2 and "ANALYTICS_RETENTION_DAYS" in result.output
    assert "docker compose exec" not in result.output  # an address is set: not the cause


def test_an_unreachable_server_exits_1_naming_the_error_type(
    monkeypatch: pytest.MonkeyPatch, logged: Any
) -> None:
    monkeypatch.setenv("CLICKHOUSE_URL", "http://u:hunter2@ch:8123")

    def refuse(settings: AnalyticsSettings) -> Any:
        raise ConnectionRefusedError("password=hunter2")

    monkeypatch.setattr(client_mod, "connect", refuse)
    result = run("init")
    assert result.exit_code == 1
    assert "Cannot reach ClickHouse: ConnectionRefusedError (ch:8123)" in result.output
    assert "hunter2" not in result.output
    assert any(getattr(r, "event", "") == "analytics_unreachable" for r in logged)


@pytest.mark.parametrize("command", ["init", "status"])
def test_a_server_failing_after_the_connect_exits_1_and_closes_the_client(
    clickhouse: FakeClickHouse, logged: Any, command: str
) -> None:
    clickhouse.fail_queries = TimeoutError("password=hunter2")
    result = run(command)
    assert result.exit_code == 1, result.output
    assert "ClickHouse failed: TimeoutError" in result.output
    assert "hunter2" not in result.output
    assert clickhouse.closed
    assert any(getattr(r, "event", "") == "analytics_unreachable" for r in logged)


def test_no_subcommand_shows_help() -> None:
    result = run()
    assert "init" in result.output and "status" in result.output


@pytest.mark.parametrize(
    ("error", "said"),
    [
        (
            ModuleNotFoundError("No module named 'clickhouse_connect'"),
            "pip install 'reflowfy[clickhouse]'",
        ),
        (
            type("DatabaseError", (Exception,), {})("Code: 516. Authentication failed\nstack"),
            "ClickHouse refused: DatabaseError: Code: 516. Authentication failed (ch:8123)",
        ),
    ],
)
def test_a_missing_package_and_a_refusal_say_what_to_fix(
    monkeypatch: pytest.MonkeyPatch, error: Exception, said: str
) -> None:
    def refuse(_settings: Any) -> Any:
        raise error

    monkeypatch.setenv("CLICKHOUSE_URL", "http://ch:8123")
    monkeypatch.setattr(client_mod, "connect", refuse)
    monkeypatch.setattr(console, "_width", 250)
    result = run("init")
    assert result.exit_code == 1
    text = " ".join(result.output.split())
    assert said in text and "Cannot reach" not in text and "stack" not in text


def test_a_bad_address_is_quoted_without_its_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLICKHOUSE_URL", "clickhouse://admin:s3cretpw@ch:9000")
    result = run("init")
    assert result.exit_code == 2
    assert "admin:***@ch" in result.output and "s3cretpw" not in result.output


@pytest.mark.parametrize("command", ["init", "status"])
def test_an_address_that_reaches_two_servers_is_not_ready(
    clickhouse: FakeClickHouse, logged: Any, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    run("init")
    monkeypatch.setenv("CLICKHOUSE_URL", "http://u:hunter2@ch:8123")
    clickhouse.servers = [Server("a"), Server("b")]
    result = run(command)
    assert result.exit_code == 1, result.output
    assert "do not hold the same rows (host-a, host-b)" in result.output
    assert "Point CLICKHOUSE_URL at one server" in result.output
    assert "✓ Ready" not in result.output and "hunter2" not in result.output
    [event] = [r for r in logged if getattr(r, "event", "") == "analytics_address_split"]
    assert event.servers == ["host-a", "host-b"]


def test_status_says_when_the_address_could_not_be_checked(
    clickhouse: FakeClickHouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    run("init")
    monkeypatch.setattr(one_shard, "look", lambda *_: one_shard.Look(0, [], "DatabaseError"))
    result = run("status")
    assert result.exit_code == 0 and "Ready" in result.output
    assert "could not check that CLICKHOUSE_URL reaches one shard (DatabaseError)" in result.output
