"""`reflowfy analytics init` / `status`, the executable in a scaffolded project, against
the E2E stack's ClickHouse (``E2E_CLICKHOUSE_URL``), in a database of its own so the
history the manager syncs into ``reflowfy`` is left alone.

- `status` on a database never initialised names the missing tables and exits 1;
- `init` creates it, a second `init` says it is up to date, `status` is ready;
- a database an older Reflowfy made is named as not ready, and brought up to date;
- telemetry's tables are made and checked in a database of their own;
- a retention other than the tables' is marked (`!`) and moved by the next `init`;
- `--print-sql` prints the statements and connects to nothing;
- `CLICKHOUSE_CLUSTER`, set where the scaffolded `.env` lists it, makes them `ON CLUSTER`;
- a table that would keep a retried batch twice is named and `status` exits 1;
- an address that reaches two servers with tables of their own is exit 1, naming both;
- an unreachable server is exit 1, settings that cannot work (a URL that is not ClickHouse's
  HTTP interface, a count that is not one) exit 2 naming the variable.
"""

import uuid
from typing import Dict, Iterator

import pytest

from tests.cli.conftest import Project
from tests.e2e.clickhouse_history import CLICKHOUSE_PASSWORD, CLICKHOUSE_URL, query
from tests.e2e.cli.conftest import live_env
from tests.e2e.two_clickhouses import split_address


@pytest.fixture
def database() -> Iterator[str]:
    name = f"reflowfy_cli_{uuid.uuid4().hex[:8]}"
    yield name
    query(f"DROP DATABASE IF EXISTS {name}")


def _env(database: str, **extra: str) -> Dict[str, str]:
    return {
        **live_env(),
        "CLICKHOUSE_URL": CLICKHOUSE_URL,
        "CLICKHOUSE_PASSWORD": CLICKHOUSE_PASSWORD,
        "CLICKHOUSE_DATABASE": database,
        **extra,
    }


def test_init_makes_a_database_status_calls_ready(project: Project, database: str) -> None:
    before = project.cli("analytics", "status", env=_env(database))
    assert before.code == 1, str(before)
    assert "missing table" in before.text and "reflowfy analytics init" in before.text

    first = project.cli("analytics", "init", env=_env(database))
    assert first.code == 0, str(first)
    assert "Applied version(s)" in first.text
    again = project.cli("analytics", "init", env=_env(database))
    assert again.code == 0 and "Schema up to date" in again.text, str(again)

    ready = project.cli("analytics", "status", env=_env(database))
    assert ready.code == 0 and "Ready" in ready.text, str(ready)
    assert "kept 30 days" in ready.text


def test_an_address_that_reaches_two_servers_is_refused(project: Project, database: str) -> None:
    with split_address() as (balancer, servers):
        split = _env(database, CLICKHOUSE_URL=balancer.url)
        for url in servers:
            made = project.cli("analytics", "init", env=_env(database, CLICKHOUSE_URL=url))
            assert made.code == 0, str(made)
        for command in ("init", "status"):
            refused = project.cli("analytics", command, env=split)
            assert refused.code == 1, str(refused)
            assert "servers that do not hold the same rows" in refused.text
            assert CLICKHOUSE_PASSWORD not in refused.text.split()

        # What could not be checked is said, and is no reason to fail.
        balancer.restart(servers[:1], refused=range(3, 6))
        unchecked = project.cli("analytics", "status", env=split)
        assert unchecked.code == 0, str(unchecked)
        assert "could not check that CLICKHOUSE_URL reaches one shard" in unchecked.text


def test_a_changed_retention_is_marked_then_moved(project: Project, database: str) -> None:
    assert project.cli("analytics", "init", env=_env(database)).code == 0
    seven = _env(database, ANALYTICS_RETENTION_DAYS="7")

    marked = project.cli("analytics", "status", env=seven)
    assert marked.code == 0, str(marked)
    assert "! " in marked.text and "kept 30 days" in marked.text

    moved = project.cli("analytics", "init", env=seven)
    assert moved.code == 0, str(moved)
    assert "set to 7 days" in moved.text
    assert "kept 7 days" in project.cli("analytics", "status", env=seven).text


def test_a_database_of_an_older_version_is_brought_up_to_date(
    project: Project, database: str
) -> None:
    assert project.cli("analytics", "init", env=_env(database)).code == 0
    for column in ("trace_id", "trace_kept", "error_trace_ids"):
        query(f"ALTER TABLE {database}.job_outcomes DROP COLUMN {column}")
    query(
        f"ALTER TABLE {database}.schema_migrations DELETE WHERE version = 2 "
        "SETTINGS mutations_sync = 1"
    )
    behind = project.cli("analytics", "status", env=_env(database))
    assert behind.code == 1 and "version 2 not applied" in behind.text, str(behind)

    assert "Applied version(s) [2]" in project.cli("analytics", "init", env=_env(database)).text
    assert project.cli("analytics", "status", env=_env(database)).code == 0
    assert query(f"SELECT trace_id, trace_kept, error_trace_ids FROM {database}.job_outcomes") == []


def test_telemetry_has_a_database_of_its_own(project: Project, database: str) -> None:
    spans = f"{database}_otel"
    on = _env(
        database,
        TELEMETRY_ENABLED="true",
        TELEMETRY_DATABASE=spans,
        TELEMETRY_RETENTION_DAYS="9",
    )
    try:
        assert project.cli("analytics", "init", env=_env(database)).code == 0
        missing = project.cli("analytics", "status", env=on)
        assert missing.code == 1 and "telemetry table otel_traces" in missing.text, str(missing)
        assert project.cli("analytics", "init", env=on).code == 0
        ready = project.cli("analytics", "status", env=on)
        assert ready.code == 0 and "otel_traces: kept 9 days" in ready.text, str(ready)
        assert "executions: kept 30 days" in ready.text
    finally:
        query(f"DROP DATABASE IF EXISTS {spans}")


def test_print_sql_connects_to_nothing(project: Project, database: str) -> None:
    printed = project.cli("analytics", "init", "--print-sql", env=_env(database, CLICKHOUSE_URL=""))
    assert printed.code == 0, str(printed)
    assert f"CREATE DATABASE IF NOT EXISTS {database}" in printed.out
    assert not query(f"SELECT name FROM system.databases WHERE name = '{database}'")


def test_the_cluster_named_in_the_scaffolded_env_reaches_every_statement(
    project: Project, database: str
) -> None:
    """Without it, a ClickHouse of several servers got the database on one of them only."""
    env_file = project.path / ".env"
    scaffolded = env_file.read_text()
    assert scaffolded.count('CLICKHOUSE_CLUSTER=""') == 1
    env_file.write_text(scaffolded.replace('CLICKHOUSE_CLUSTER=""', "CLICKHOUSE_CLUSTER=main"))
    printed = project.cli("analytics", "init", "--print-sql", env=_env(database))
    assert printed.code == 0, str(printed)
    assert f"CREATE DATABASE IF NOT EXISTS {database} ON CLUSTER main;" in printed.out
    created = [line for line in printed.out.splitlines() if line.startswith("CREATE ")]
    assert created and all(" ON CLUSTER main" in line for line in created), printed.out


def test_unreachable_and_unusable_settings_exit_non_zero(project: Project, database: str) -> None:
    gone = project.cli(
        "analytics", "status", env=_env(database, CLICKHOUSE_URL="http://localhost:1")
    )
    assert gone.code == 1 and "Cannot reach ClickHouse" in gone.text, str(gone)
    assert "localhost:1" in gone.text, str(gone)

    refused = project.cli("analytics", "init", env=_env(database, CLICKHOUSE_CLUSTER="nowhere"))
    assert refused.code == 1 and "ClickHouse refused: " in refused.text, str(refused)

    no_url = project.cli("analytics", "init", env=_env(database, CLICKHOUSE_URL=""))
    assert no_url.code == 2 and "Set CLICKHOUSE_URL" in no_url.text, str(no_url)
    assert "exec reflow-manager reflowfy analytics init" in " ".join(no_url.text.split())

    enabled = _env(database, CLICKHOUSE_URL="", ANALYTICS_ENABLED="true")
    broken = project.cli("analytics", "status", env=enabled)
    assert broken.code == 2 and "CLICKHOUSE_URL is not" in broken.text, str(broken)

    not_http = project.cli("analytics", "status", env=_env(database, CLICKHOUSE_URL="ftp://ch"))
    assert not_http.code == 2 and "HTTP interface" in not_http.text, str(not_http)

    for value, said in (("soon", "is not a whole number"), ("0", "is below 1")):
        bad = project.cli("analytics", "init", env=_env(database, ANALYTICS_RETENTION_DAYS=value))
        assert bad.code == 2 and "ANALYTICS_RETENTION_DAYS" in bad.text, str(bad)
        assert said in bad.text, str(bad)


def test_a_table_that_keeps_a_retried_batch_twice_is_named(project: Project, database: str) -> None:
    assert project.cli("analytics", "init", env=_env(database)).code == 0
    query(
        f"ALTER TABLE {database}.job_steps MODIFY SETTING non_replicated_deduplication_window = 0"
    )

    found = project.cli("analytics", "status", env=_env(database))
    assert found.code == 1, str(found)
    assert "job_steps does not deduplicate retried inserts" in found.text, str(found)
