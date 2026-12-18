"""Dead database sessions must not block a replacement process.

A manager force-killed mid-plan left a session `idle in transaction` on the server for
10+ minutes (TCP keepalives default to two hours). The replacement's startup ran
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, which takes an exclusive table lock even
when it has nothing to do, queued behind that session, and never finished.
"""

from typing import Any, List
from unittest.mock import MagicMock

import pytest
from sqlalchemy.exc import OperationalError

import reflowfy.reflow_manager.database as database
from reflowfy.store.db_settings import async_connect_args, database_url, sync_connect_args

PG = "postgresql://u:p@db:5432/reflowfy"
PG_ASYNC = "postgresql+asyncpg://u:p@db:5432/reflowfy"


def test_postgres_sessions_ask_the_server_to_probe_the_client():
    args = sync_connect_args(PG)
    for setting in (
        "tcp_keepalives_idle=30",
        "tcp_keepalives_interval=10",
        "tcp_keepalives_count=3",
    ):
        assert f"-c {setting}" in str(args["options"])  # server-side: drops a dead peer in ~60s
    assert args["keepalives"] == 1  # and the client side too
    assert async_connect_args(PG_ASYNC) == {
        "server_settings": {
            "tcp_keepalives_idle": "30",
            "tcp_keepalives_interval": "10",
            "tcp_keepalives_count": "3",
        }
    }


def test_other_databases_get_no_postgres_only_settings():
    assert sync_connect_args("sqlite:///x.db") == {}
    assert async_connect_args("sqlite+aiosqlite:///x.db") == {}


def test_keepalives_can_be_turned_off_for_pgbouncer(monkeypatch):
    monkeypatch.setenv("DB_SESSION_KEEPALIVES", "false")
    assert sync_connect_args(PG) == {}
    assert async_connect_args(PG_ASYNC) == {}


def test_keepalive_timings_are_configurable(monkeypatch):
    monkeypatch.setenv("DB_KEEPALIVE_IDLE_SECONDS", "5")
    assert "tcp_keepalives_idle=5" in str(sync_connect_args(PG)["options"])


class _FakeEngine:
    """Records every statement; raises for those matching ``lock_on``."""

    def __init__(self, lock_on: str = ""):
        self.statements: List[str] = []
        self.lock_on = lock_on

    def begin(self):
        engine = self

        class _Ctx:
            def __enter__(self_inner):
                conn = MagicMock()

                def execute(clause):
                    sql = str(clause)
                    if engine.lock_on and engine.lock_on in sql:
                        raise OperationalError(
                            sql, {}, Exception("canceling statement: lock timeout")
                        )
                    engine.statements.append(sql)

                conn.execute = execute
                return conn

            def __exit__(self_inner, *exc):
                return False

        return _Ctx()


def _patch(monkeypatch, engine: _FakeEngine, missing: str = "") -> None:
    columns = {
        "jobs": ["job_id", "error_traceback", "attempts", "next_attempt_at", "claimed_by"],
        "executions": [
            "execution_id",
            "deduplicated_jobs",
            "rate_limit",
            "record_rate_limit",
            "rate_limit_changed_at",
            "driver_id",
            "driver_heartbeat_at",
            "plan_complete",
            "hooks_fired_at",
            "hook_error",
            "hooks_finished_at",
            "parent_execution_id",
            "depth",
            "records_count",
            "pushed_records",
            "mode",
            "triggered_by",
            "started_at",
            "records_in",
            "records_out",
            "records_skipped",
            "records_deduplicated",
            "no_data",
        ],
        "pipeline_schedules": ["pipeline_name", "paused", "paused_at", "paused_reason"],
    }
    if missing:
        for cols in columns.values():
            if missing in cols:
                cols.remove(missing)

    class _Inspector:
        def get_columns(self, table: str) -> List[Any]:
            return [{"name": name} for name in columns[table]]

    monkeypatch.setattr(database, "engine", engine)
    monkeypatch.setattr("sqlalchemy.inspect", lambda eng: _Inspector())


def test_existing_columns_are_skipped_without_touching_the_table(monkeypatch):
    """The usual restart: everything exists, so no ALTER ... ADD COLUMN may run — that
    statement is the one that waits for a lock."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine)

    database._apply_column_migrations()

    assert not [s for s in engine.statements if "ADD COLUMN" in s]


def test_a_missing_column_is_added_with_a_lock_timeout(monkeypatch):
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="plan_complete")

    database._apply_column_migrations()

    adds = [i for i, s in enumerate(engine.statements) if "plan_complete" in s]
    assert len(adds) == 1
    assert "lock_timeout" in engine.statements[adds[0] - 1]  # set in the same transaction


def test_a_missing_schedule_paused_column_is_added(monkeypatch):
    """pipeline_schedules is inspected too: an upgrade adds `paused` (NOT NULL, default
    false, so every existing schedule keeps firing)."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="paused")

    database._apply_column_migrations()

    adds = [s for s in engine.statements if "ADD COLUMN" in s]
    assert adds == [
        "ALTER TABLE pipeline_schedules ADD COLUMN IF NOT EXISTS paused BOOLEAN NOT NULL "
        "DEFAULT FALSE"
    ]


def test_a_missing_execution_no_data_column_is_added(monkeypatch):
    """An upgrade adds `no_data` (NOT NULL, default false: every earlier run had data)."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="no_data")

    database._apply_column_migrations()

    adds = [s for s in engine.statements if "ADD COLUMN" in s]
    assert adds == [
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS no_data BOOLEAN NOT NULL DEFAULT FALSE"
    ]


def test_adding_hooks_finished_at_backfills_it_in_the_same_transaction(monkeypatch):
    """Rows from before the column must not look like hooks cut short (F3 sweep)."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="hooks_finished_at")

    database._apply_column_migrations()

    add = next(
        i
        for i, s in enumerate(engine.statements)
        if "ADD COLUMN IF NOT EXISTS hooks_finished_at" in s
    )
    assert engine.statements[add + 1].startswith("UPDATE executions SET hooks_finished_at")
    assert sum("UPDATE executions" in s for s in engine.statements) == 1


def test_no_backfill_when_hooks_finished_at_exists(monkeypatch):
    engine = _FakeEngine()
    _patch(monkeypatch, engine)

    database._apply_column_migrations()

    assert not [s for s in engine.statements if s.startswith("UPDATE")]


def test_optional_migrations_give_up_quietly_when_the_table_is_locked(monkeypatch):
    engine = _FakeEngine(lock_on="autovacuum")
    _patch(monkeypatch, engine)

    database._apply_column_migrations()  # does not raise: it only tunes performance


def test_a_missing_column_that_cannot_be_added_is_an_error(monkeypatch):
    """A column the code needs and cannot get must fail startup loudly (init_db retries),
    not be skipped."""
    engine = _FakeEngine(lock_on="plan_complete")
    _patch(monkeypatch, engine, missing="plan_complete")

    with pytest.raises(OperationalError):
        database._apply_column_migrations()


@pytest.mark.parametrize(
    "password,expected",
    [("p@ss", "p@ss"), ("a:b#c?d/e", "a:b#c?d/e"), ("plain", "plain"), ("p%40ss", "p@ss")],
)
def test_the_charts_raw_password_is_encoded_in_the_url(
    monkeypatch: pytest.MonkeyPatch, password: str, expected: str
) -> None:
    # The chart writes $(DATABASE_PASSWORD) into the URL verbatim: "p@ss" made the host
    # "ss@reflowfy-postgresql". One already percent-encoded is kept as it is.
    from sqlalchemy.engine import make_url

    monkeypatch.setenv("DATABASE_PASSWORD", password)
    monkeypatch.setenv("DATABASE_URL", f"postgresql://u:{password}@reflowfy-postgresql:5432/db")
    url = make_url(database_url())
    assert (url.host, url.password, url.database) == ("reflowfy-postgresql", expected, "db")


def test_a_url_without_the_password_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_PASSWORD", "p@ss")
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:other@h:5432/db")
    assert database_url() == "postgresql://u:other@h:5432/db"


@pytest.mark.parametrize(
    "column, ddl",
    [
        ("mode", "mode VARCHAR(20)"),
        ("triggered_by", "triggered_by VARCHAR(32)"),
        ("started_at", "started_at TIMESTAMP"),
        ("records_in", "records_in BIGINT"),
        ("records_out", "records_out BIGINT"),
        ("records_skipped", "records_skipped BIGINT"),
        ("records_deduplicated", "records_deduplicated BIGINT"),
    ],
)
def test_a_missing_console_column_is_added_alone_with_a_lock_timeout(monkeypatch, column, ddl):
    """The console's execution columns reach an existing deployment by migration: each,
    when missing, is added as the model declares it, and nothing else is."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing=column)

    database._apply_column_migrations()

    adds = [i for i, s in enumerate(engine.statements) if "ADD COLUMN" in s]
    assert [engine.statements[i] for i in adds] == [
        f"ALTER TABLE executions ADD COLUMN IF NOT EXISTS {ddl}"
    ]
    assert "lock_timeout" in engine.statements[adds[0] - 1]


def test_the_console_indexes_are_created_on_every_start(monkeypatch):
    """Idempotent (IF NOT EXISTS), so a restart with them in place changes nothing."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine)

    database._apply_column_migrations()

    created = {s.split()[5] for s in engine.statements if s.startswith("CREATE INDEX")}
    assert {
        "idx_jobs_completed_at",
        "idx_jobs_execution_completed_at",
        "idx_executions_created_at",
        "idx_executions_pipeline_created_at",
    } <= created
