"""Dead database sessions must not block a replacement process.

A manager force-killed mid-plan left a session `idle in transaction` on the server for
10+ minutes (TCP keepalives default to two hours). The replacement's startup ran
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, which takes an exclusive table lock even
when it has nothing to do, queued behind that session, and never finished.
"""

import inspect
import re
import ssl
import threading
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlsplit

import asyncpg
import pytest
from asyncpg.connect_utils import _parse_connect_dsn_and_args
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError

import reflowfy.reflow_manager.database as database
from reflowfy.store.models import Base
from reflowfy.store.db_settings import (
    _ASYNCPG_READS,
    _ASYNCPG_TAKES,
    _say_ignored,
    async_engine_settings,
    database_url,
    sync_connect_args,
)
from reflowfy.worker.job_store import JobStore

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
    assert async_engine_settings(PG)[1] == {
        "server_settings": {
            "tcp_keepalives_idle": "30",
            "tcp_keepalives_interval": "10",
            "tcp_keepalives_count": "3",
        }
    }


def test_other_databases_get_no_postgres_only_settings():
    assert sync_connect_args("sqlite:///x.db") == {}
    lite = "sqlite+aiosqlite:///x.db"
    assert async_engine_settings(lite) == (lite, {})


def test_keepalives_can_be_turned_off_for_pgbouncer(monkeypatch):
    monkeypatch.setenv("DB_SESSION_KEEPALIVES", "false")
    assert sync_connect_args(PG) == {}
    assert async_engine_settings(PG) == (PG_ASYNC, {})


def test_keepalive_timings_are_configurable(monkeypatch):
    monkeypatch.setenv("DB_KEEPALIVE_IDLE_SECONDS", "5")
    assert "tcp_keepalives_idle=5" in str(sync_connect_args(PG)["options"])


class TestTheOptionsOfTheUrl:
    """One DATABASE_URL, two drivers: psycopg2 takes libpq's names, asyncpg refused them, and
    every connection of the worker failed."""

    def test_asyncpg_gets_each_the_way_it_takes_it(self, monkeypatch, caplog):
        monkeypatch.setenv("DB_SESSION_KEEPALIVES", "false")
        _say_ignored.cache_clear()
        url = (
            "postgresql://u:p%40s@db:5432/d?sslmode=verify-full&sslrootcert=/ca/a%20b.crt"
            "&connect_timeout=7&keepalives=1&target_session_attrs=read-write"
        )
        engine_url, args = async_engine_settings(url)
        assert engine_url == (
            "postgresql+asyncpg://u:p%40s@db:5432/d?target_session_attrs=read-write"
        )
        assert args["timeout"] == 7.0
        # What asyncpg itself reads of the DSN.
        asked = parse_qs(urlsplit(str(args["dsn"])).query)
        assert asked == {"sslmode": ["verify-full"], "sslrootcert": ["/ca/a b.crt"]}
        async_engine_settings(url)  # said once per process
        [said] = [r for r in caplog.records if "keepalives" in r.getMessage()]
        assert "p@s" not in said.getMessage() and "p%40s" not in said.getMessage()
        for forever in ("0", "-1"):
            assert async_engine_settings(f"{PG}?connect_timeout={forever}")[1] == {"timeout": None}
        assert async_engine_settings(f"{PG}?load_balance_hosts=random") == (PG_ASYNC, {})
        system = async_engine_settings(f"{PG}?sslrootcert=system&sslmode=verify-full")
        context = system[1]["ssl"]
        assert system == (PG_ASYNC, {"ssl": context})
        assert isinstance(context, ssl.SSLContext) and context.check_hostname
        direct = async_engine_settings(f"{PG}?sslrootcert=system&sslnegotiation=direct")[1]
        assert str(direct["dsn"]).endswith("?sslnegotiation=direct")
        crl = "sslcrl=/no.crl&ssl_min_protocol_version=TLSv1.3"
        assert "dsn" not in async_engine_settings(f"{PG}?sslrootcert=system&{crl}")[1]
        assert "no ssl_min_protocol_version, sslcrl:" in caplog.text
        with pytest.raises(FileNotFoundError):  # the client's certificate is read, not dropped
            async_engine_settings(f"{PG}?sslrootcert=system&sslcert=/no/x.crt&sslkey=/no/x.key")

    @pytest.mark.parametrize("scheme", ["postgresql", "postgresql+asyncpg"])
    def test_a_worker_with_an_address_of_its_own_keeps_asyncpgs_options(self, scheme, monkeypatch):
        """Dropped, `ssl=verify-full` was a connection that may be plain text."""
        monkeypatch.setenv("DB_SESSION_KEEPALIVES", "false")
        own = "?ssl=verify-full&statement_cache_size=0&prepared_statement_cache_size=0"
        url, args = async_engine_settings(PG.replace("postgresql", scheme, 1) + own)
        assert (make_url(url).query, args) == (make_url(PG + own).query, {})
        # Every argument of this asyncpg that a text can be.
        never_text = {"dsn", "loop", "connection_class", "record_class", "server_settings"}
        arguments = set(inspect.signature(asyncpg.connect).parameters) - never_text
        assert arguments <= _ASYNCPG_TAKES | _ASYNCPG_READS | {"database"}

    async def test_a_worker_opens_its_connection_with_them(self, monkeypatch):
        """Down to asyncpg's own reading of its arguments: no server is needed for that."""
        given: List[Any] = []

        async def connect(**kwargs: Any) -> Any:
            given.append(kwargs)
            addresses, params = _parse_connect_dsn_and_args(
                **{
                    **dict.fromkeys(inspect.signature(_parse_connect_dsn_and_args).parameters),
                    **{k: v for k, v in kwargs.items() if k != "timeout"},
                }
            )
            assert params.sslmode.name == "require" and addresses == [("db", 5432)]
            raise ConnectionRefusedError("far enough")

        monkeypatch.setattr("asyncpg.connect", connect)
        store = JobStore(f"{PG}?sslmode=require&connect_timeout=3")
        with pytest.raises(ConnectionRefusedError):
            async with store.sessions() as session:
                await session.connection()
        assert given[0]["timeout"] == 3.0

    def test_the_managers_keep_options_of_their_own(self):
        options = str(sync_connect_args(f"{PG}?options=-csearch_path%3Dapp")["options"])
        assert options.startswith("-csearch_path=app -c tcp_keepalives_idle=30")


class _FakeEngine:
    """Records every statement; raises for those matching ``lock_on``."""

    def __init__(self, lock_on: str = "", indexes: Dict[str, bool] | None = None):
        self.statements: List[str] = []
        self.lock_on = lock_on
        # The indexes pg_index holds, name -> indisvalid; every index exists by default
        self.indexes = dict.fromkeys(database.INDEXES, True) if indexes is None else indexes
        self.isolation: List[str] = []  # isolation level of each statement run
        self.lock_taken = 0  # pg_try_advisory_lock answers False this many times first

    def _ctx(self, isolation: str):
        engine = self

        class _Ctx:
            def __enter__(self_inner):
                conn = MagicMock()

                def execute(clause, params=None):
                    sql = str(clause)
                    if "FROM pg_class" in sql:
                        result = MagicMock()
                        result.all.return_value = list(engine.indexes.items())
                        return result
                    if engine.lock_on and engine.lock_on in sql:
                        raise OperationalError(
                            sql, {}, Exception("canceling statement: lock timeout")
                        )
                    engine.statements.append(sql)
                    engine.isolation.append(isolation)
                    result = MagicMock()
                    if "pg_try_advisory_lock" in sql:
                        result.scalar.return_value = engine.lock_taken == 0
                        engine.lock_taken = max(0, engine.lock_taken - 1)
                    return result

                conn.execute = execute
                return conn

            def __exit__(self_inner, *exc):
                return False

            def execution_options(self_inner, isolation_level: str):
                return engine._ctx(isolation_level)

        return _Ctx()

    def begin(self):
        return self._ctx("transaction")

    def connect(self):
        return self._ctx("transaction")


def _patch(monkeypatch, engine: _FakeEngine, missing: str = "") -> None:
    columns = {
        "jobs": [
            "job_id",
            "error_traceback",
            "attempts",
            "next_attempt_at",
            "parked_records",
            "parked_sent",
            "claimed_by",
        ],
        "executions": [
            "execution_id",
            "deduplicated_jobs",
            "rate_limit",
            "record_rate_limit",
            "rate_limit_changed_at",
            "driver_id",
            "driver_heartbeat_at",
            "plan_complete",
            "distributed_plan",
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
            "idle_periods",
            "idle_ms",
            "records_in",
            "records_out",
            "records_skipped",
            "records_deduplicated",
            "records_failed",
            "no_data",
            "reason",
        ],
        "dlq_jobs": ["id", "rate_limit", "record_rate_limit", "reason"],
        "dlq_jobs_archive": ["id", "rate_limit", "record_rate_limit", "reason"],
        "pipeline_schedules": ["pipeline_name", "paused", "paused_at", "paused_reason", "timezone"],
        "pipeline_starts": ["execution_id", "records_count", "updated_at", "traceparent"],
        "analytics_sync_state": ["stream", "last_error_type", "last_error_stream", "last_error_at"],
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
    assert len(adds) == 2
    assert "lock_timeout" in engine.statements[adds[0] - 1]  # set in the same transaction
    # Runs an older version had planned are not taken for cut short (total_jobs says so).
    assert "SET plan_complete = TRUE WHERE total_jobs > 0" in engine.statements[adds[1]]


def test_the_sync_states_missing_error_column_is_added(monkeypatch):
    """A deployment from before /analytics/status: the sync's lease row gets the column
    its last failure is kept in."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="last_error_type")

    database._apply_column_migrations()

    [added] = [s for s in engine.statements if "ADD COLUMN" in s]
    assert "analytics_sync_state" in added and "last_error_type" in added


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


def test_a_missing_schedule_timezone_column_is_added(monkeypatch):
    """Empty on the rows there are: their cron was read in UTC."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="timezone")

    database._apply_column_migrations()

    adds = [s for s in engine.statements if "ADD COLUMN" in s]
    assert adds == ["ALTER TABLE pipeline_schedules ADD COLUMN IF NOT EXISTS timezone VARCHAR(255)"]


def test_a_missing_execution_no_data_column_is_added(monkeypatch):
    """An upgrade adds `no_data` (NOT NULL, default false: every earlier run had data)."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="no_data")

    database._apply_column_migrations()

    adds = [s for s in engine.statements if "ADD COLUMN" in s]
    assert adds == [
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS no_data BOOLEAN NOT NULL DEFAULT FALSE"
    ]


def test_a_missing_start_request_traceparent_column_is_added(monkeypatch):
    """NULL on the requests from before it: their runs' plans link to nothing."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="traceparent")

    database._apply_column_migrations()

    adds = [s for s in engine.statements if "ADD COLUMN" in s]
    assert adds == ["ALTER TABLE pipeline_starts ADD COLUMN IF NOT EXISTS traceparent VARCHAR(64)"]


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


def test_adding_pipeline_starts_updated_at_backfills_it_in_the_same_transaction(monkeypatch):
    """The ADD COLUMN stamps every older row with the migration's time; the backfill
    gives each its last change instead (started, else asked for), in that transaction."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="updated_at")

    database._apply_column_migrations()

    adds = [i for i, s in enumerate(engine.statements) if "ADD COLUMN" in s]
    assert [engine.statements[i] for i in adds] == [
        "ALTER TABLE pipeline_starts ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP "
        "NOT NULL DEFAULT (timezone('UTC', statement_timestamp()))"
    ]
    assert "lock_timeout" in engine.statements[adds[0] - 1]
    assert engine.statements[adds[0] + 1] == (
        "UPDATE pipeline_starts SET updated_at = coalesce(started_at, created_at)"
    )
    assert [s for s in engine.statements if s.startswith("UPDATE")] == [
        engine.statements[adds[0] + 1]
    ]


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
        ("idle_periods", "idle_periods JSON"),
        ("idle_ms", "idle_ms BIGINT"),
        ("records_in", "records_in BIGINT"),
        ("records_out", "records_out BIGINT"),
        ("records_skipped", "records_skipped BIGINT"),
        ("records_deduplicated", "records_deduplicated BIGINT"),
        ("records_failed", "records_failed BIGINT"),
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


def test_a_missing_run_reason_column_is_added_to_each_table(monkeypatch):
    """An upgrade finds none of the three tables with it (_patch drops it from each)."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine, missing="reason")

    database._apply_column_migrations()

    assert [s for s in engine.statements if "ADD COLUMN" in s] == [
        f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS reason TEXT"
        for table in ("executions", "dlq_jobs", "dlq_jobs_archive")
    ]


def _events(caplog: Any, event: str) -> List[Any]:
    return [r for r in caplog.records if getattr(r, "event", "") == event]


def test_the_column_migrations_build_no_index(monkeypatch):
    """Startup does not wait for an index: init_db hands them to start_index_builder."""
    engine = _FakeEngine(indexes={})
    _patch(monkeypatch, engine)

    database._apply_column_migrations()

    assert not [s for s in engine.statements if "INDEX" in s]


def test_valid_indexes_in_place_are_left_alone(monkeypatch, caplog):
    """Indexes in place and valid: a restart builds nothing (and logs no build)."""
    caplog.set_level("INFO")  # index_built is an info line
    engine = _FakeEngine()
    _patch(monkeypatch, engine)

    database._create_missing_indexes()

    assert not [s for s in engine.statements if "INDEX" in s]
    assert not _events(caplog, "index_built")


def test_a_missing_index_is_built_concurrently_by_one_process_at_a_time(monkeypatch, caplog):
    """A plain CREATE INDEX blocks every write to the table while it builds; CONCURRENTLY
    does not, cannot run inside a transaction, and runs under the builders' advisory lock."""
    caplog.set_level("INFO")
    indexes = dict.fromkeys(database.INDEXES, True)
    del indexes["idx_jobs_completed_at"]
    engine = _FakeEngine(indexes=indexes)
    _patch(monkeypatch, engine)

    database._create_missing_indexes()

    assert engine.statements == [
        "SELECT pg_try_advisory_lock(:key)",
        "CREATE INDEX CONCURRENTLY idx_jobs_completed_at "
        "ON jobs(completed_at) WHERE completed_at IS NOT NULL",
        "SELECT pg_advisory_unlock(:key)",
    ]
    assert set(engine.isolation) == {"AUTOCOMMIT"}
    assert not [s for s in engine.statements if "lock_timeout" in s]  # it may wait
    (built,) = _events(caplog, "index_built")
    assert (built.index, built.rebuilt) == ("idx_jobs_completed_at", False)


def test_an_index_left_invalid_by_a_build_that_died_is_built_again(monkeypatch, caplog):
    """IF NOT EXISTS would keep an INVALID index for good; under the lock no build is in
    progress, so it is dropped first."""
    caplog.set_level("INFO")
    indexes = dict.fromkeys(database.INDEXES, True)
    indexes["idx_executions_created_at"] = False
    engine = _FakeEngine(indexes=indexes)
    _patch(monkeypatch, engine)

    database._create_missing_indexes()

    assert [s.split()[:3] for s in engine.statements if "INDEX" in s] == [
        ["DROP", "INDEX", "CONCURRENTLY"],
        ["CREATE", "INDEX", "CONCURRENTLY"],
    ]
    assert all("idx_executions_created_at" in s for s in engine.statements if "INDEX" in s)
    (built,) = _events(caplog, "index_built")
    assert built.rebuilt is True


def test_an_index_that_cannot_be_built_is_left_for_a_later_start(monkeypatch, caplog):
    engine = _FakeEngine(lock_on="CREATE INDEX", indexes={})
    _patch(monkeypatch, engine)

    database._create_missing_indexes()  # does not raise: an index only speeds reads up

    assert len(_events(caplog, "index_build_skipped")) == len(database.INDEXES)
    assert engine.statements[-1] == "SELECT pg_advisory_unlock(:key)"  # the lock is let go


def test_a_database_that_cannot_be_read_is_logged_not_raised(monkeypatch, caplog):
    """The builder runs on its own thread: an error there would end it with a bare
    traceback on stderr."""
    engine = _FakeEngine(lock_on="pg_try_advisory_lock")
    _patch(monkeypatch, engine)

    database._create_missing_indexes()

    assert len(_events(caplog, "index_check_failed")) == 1


def test_a_builder_waits_idle_while_another_process_builds(monkeypatch):
    """Never blocked in pg_advisory_lock: a session blocked there holds a snapshot, which
    the other process's CREATE INDEX CONCURRENTLY waits for, so neither would finish. It
    asks again between pauses, holding nothing, and then finds the indexes built."""
    engine = _FakeEngine()
    engine.lock_taken = 2
    _patch(monkeypatch, engine)
    pauses: List[float] = []
    monkeypatch.setattr(database.time, "sleep", pauses.append)

    database._create_missing_indexes()

    assert pauses == [database.INDEX_BUILD_LOCK_POLL_SECONDS] * 2
    assert engine.statements.count("SELECT pg_try_advisory_lock(:key)") == 3
    assert not [s for s in engine.statements if "pg_advisory_lock(" in s]
    assert not [s for s in engine.statements if "INDEX" in s]  # the other built them


def test_the_builder_runs_on_a_thread_of_its_own(monkeypatch):
    ran: List[str] = []
    monkeypatch.setattr(
        database, "_create_missing_indexes", lambda: ran.append(threading.current_thread().name)
    )

    thread = database.start_index_builder()
    thread.join(5)

    assert ran == ["index-builder"] and thread.daemon


def test_the_jobs_indexes_built_later_are_the_ones_a_new_table_gets():
    """An index of the models reaches an existing table only through database.INDEXES."""
    from sqlalchemy.dialects import postgresql
    from sqlalchemy.schema import CreateIndex

    from reflowfy.store.models import Job

    def words(definition):
        return definition.replace("(", " ").replace(")", " ").replace("jobs.", "").split()

    of_the_models = {
        str(index.name): str(CreateIndex(index).compile(dialect=postgresql.dialect()))
        for index in Job.__table__.indexes
        if str(index.name).startswith("ix_jobs_") and len(index.expressions) > 1
    }
    assert len(of_the_models) == 5
    for name, created in of_the_models.items():
        assert words(created) == ["CREATE", "INDEX", name, *words(database.INDEXES[name])]


# ----- the models and the migrations say the same --------------------------------------

#: The columns no migration adds: they came with their table, so every database that has
#: the table has them. A column added to a model later is never one of these.
CREATED_WITH_THE_TABLE = {
    "analytics_sync_state": "stream owner heartbeat_at synced_at watermark_ts watermark_id "
    "pending_token pending_to_ts pending_to_id pending_ids",
    "dlq_jobs": "id job_payload pipeline_name scheduled_at delay_minutes status retry_count "
    "max_retries error_message execution_id created_at updated_at processed_at",
    "dlq_jobs_archive": "id job_payload pipeline_name delay_minutes retry_count max_retries "
    "error_message created_at archived_at",
    "executions": "execution_id pipeline_name state total_jobs jobs_dispatched jobs_completed "
    "jobs_failed runtime_params error_message created_at updated_at completed_at",
    "failed_records": "job_id position execution_id record_key transformation error_type "
    "error_message record size_bytes created_at retry_job_id",
    "job_record_chunks": "job_id first_record records",
    "jobs": "job_id execution_id batch_number state job_payload processed_records stats "
    "error_message created_at updated_at dispatched_at completed_at",
    "pipeline_schedules": "pipeline_name schedule_name cron_expression runtime_params enabled "
    "next_run_at last_triggered_at last_execution_id created_at updated_at",
    "pipeline_starts": "execution_id parent_execution_id parent_job_id pipeline_name params "
    "records rate_limit depth status error created_at started_at",
    "processed_records": "record_hash job_id created_at",
    "rate_limit_state": "pipeline_name tokens max_tokens refill_rate last_update",
    "worker_processes": "worker_id hostname pid version started_at heartbeat_at "
    "heartbeat_seconds stopped_at partitions current_job_id current_execution_id job_outcomes",
}


@pytest.fixture
def added_columns(monkeypatch) -> Dict[Any, str]:
    """What the migrations add to a database that has none of it: (table, column) -> the
    definition."""
    engine = _FakeEngine()
    _patch(monkeypatch, engine)
    monkeypatch.setattr(
        "sqlalchemy.inspect", lambda eng: SimpleNamespace(get_columns=lambda table: [])
    )
    database._apply_column_migrations()
    adds = [
        re.match(r"ALTER TABLE (\w+) ADD COLUMN IF NOT EXISTS (\w+) (.+)", s)
        for s in engine.statements
    ]
    return {(m[1], m[2]): m[3] for m in adds if m}


def test_every_column_of_the_models_reaches_an_upgraded_database(added_columns):
    """A column without its ALTER TABLE works on every new database and fails on each
    upgraded one: add it to database._apply_column_migrations. (A new table: list its
    columns above.)"""
    models = {(t.name, c.name) for t in Base.metadata.tables.values() for c in t.columns}
    created = {(t, c) for t, names in CREATED_WITH_THE_TABLE.items() for c in names.split()}
    assert created.isdisjoint(added_columns)
    assert created | set(added_columns) == models


def test_a_migrated_column_is_the_one_a_new_table_gets(added_columns):
    from sqlalchemy.dialects import postgresql

    dialect = postgresql.dialect()
    differ = set()
    for (table, name), definition in added_columns.items():
        column = Base.metadata.tables[table].columns[name]
        made = column.type.compile(dialect=dialect).replace(" WITHOUT TIME ZONE", "")
        made = made.replace("FLOAT", "DOUBLE PRECISION")
        assert re.split(r" (?:NOT NULL|DEFAULT)", definition)[0] == made, (table, name)
        if ("NOT NULL" in definition) is column.nullable:
            differ.add((table, name))
    # Nullable on a database from before it, NOT NULL on a new one.
    assert differ == {("executions", "deduplicated_jobs")}


def test_an_index_on_a_migrated_column_is_built_on_an_upgraded_database(added_columns):
    """``create_all`` makes no index on a table that exists: database.INDEXES has to."""
    only_new = {
        index.name
        for table in Base.metadata.tables.values()
        for index in table.indexes
        if index.name not in database.INDEXES
        and any((table.name, column.name) in added_columns for column in index.columns)
    }
    # INDEXES builds the same index as idx_executions_parent_execution_id, on new
    # databases too: those have it twice.
    assert only_new == {"ix_executions_parent_execution_id"}
