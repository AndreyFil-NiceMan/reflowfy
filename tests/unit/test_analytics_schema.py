"""The analytics settings, the ClickHouse client wrapper and the history schema."""

import sys
import threading
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, cast

import clickhouse_connect
import pytest
from clickhouse_connect.driver import httputil

from analytics_support import FakeClickHouse, settings
from reflowfy.analytics import schema
from reflowfy.analytics.client import (
    DEDUP_SETTINGS,
    ClickHouseClient,
    connect,
    connect_reader,
    connection_kwargs,
    reader_settings,
)
from reflowfy.analytics.settings import AnalyticsSettings


class TestSettings:
    def test_off_by_default(self) -> None:
        found = AnalyticsSettings.from_env({})
        assert not found.enabled
        assert found.database == "reflowfy" and found.user == "default"
        assert (found.retention_days, found.sync_interval_seconds, found.max_hold_hours) == (
            30,
            10,
            72,
        )

    def test_every_variable_is_read(self) -> None:
        found = AnalyticsSettings.from_env(
            {
                "ANALYTICS_ENABLED": "Yes",
                "CLICKHOUSE_URL": " https://ch:8443 ",
                "CLICKHOUSE_USER": "writer",
                "CLICKHOUSE_PASSWORD": "pw",
                "CLICKHOUSE_DATABASE": "hist",
                "CLICKHOUSE_CLUSTER": "main",
                "CLICKHOUSE_CA_CERTS": "/ca.pem",
                "ANALYTICS_RETENTION_DAYS": "7",
                "ANALYTICS_SYNC_INTERVAL_SECONDS": "3",
                "ANALYTICS_SYNC_BATCH": "50",
                "ANALYTICS_SYNC_OVERLAP_SECONDS": "0",
                "ANALYTICS_SYNC_LEASE_SECONDS": "20",
                "ANALYTICS_MAX_HOLD_HOURS": "0",
                "ANALYTICS_TRACEBACK_MAX_CHARS": "100",
                "CLICKHOUSE_QUERY_USER": " reader ",
                "CLICKHOUSE_QUERY_PASSWORD": "rp",
                "ANALYTICS_MAX_RANGE_DAYS": "3",
                "ANALYTICS_QUERY_TIMEOUT_SECONDS": "4",
                "ANALYTICS_MAX_RESULT_ROWS": "500",
            }
        )
        assert found == AnalyticsSettings(
            enabled=True,
            url="https://ch:8443",
            user="writer",
            password="pw",
            database="hist",
            cluster="main",
            ca_certs="/ca.pem",
            retention_days=7,
            sync_interval_seconds=3,
            sync_batch=50,
            sync_overlap_seconds=0,
            lease_seconds=20,
            max_hold_hours=0,
            traceback_max_chars=100,
            query_user="reader",
            query_password="rp",
            max_range_days=3,
            query_timeout_seconds=4,
            max_result_rows=500,
        )

    def test_a_query_covers_the_retention_unless_a_range_is_set(self) -> None:
        assert settings(retention_days=7).range_days == 7
        assert settings(retention_days=7, max_range_days=2).range_days == 2

    def test_the_reader_is_the_query_user_or_the_writer(self) -> None:
        writer = settings(user="w", password="wp", query_timeout_seconds=4)
        assert (writer.reader().user, writer.reader().password) == ("w", "wp")
        assert writer.reader().request_timeout_seconds == 9  # the query's time, and 5 s
        reader = settings(user="w", password="wp", query_user="r", query_password="rp").reader()
        assert (reader.user, reader.password, reader.request_timeout_seconds) == ("r", "rp", 15)

    def test_enabled_without_a_url_is_refused(self) -> None:
        with pytest.raises(ValueError, match="CLICKHOUSE_URL"):
            AnalyticsSettings.from_env({"ANALYTICS_ENABLED": "1"})

    @pytest.mark.parametrize(
        ("value", "message"),
        [("ten", "is not a whole number"), ("0", "is below 1")],
    )
    def test_a_bad_number_names_its_variable(self, value: str, message: str) -> None:
        with pytest.raises(ValueError, match=f"ANALYTICS_RETENTION_DAYS.*{message}"):
            AnalyticsSettings.from_env({"ANALYTICS_RETENTION_DAYS": value})


class TestClient:
    def test_http_url(self) -> None:
        assert connection_kwargs(settings(url="http://ch", user="u", password="p")) == {
            "host": "ch",
            "port": 8123,
            "interface": "http",
            "secure": False,
            "username": "u",
            "password": "p",
            "connect_timeout": 5,
            "send_receive_timeout": 30,
        }

    @pytest.mark.parametrize("lease, expected", [(600, 30), (20, 10), (1, 1)])
    def test_a_request_never_outlasts_half_the_lease(self, lease: int, expected: int) -> None:
        found = connection_kwargs(settings(url="http://ch", lease_seconds=lease))
        assert found["send_receive_timeout"] == expected

    def test_https_url_with_a_ca(self) -> None:
        found = connection_kwargs(
            settings(url="https://ch.internal", user="w", password="p", ca_certs="/ca.pem")
        )
        assert found["port"] == 8443 and found["secure"] is True
        assert (found["username"], found["password"], found["ca_cert"]) == ("w", "p", "/ca.pem")

    def test_an_explicit_port_is_kept(self) -> None:
        found = connection_kwargs(settings(url="http://ch:9000", user="w"))
        assert (found["username"], found["port"]) == ("w", 9000)

    @pytest.mark.parametrize("url", ["ch:8123", "tcp://ch:9000", "http://"])
    def test_anything_but_an_http_url_is_refused_when_the_settings_are_made(self, url: str) -> None:
        with pytest.raises(ValueError, match="HTTP interface"):
            settings(url=url)
        with pytest.raises(ValueError, match="HTTP interface"):
            AnalyticsSettings.from_env({"CLICKHOUSE_URL": url})

    def test_the_wrapper_passes_the_dedup_settings_and_token(self) -> None:
        calls: List[Any] = []

        class Inner:
            def command(self, sql: str) -> None:
                calls.append(("command", sql))

            def query(self, sql: str, parameters: Dict[str, Any]) -> Any:
                calls.append(("query", sql, parameters))
                return types.SimpleNamespace(result_rows=[[1, "a"]], column_names=("n", "s"))

            def insert(self, table: str, rows: Any, **kwargs: Any) -> None:
                calls.append(("insert", table, rows, kwargs))

            def close(self) -> None:
                calls.append(("close",))

        client = ClickHouseClient(cast(Any, Inner()))
        client.command("SELECT 1")
        assert client.query_rows("SELECT x", {"p": 1}) == [(1, "a")]
        assert client.query_named("SELECT x", {"p": 1}) == [{"n": 1, "s": "a"}]
        client.insert("db.t", [(1,)], ("a",), "tok")
        client.reconnect()  # a shared pool is left alone
        client.close()
        assert calls[3] == (
            "insert",
            "db.t",
            [(1,)],
            {
                "column_names": ["a"],
                "settings": {**DEDUP_SETTINGS, "insert_deduplication_token": "tok"},
            },
        )
        assert calls[0] == ("command", "SELECT 1") and calls[-1] == ("close",)

    def test_connect_builds_the_client_from_the_settings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: Dict[str, Any] = {}

        def get_client(**kwargs: Any) -> object:
            seen.update(kwargs)
            return object()

        monkeypatch.setattr(clickhouse_connect, "get_client", get_client)
        monkeypatch.setenv("http_proxy", "http://proxy:3128")
        monkeypatch.setenv("https_proxy", "http://proxy:3129")
        monkeypatch.setenv("no_proxy", "near")
        assert isinstance(connect(settings(url="http://ch")), ClickHouseClient)
        assert seen["host"] == "ch" and seen["pool_mgr"].proxy.port == 3128
        connect(settings(url="https://ch", ca_certs="/ca.pem"))
        assert seen["pool_mgr"].proxy.port == 3129
        assert seen["pool_mgr"].connection_pool_kw["ca_certs"] == "/ca.pem"
        connect(settings(url="http://near"))
        assert seen["pool_mgr"].proxy is None

    def test_a_refused_connect_keeps_no_connections(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: Dict[str, Any] = {}

        def refuse(**kwargs: Any) -> object:
            seen.update(kwargs)
            kwargs["pool_mgr"].connection_from_url("http://ch")
            raise PermissionError("wrong password")

        monkeypatch.setattr(clickhouse_connect, "get_client", refuse)
        before = len(httputil.all_managers)
        with pytest.raises(PermissionError):
            connect(settings(url="http://ch"))
        assert len(httputil.all_managers) == before and len(seen["pool_mgr"].pools) == 0

    def test_reconnect_opens_a_new_connection_and_close_keeps_none(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        peers: List[Any] = []

        class Answer(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self) -> None:
                peers.append(self.client_address)
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, format: str, *args: Any) -> None:
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Answer)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        seen: Dict[str, Any] = {}

        def get_client(**kwargs: Any) -> object:
            seen.update(kwargs)
            return types.SimpleNamespace(close=lambda: None)

        monkeypatch.setattr(clickhouse_connect, "get_client", get_client)
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            client, pool = connect(settings(url=url)), seen["pool_mgr"]
            for _ in range(2):
                pool.request("GET", url)
            client.reconnect()
            pool.request("GET", url)
            client.close()
        finally:
            server.shutdown()
            server.server_close()
        assert peers[0] == peers[1] != peers[2]
        assert pool not in httputil.all_managers and len(pool.pools) == 0

    def test_the_readers_queries_are_read_only_and_bounded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: Dict[str, Any] = {}

        def get_client(**kwargs: Any) -> object:
            seen.update(kwargs)
            return object()

        monkeypatch.setitem(
            sys.modules, "clickhouse_connect", types.SimpleNamespace(get_client=get_client)
        )
        found = settings(
            url="http://ch",
            user="w",
            query_user="r",
            query_password="rp",
            query_timeout_seconds=4,
            max_result_rows=500,
        )
        assert isinstance(connect_reader(found), ClickHouseClient)
        assert (seen["username"], seen["password"], seen["send_receive_timeout"]) == ("r", "rp", 9)
        assert (
            seen["settings"]
            == reader_settings(found)
            == {
                "readonly": 2,
                "max_execution_time": 4,
                "max_result_rows": 500,
                "result_overflow_mode": "throw",
            }
        )


class TestRender:
    def test_single_node_tables_keep_insert_tokens(self) -> None:
        sql = schema.print_sql(settings())
        assert "ReplacingMergeTree(synced_at)" in sql and "ON CLUSTER" not in sql
        assert sql.count("non_replicated_deduplication_window = 1000") == len(schema.TTL_MOMENTS)
        assert "INTERVAL 30 DAY" in sql and "{" not in sql.replace("{shard}", "")
        assert sql.endswith("VALUES (2);\n")

    def test_a_cluster_gets_replicated_engines_and_on_cluster(self) -> None:
        sql = schema.print_sql(settings(cluster="main", retention_days=9))
        assert "CREATE DATABASE IF NOT EXISTS rf ON CLUSTER main" in sql
        assert (
            "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', "
            "'{replica}', synced_at)" in sql
        )
        assert "ReplicatedAggregatingMergeTree('/clickhouse/tables/" in sql
        assert "replicated_deduplication_window = 1000" in sql
        assert "non_replicated" not in sql and "INTERVAL 9 DAY" in sql

    def test_statements_create_every_table(self) -> None:
        sql = "\n".join(schema.statements(settings()))
        for table in schema.TABLES:
            assert f"rf.{table}" in sql

    def test_the_tables_and_what_their_retention_counts_from_are_read_from_the_ddl(self) -> None:
        assert schema.TABLES == (
            "schema_migrations",
            "executions",
            "job_outcomes",
            "job_steps",
            "pipeline_starts",
            "pipeline_hourly",
            "pipeline_hourly_mv",
        )
        assert schema.TTL_MOMENTS == {
            "executions": "toDateTime(completed_at)",
            "job_outcomes": "toDateTime(completed_at)",
            "job_steps": "toDateTime(completed_at)",
            "pipeline_starts": "toDateTime(created_at)",
            "pipeline_hourly": "hour",
        }
        assert schema.TELEMETRY_TTL_MOMENTS == {
            "otel_traces": "toDateTime(Timestamp)",
            "otel_traces_trace_id_ts": "Start",
            **{
                f"otel_metrics_{kind}": "TimeUnix"
                for kind in ("gauge", "sum", "histogram", "summary", "exponential_histogram")
            },
        }
        assert set(schema.TELEMETRY_TABLES) == {
            *schema.TELEMETRY_TTL_MOMENTS,
            "otel_traces_trace_id_ts_mv",
        }


class TestInit:
    def test_creates_everything_once(self) -> None:
        client = FakeClickHouse()
        first = schema.init(client, settings())
        assert first.applied == [1, 2] and first.retention_moved == {}
        assert set(client.tables) == set(schema.TABLES)
        sent = len(client.commands)
        again = schema.init(client, settings())
        assert again.applied == [] and again.retention_moved == {}
        # Only the bootstrap (IF NOT EXISTS) runs again
        assert len(client.commands) - sent == 2

    def test_a_new_retention_moves_every_ttl_without_rewriting_parts(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings())
        moved = schema.init(client, settings(retention_days=7))
        assert moved.retention_moved == {t: 7 for t in schema.TTL_MOMENTS}
        alters = [c for c in client.commands if "MODIFY TTL" in c]
        assert any("rf.pipeline_hourly MODIFY TTL hour + INTERVAL 7 DAY" in a for a in alters)
        assert any("toDateTime(completed_at) + INTERVAL 7 DAY" in a for a in alters)
        assert all(a.endswith("materialize_ttl_after_modify = 0") for a in alters)
        assert schema.ttl_days(client, "rf", schema.TTL_MOMENTS) == {
            t: 7 for t in schema.TTL_MOMENTS
        }

    def test_on_a_cluster_the_ttl_change_runs_on_every_node(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings(cluster="main"))
        schema.init(client, settings(cluster="main", retention_days=3))
        assert all(
            " ON CLUSTER main MODIFY TTL" in c
            for c in client.commands
            if "TTL" in c and "ALTER" in c
        )

    def test_ttl_is_read_as_clickhouse_prints_it(self) -> None:
        client = FakeClickHouse()
        client.tables["executions"] = (
            "ReplacingMergeTree",
            "ReplacingMergeTree(synced_at) TTL toDateTime(completed_at) + toIntervalDay(12)",
        )
        client.tables["not_ours"] = ("MergeTree", "MergeTree TTL d + toIntervalDay(1)")
        client.tables["job_steps"] = ("ReplacingMergeTree", "ReplacingMergeTree(synced_at)")
        assert schema.ttl_days(client, "rf", schema.TTL_MOMENTS) == {"executions": 12}


class TestTelemetryTables:
    ON = {"telemetry": True, "telemetry_retention_days": 9}

    def test_off_there_are_none(self) -> None:
        assert "otel_" not in schema.print_sql(settings())
        client = FakeClickHouse()
        schema.init(client, settings())
        assert schema.status(client, settings()).missing_telemetry == []

    def test_on_they_are_made_in_their_own_database_with_their_own_retention(self) -> None:
        sql = schema.print_sql(settings(**self.ON))
        assert "CREATE DATABASE IF NOT EXISTS otel;" in sql
        for table in schema.TELEMETRY_TABLES:
            assert f"otel.{table}" in sql
        assert "TTL toDateTime(Timestamp) + INTERVAL 9 DAY" in sql
        assert "TTL toDateTime(completed_at) + INTERVAL 30 DAY" in sql
        client = FakeClickHouse()
        schema.init(client, settings(**self.ON))
        found = schema.status(client, settings(**self.ON))
        assert found.ready and found.missing_telemetry == []
        assert found.retention_days["otel_traces"] == 9 and found.retention_days["executions"] == 30

    def test_on_a_cluster_they_are_replicated(self) -> None:
        sql = "\n".join(schema._telemetry(settings(cluster="main", **self.ON)))
        assert "CREATE DATABASE IF NOT EXISTS otel ON CLUSTER main" in sql
        assert sql.count("ReplicatedMergeTree(") == len(schema.TELEMETRY_TTL_MOMENTS)

    def test_each_databases_retention_moves_alone(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings(**self.ON))
        moved = schema.init(client, settings(telemetry=True, telemetry_retention_days=3))
        assert moved.retention_moved == {t: 3 for t in schema.TELEMETRY_TTL_MOMENTS}
        assert any(
            c.startswith("ALTER TABLE otel.otel_metrics_sum MODIFY TTL TimeUnix + INTERVAL 3 DAY")
            for c in client.commands
        )

    def test_turned_on_later_what_is_missing_is_named_and_the_history_still_ready(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings())
        found = schema.status(client, settings(**self.ON))
        assert found.missing_telemetry == list(schema.TELEMETRY_TABLES)
        assert found.ready  # the sync does not write them


class TestStatus:
    def test_a_version_not_applied_is_a_problem_the_sync_names(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings())
        client.versions.discard(2)  # made by an older Reflowfy
        found = schema.status(client, settings())
        assert not found.ready and found.missing_tables == []
        assert found.problems() == ["version 2 not applied"]

    def test_an_empty_server_is_not_ready(self) -> None:
        found = schema.status(FakeClickHouse(version="25.8.2"), settings())
        assert found.server_version == "25.8.2"
        assert found.applied == [] and found.retention_days == {}
        assert found.missing_tables == list(schema.TABLES)
        assert not found.ready

    def test_after_init_it_is_ready(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings())
        found = schema.status(client, settings())
        assert found.ready and found.applied == [1, 2]
        assert found.retention_days == {t: 30 for t in schema.TTL_MOMENTS}

    def test_a_table_that_would_keep_a_resent_batch_twice_is_named(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings())
        engine, full = client.tables["job_outcomes"]
        client.tables["job_outcomes"] = (engine, full.replace("non_replicated", "x"))
        found = schema.status(client, settings())
        assert found.without_dedup_window == ["job_outcomes"] and not found.ready

    def test_replicated_tables_need_no_window_setting(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings(cluster="main"))
        assert schema.status(client, settings(cluster="main")).ready

    def test_without_the_migrations_table_nothing_counts_as_applied(self) -> None:
        client = FakeClickHouse()
        schema.init(client, settings())
        del client.tables["schema_migrations"]
        found = schema.status(client, settings())
        assert found.applied == [] and found.missing_tables == ["schema_migrations"]
