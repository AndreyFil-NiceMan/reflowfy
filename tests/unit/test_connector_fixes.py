"""Connector fixes: what used to fail late, quietly or with a credential on show.

- ``api_destination`` sends non-ASCII header values as UTF-8 (static, templated per
  record, from a function), where httpx's ASCII encoding raised UnicodeEncodeError;
- a request httpx cannot build is a ``PermanentDestinationError`` naming only the
  exception type, sent once;
- an unknown ``auth_type`` raises when ``api_destination`` / ``id_based_api_source`` is
  built, not on the first send;
- a ``params_field`` on none of the records logs ``api_params_field_unmatched``;
- ``strip_trailing_semicolon`` drops ``--`` comments after the ``;`` (outside quotes);
- ``sql_source(time_column=...)`` logs ``sql_time_column_unused``;
- a source's repr hides its credentials; the console destination hides them in metadata;
- ``reflowfy.testing`` serializes every job's source as the manager does.
"""

import logging
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple

import httpx
import pytest

from reflowfy import AbstractPipeline, BaseSource, RuntimeParams
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.destinations.api import api_destination, wire_headers
from reflowfy.destinations.base import RetryConfig
from reflowfy.destinations.console import console_destination
from reflowfy.factories.source_factory import SourceRoundTripError
from reflowfy.http_auth import AUTH_TYPES, check_auth_type
from reflowfy.sources.api import id_based_api_source
from reflowfy.sources.sql import SqlSource, sql_source, strip_trailing_semicolon
from reflowfy.testing import CaptureDestination, run_pipeline
from testing_support import isolated_registry

Handler = Callable[[httpx.Request], httpx.Response]
RETRY = RetryConfig(max_attempts=3, min_wait_seconds=1, max_wait_seconds=10, multiplier=1)


@pytest.fixture
def transport(monkeypatch: pytest.MonkeyPatch) -> Callable[[Handler], List[httpx.Request]]:
    """Every client api_destination builds answers through ``handler``; requests are kept."""
    real = httpx.AsyncClient

    def install(handler: Handler) -> List[httpx.Request]:
        seen: List[httpx.Request] = []

        def recording(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return handler(request)

        mock = httpx.MockTransport(recording)

        def client(**kwargs: Any) -> httpx.AsyncClient:
            return real(transport=mock, **kwargs)

        monkeypatch.setattr(httpx, "AsyncClient", client)
        return seen

    return install


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> List[float]:
    waited: List[float] = []

    async def fake_sleep(seconds: float, *args: Any, **kwargs: Any) -> None:
        waited.append(seconds)

    monkeypatch.setattr("asyncio.sleep", fake_sleep)
    return waited


def _ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200)


def _x_headers(request: httpx.Request) -> Dict[bytes, bytes]:
    return {k: v for k, v in request.headers.raw if k.lower().startswith(b"x-")}


def _events(caplog: pytest.LogCaptureFixture, event: str) -> List[Dict[str, Any]]:
    return [r.__dict__ for r in caplog.records if r.__dict__.get("event") == event]


# --- api_destination: UTF-8 header values -------------------------------------------


class TestUtf8Headers:
    def test_wire_headers_encodes_names_and_values_as_utf8(self) -> None:
        assert wire_headers({"X-City": "Zürich", "X-Plain": "abc"}) == {
            b"X-City": "Zürich".encode("utf-8"),
            b"X-Plain": b"abc",
        }
        assert wire_headers({}) == {}

    async def test_a_static_header_with_a_non_ascii_value_is_sent(self, transport) -> None:
        seen = transport(_ok)
        dest = api_destination(
            url="https://sink.test/in", body={"a": 1}, headers={"X-Team": "café"}
        )

        await dest.send([{"id": 1}])

        (request,) = seen
        assert _x_headers(request) == {b"X-Team": "café".encode("utf-8")}

    async def test_templated_and_static_headers_per_record(self, transport) -> None:
        seen = transport(_ok)
        dest = api_destination(
            url="https://sink.test/items/{id}",
            headers={"X-City": "{city}", "X-Static": "naïve"},
        ).for_each_record()

        await dest.send([{"id": 1, "city": "Zürich"}, {"id": 2, "city": "Kraków"}])

        by_url = {str(r.url): _x_headers(r) for r in seen}
        assert by_url == {
            "https://sink.test/items/1": {
                b"X-Static": "naïve".encode("utf-8"),
                b"X-City": "Zürich".encode("utf-8"),
            },
            "https://sink.test/items/2": {
                b"X-Static": "naïve".encode("utf-8"),
                b"X-City": "Kraków".encode("utf-8"),
            },
        }

    async def test_a_headers_function_value_is_sent_as_utf8(self, transport) -> None:
        seen = transport(_ok)

        def headers(record: Dict[str, Any]) -> Dict[str, str]:
            return {"X-Owner": f"José {record['id']}"}

        dest = api_destination(
            url="https://sink.test/items/{id}", headers=headers
        ).for_each_record()

        await dest.send([{"id": 7}])

        (request,) = seen
        assert _x_headers(request) == {b"X-Owner": "José 7".encode("utf-8")}

    async def test_an_ascii_header_is_sent_unchanged(self, transport) -> None:
        seen = transport(_ok)
        dest = api_destination(url="https://sink.test/in", body={}, headers={"X-Team": "core"})
        await dest.send([])
        assert seen[0].headers["X-Team"] == "core"


# --- api_destination: a request that cannot be built -----------------------------------


class TestInvalidRequest:
    @pytest.mark.parametrize("error", [ValueError, TypeError])
    async def test_is_permanent_names_only_the_type_and_is_sent_once(
        self, transport, sleeps, error: type
    ) -> None:
        def refuse(request: httpx.Request) -> httpx.Response:
            raise error("record value 4111-1111 cannot be encoded")

        seen = transport(refuse)
        dest = api_destination(url="https://sink.test/in", body={"a": 1}, retry_config=RETRY)

        with pytest.raises(PermanentDestinationError) as info:
            await dest.send_with_retry([])

        assert str(info.value) == f"Destination 'api' error: Invalid request: {error.__name__}"
        assert "4111" not in str(info.value)
        assert isinstance(info.value.original_error, error)
        assert len(seen) == 1 and sleeps == []

    async def test_any_other_unexpected_error_is_still_retried(self, transport, sleeps) -> None:
        def broken(request: httpx.Request) -> httpx.Response:
            raise RuntimeError("transient")

        seen = transport(broken)
        dest = api_destination(url="https://sink.test/in", body={}, retry_config=RETRY)

        with pytest.raises(DestinationError) as info:
            await dest.send_with_retry([])

        assert not isinstance(info.value, PermanentDestinationError)
        assert "Unexpected error" in str(info.value)
        assert len(seen) == 3


# --- auth_type is checked when the connector is built -----------------------------------


class TestAuthType:
    @pytest.mark.parametrize("auth_type", ["oauth", "Bearerr", ""])
    def test_api_destination_refuses_an_unknown_auth_type_when_built(self, auth_type: str) -> None:
        with pytest.raises(ValueError) as info:
            api_destination(url="https://sink.test/in", auth_type=auth_type, auth_token="t")
        assert str(info.value) == (
            f"unknown auth_type {auth_type!r}: use 'bearer', 'apikey' or 'basic'"
        )

    def test_id_based_api_source_refuses_an_unknown_auth_type_when_built(self) -> None:
        with pytest.raises(ValueError, match="unknown auth_type 'token'"):
            id_based_api_source(
                base_url="https://api.test", endpoint_template="/users/{id}", auth_type="token"
            )

    def test_an_unknown_auth_type_fails_even_with_no_token_set_yet(self) -> None:
        # It used to fail only when a token was there to build the header with: with
        # none, the run sent without auth.
        with pytest.raises(ValueError, match="unknown auth_type"):
            api_destination(url="https://sink.test/in", auth_type="oauth")

    @pytest.mark.parametrize("auth_type", [None, "bearer", "APIKEY", "Basic"])
    def test_known_auth_types_in_any_case_and_none_are_accepted(
        self, auth_type: Optional[str]
    ) -> None:
        check_auth_type(auth_type)
        dest = api_destination(url="https://sink.test/in", auth_type=auth_type, auth_token="t")
        assert dest.config["url"] == "https://sink.test/in"
        id_based_api_source(
            base_url="https://api.test", endpoint_template="/u/{id}", auth_type=auth_type
        )

    def test_auth_types(self) -> None:
        assert AUTH_TYPES == ("bearer", "apikey", "basic")


# --- params_field on none of the records -------------------------------------------------


class TestParamsFieldUnmatched:
    async def test_a_params_field_nested_under_data_is_reported(
        self, transport, caplog: pytest.LogCaptureFixture
    ) -> None:
        seen = transport(_ok)
        dest = api_destination(
            url="https://sink.test/items/{data.id}", params_field="query"
        ).for_each_record()
        records = [{"data": {"id": i, "query": {"x": "1"}}} for i in (1, 2)]

        with caplog.at_level(logging.WARNING):
            await dest.send(records)

        (warning,) = _events(caplog, "api_params_field_unmatched")
        assert warning["levelno"] == logging.WARNING
        assert warning["records"] == 2
        assert "params_field 'query' is on none of the 2 records" in warning["message"]
        assert all(not r.url.params for r in seen)

    async def test_no_warning_when_one_record_has_it(
        self, transport, caplog: pytest.LogCaptureFixture
    ) -> None:
        seen = transport(_ok)
        dest = api_destination(
            url="https://sink.test/items/{id}", params_field="query"
        ).for_each_record()

        with caplog.at_level(logging.WARNING):
            await dest.send([{"id": 1, "query": {"x": "1"}}, {"id": 2}])

        assert _events(caplog, "api_params_field_unmatched") == []
        assert sorted(str(r.url) for r in seen) == [
            "https://sink.test/items/1?x=1",
            "https://sink.test/items/2",
        ]

    async def test_no_warning_without_a_params_field_or_without_records(
        self, transport, caplog: pytest.LogCaptureFixture
    ) -> None:
        transport(_ok)
        with caplog.at_level(logging.WARNING):
            await api_destination(url="https://sink.test/items/{id}").for_each_record().send(
                [{"id": 1}]
            )
            await api_destination(
                url="https://sink.test/items/{id}", params_field="query"
            ).for_each_record().send([])
        assert _events(caplog, "api_params_field_unmatched") == []


# --- sql_source: trailing comments, time_column -------------------------------------------


class TestSqlTrailingComments:
    @pytest.mark.parametrize(
        "sql, expected",
        [
            ("select 1;  -- c", "select 1"),
            ("select 1; -- one\n-- two\n", "select 1"),
            ("select 1 ;\n  -- note  \n\n", "select 1"),
            ("select ';--' as x;", "select ';--' as x"),
            ('select "a--b" from t; -- c', 'select "a--b" from t'),
        ],
    )
    def test_a_comment_after_the_semicolon_goes_with_it(self, sql: str, expected: str) -> None:
        assert strip_trailing_semicolon(sql) == expected

    @pytest.mark.parametrize(
        "sql",
        ["select 1 -- c", "select '--x' as y -- note", "select '; --' as y"],
    )
    def test_without_a_semicolon_the_query_keeps_its_comment(self, sql: str) -> None:
        assert strip_trailing_semicolon(sql + "  \n") == sql

    def test_a_dash_dash_inside_a_quoted_string_is_not_a_comment(self) -> None:
        assert strip_trailing_semicolon("select '--' as a, '; x' as b;") == (
            "select '--' as a, '; x' as b"
        )

    def test_a_query_with_a_trailing_comment_is_wrapped_and_runs(self, tmp_path: Path) -> None:
        import sqlite3

        path = tmp_path / "events.db"
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
        conn.executemany("INSERT INTO events VALUES (?)", [(i,) for i in range(1, 6)])
        conn.commit()
        conn.close()
        url = f"sqlite:///{path}"

        # No id_column: the probe wraps the query. id_column: MIN/MAX and windows do.
        plain = sql_source(url, "SELECT * FROM events ORDER BY id;  -- all of them")
        windowed = sql_source(
            url, "SELECT * FROM events WHERE id > {{ n }};  -- note", id_column="id", batch_size=2
        )
        try:
            assert list(plain.split({})) == [plain]
            ids = sorted(r["data"]["id"] for s in windowed.split({"n": 1}) for r in s.fetch({}))
            assert ids == [2, 3, 4, 5]
        finally:
            for source in (plain, windowed):
                engine = getattr(source, "_client", None)
                if engine is not None:
                    engine.dispose()


class TestSqlTimeColumn:
    @pytest.fixture(autouse=True)
    def _fresh(self) -> Iterator[None]:
        from reflowfy.sources import sql

        saved = set(sql._TIME_COLUMN_WARNED)
        sql._TIME_COLUMN_WARNED.clear()
        yield
        sql._TIME_COLUMN_WARNED.clear()
        sql._TIME_COLUMN_WARNED.update(saved)

    def test_time_column_logs_that_it_is_unused(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING):
            sql_source("sqlite://", "SELECT 1", time_column="created_at")
        (warning,) = _events(caplog, "sql_time_column_unused")
        assert warning["levelno"] == logging.WARNING
        assert "time_column='created_at' is not used" in warning["message"]
        assert "use id_column=" in warning["message"]

    def test_it_warns_once_however_often_the_source_is_rebuilt(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING):
            sql_source("sqlite://", "SELECT 1")
            for _ in range(3):  # a round-trip check and every job rebuild the source
                SqlSource("sqlite://", "SELECT 1", time_column="created_at")
            SqlSource("sqlite://", "SELECT 1", time_column="created_at", template=False)
        assert len(_events(caplog, "sql_time_column_unused")) == 1


# --- credentials hidden in reprs and console output --------------------------------------


class _TokenSource(BaseSource):
    secret_fields = ("token",)

    def __init__(self, token: str, rows: int = 1):
        super().__init__({"token": token, "rows": rows})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        return [{"id": i} for i in range(1, self.config["rows"] + 1)]

    def health_check(self) -> bool:
        return True


class TestRedaction:
    def test_a_sql_source_repr_hides_the_url_password(self) -> None:
        source = sql_source("postgresql://app:hunter2@db:5432/events", "SELECT 1")
        text = repr(source)
        assert "hunter2" not in text
        assert "'connection_url': 'postgresql://app:***@db:5432/events'" in text
        assert text.startswith("SqlSource(config={")

    def test_a_custom_sources_declared_secret_field_is_hidden(self) -> None:
        text = repr(_TokenSource("tok-123", rows=2))
        assert text == "_TokenSource(config={'token': '***', 'rows': 2})"

    def test_the_repr_does_not_change_the_config(self) -> None:
        source = _TokenSource("tok-123")
        repr(source)
        assert source.config["token"] == "tok-123"

    async def test_console_destination_hides_credentials_in_metadata(self, capsys) -> None:
        await console_destination().send(
            [{"id": 1}],
            metadata={
                "api_key": "abc-key",
                "db": "postgresql://u:pw-123@h/x",
                "region": "eu",
            },
        )
        out = capsys.readouterr().out
        assert "abc-key" not in out and "pw-123" not in out
        assert '"api_key": "***"' in out
        assert '"db": "postgresql://u:***@h/x"' in out
        assert '"region": "eu"' in out

    async def test_compact_console_output_hides_them_too(self, capsys) -> None:
        await console_destination(pretty_print=False).send([], metadata={"password": "pw-9"})
        out = capsys.readouterr().out
        assert "pw-9" not in out and "'password': '***'" in out


# --- reflowfy.testing serializes each job's source as the manager does --------------------


class _CannotRebuildSource(BaseSource):
    """``__init__`` takes ``endpoint`` but the config says ``url``: a worker cannot rebuild it."""

    fetched: List[str] = []

    def __init__(self, endpoint: str):
        super().__init__({"url": endpoint})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        _CannotRebuildSource.fetched.append(self.config["url"])
        return [{"id": 1}]

    def health_check(self) -> bool:
        return True


@pytest.fixture
def registry() -> Iterator[None]:
    with isolated_registry():
        yield


def _pipeline(name: str, source: BaseSource) -> Tuple[type, str]:
    class Pipeline(AbstractPipeline[RuntimeParams]):
        def define_source(self, runtime_params: RuntimeParams) -> Any:
            return source

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return CaptureDestination()

    built = type(name, (Pipeline,), {"name": name})
    return built, name


class TestTestingSerializesSources:
    def test_a_source_a_worker_could_not_rebuild_fails_the_run(self, registry) -> None:
        _CannotRebuildSource.fetched.clear()
        pipeline, _ = _pipeline("cf_cannot_rebuild", _CannotRebuildSource("http://h"))

        result = run_pipeline(pipeline)

        assert isinstance(result.error, SourceRoundTripError)
        assert "_CannotRebuildSource cannot be rebuilt on a worker" in str(result.error)
        assert _CannotRebuildSource.fetched == []  # failed before the fetch, as at planning
        assert result.sent == []

    def test_a_literal_credential_in_a_source_is_warned_about(
        self, registry, caplog: pytest.LogCaptureFixture
    ) -> None:
        pipeline, name = _pipeline("cf_literal_token", _TokenSource("tok-literal", rows=2))

        with caplog.at_level(logging.WARNING):
            result = run_pipeline(pipeline)

        assert result.ok, result.error
        assert len(result.sent) == 2
        warnings = _events(caplog, "literal_secret_serialized")
        assert [(w["pipeline_name"], w["field"]) for w in warnings] == [(name, "token")]
        assert all("tok-literal" not in w["message"] for w in warnings)


class TestSqlSplitWindows:
    """Round-2 findings on ``sql_source(id_column=...)`` planning."""

    @staticmethod
    def _db(tmp_path: Path, rows: List[Tuple[Any, str]], kind: str = "INTEGER") -> str:
        import sqlite3

        path = tmp_path / "w.db"
        conn = sqlite3.connect(path)
        conn.execute(f"CREATE TABLE t (id {kind}, v TEXT)")
        conn.executemany("INSERT INTO t VALUES (?, ?)", rows)
        conn.commit()
        conn.close()
        return f"sqlite:///{path}"

    @staticmethod
    def _read(url: str, batch_size: int) -> Tuple[List[Dict[str, Any]], List[str]]:
        from reflowfy.sources.sql import SqlSource

        source = SqlSource(url, "SELECT * FROM t", id_column="id", batch_size=batch_size)
        subs = list(source.split({}))
        values = sorted(r["data"]["v"] for s in subs for r in s.fetch({}))
        for s in [source, *subs]:
            engine: Any = getattr(s, "_client")
            if engine is not None:
                engine.dispose()
        return [s.config["slice"] for s in subs], values

    @pytest.mark.parametrize("bad", [0, -5, True, 2.5])
    def test_a_batch_size_below_one_is_refused(self, bad: Any) -> None:
        # 0 or less planned windows forever.
        from reflowfy.sources.sql import SqlSource

        with pytest.raises(ValueError, match="batch_size must be an int >= 1"):
            SqlSource("sqlite://", "SELECT 1", batch_size=bad)

    def test_a_templated_batch_size_is_checked_once_resolved(self, tmp_path: Path) -> None:
        from reflowfy.sources.sql import SqlSource

        url = self._db(tmp_path, [(1, "a")])
        source = SqlSource(url, "SELECT * FROM t", id_column="id", batch_size="{{ size }}")
        with pytest.raises(ValueError, match="batch_size must be an int >= 1"):
            list(source.split({"size": 0}))

    def test_a_templated_batch_size_runs_once_resolved(self, tmp_path: Path) -> None:
        # The template renders to text ("2"): it was refused as not an int.
        from reflowfy.sources.sql import SqlSource

        url = self._db(tmp_path, [(1, "a"), (2, "b"), (3, "c")])
        source = SqlSource(url, "SELECT * FROM t", id_column="id", batch_size="{{ size }}")
        assert len(list(source.split({"size": 2}))) == 2
        with pytest.raises(ValueError, match="batch_size must be an int >= 1, got 'many'"):
            list(source.split({"size": "many"}))

    def test_rows_with_a_null_id_get_a_job_of_their_own(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # They matched no range and were read by no job.
        url = self._db(tmp_path, [(1, "a"), (None, "b"), (3, "c"), (None, "d")])
        with caplog.at_level(logging.INFO):
            slices, values = self._read(url, 2)
        assert values == ["a", "b", "c", "d"]
        assert slices[-1] == {"null": True}
        events = [getattr(r, "event", None) for r in caplog.records]
        assert "sql_null_ids_planned" in events

    def test_only_null_ids_is_one_job(self, tmp_path: Path) -> None:
        url = self._db(tmp_path, [(None, "a"), (None, "b")])
        slices, values = self._read(url, 10)
        assert slices == [{"null": True}] and values == ["a", "b"]

    def test_sparse_ids_are_windowed_from_the_data(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Ids 1 and 10**9 at batch_size=1000 planned a million windows.
        url = self._db(tmp_path, [(1, "a"), (5, "b"), (10**9, "c")])
        with caplog.at_level(logging.INFO):
            slices, values = self._read(url, 2)
        assert values == ["a", "b", "c"]
        assert slices == [{"lo": 1, "hi": 10**9}, {"lo": 10**9, "hi": 10**9 + 1}]
        planned = [r for r in caplog.records if getattr(r, "event", None) == "sql_windows_planned"]
        assert getattr(planned[-1], "method") == "row_number"

    def test_tied_ids_at_an_edge_share_a_window(self, tmp_path: Path) -> None:
        rows = [(1, "a"), (7, "b"), (7, "c"), (7, "d"), (10**6, "e")]
        slices, values = self._read(self._db(tmp_path, rows), 2)
        assert values == ["a", "b", "c", "d", "e"]
        assert len(slices) == 3  # edges 1, 7, 10**6: the three 7s in one window

    def test_a_text_id_column_names_the_column_not_the_value(self, tmp_path: Path) -> None:
        url = self._db(tmp_path, [("secret-ish", "a")], kind="TEXT")
        with pytest.raises(ValueError, match="id_column 'id' must hold integers") as info:
            self._read(url, 10)
        assert "secret-ish" not in str(info.value)


class TestElasticWindowMode:
    """A typo ("rnage") used to plan snapshot jobs, silently."""

    def test_an_unknown_mode_is_refused(self) -> None:
        from reflowfy.sources.elastic import elastic_source

        with pytest.raises(
            ValueError, match="window_mode must be 'snapshot' or 'range', got 'rnage'"
        ):
            elastic_source(url="http://es", index="i", base_query={}, window_mode="rnage")

    def test_a_template_is_checked_once_resolved(self) -> None:
        from reflowfy.sources.elastic import elastic_source

        source = elastic_source(url="http://es", index="i", base_query={}, window_mode="{{ mode }}")
        assert source.resolve_parameters({"mode": "range"})["window_mode"] == "range"
        with pytest.raises(ValueError, match="got 'Range'"):
            source.resolve_parameters({"mode": "Range"})
