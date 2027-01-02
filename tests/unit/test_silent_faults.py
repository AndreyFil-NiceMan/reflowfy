"""The bugs of the 2026-12-23 hunt that lost, changed or exposed data without an error."""

import asyncio
import functools
import json
import logging
import ssl
import sys
import threading
from collections import OrderedDict, deque
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List
from uuid import UUID

import httpx
import pytest
from pydantic import BaseModel

from reflowfy import (
    BaseDestination,
    BaseSource,
    RetryConfig,
    SourceError,
    api_destination,
    destination,
    elastic_source,
    fan_out,
    id_based_api_source,
    kafka_destination,
    s3_source,
    secret,
    sql_source,
    transformation,
)
from reflowfy.core import kafka_settings, pipeline_discovery
from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.literal import literal
from reflowfy.core.retry import input_per_attempt
from reflowfy.core.secrets import (
    REDACTED,
    SecretRef,
    mask_error_text,
    mask_url_password,
    mask_url_passwords_in_text,
    redact_config,
)
from reflowfy.core.serialization import to_json_safe
from reflowfy.destinations.base import RequestBudget
from reflowfy.destinations.record import _group_key
from reflowfy.sources import elastic
from reflowfy.sources.static import StaticSource
from reflowfy.testing.cassette import FixtureError, Session, activate, from_stored, to_stored

FAST = dict(min_wait_seconds=0.0, max_wait_seconds=0.0, multiplier=0.0)


# ---- templates in every setting ---------------------------------------------------------------


class TestTemplatesAreFilledEverywhere:
    def _api(self, monkeypatch: pytest.MonkeyPatch, **settings: Any) -> List[httpx.Request]:
        seen: List[httpx.Request] = []

        def answer(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(200, json=[{"id": 1}])

        real = httpx.Client

        def client(**kwargs: Any) -> httpx.Client:
            return real(transport=httpx.MockTransport(answer), **kwargs)

        monkeypatch.setattr(httpx, "Client", client)
        params = {"env": "eu", "day": "2026-01-02", "tok": "t1", "ids": [7]}
        id_based_api_source(**settings).fetch(params)
        return seen

    def test_api_batch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        (request,) = self._api(
            monkeypatch,
            base_url="http://{{ env }}.test",
            endpoint_template="/{{ env }}/search?v=1",
            params={"day": "{{ day }}"},
            headers={"X-Tok": "{{ tok }}"},
        )
        assert str(request.url) == "http://eu.test/eu/search?v=1&day=2026-01-02"
        assert request.headers["x-tok"] == "t1"

    def test_api_per_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        (request,) = self._api(
            monkeypatch,
            base_url="http://x.test",
            endpoint_template="/{{ env }}/items/{id}",
            method="POST",
            body={"id": "{id}", "env": "{{ env }}"},
        )
        assert request.url.path == "/eu/items/7"
        assert json.loads(request.content) == {"id": "7", "env": "eu"}

    def test_a_filled_value_with_braces_is_text(self, monkeypatch: pytest.MonkeyPatch) -> None:
        source = id_based_api_source("http://x", "/i/{id}", body={"q": "{{ q }}"}, method="POST")
        resolved = source.resolve_parameters({"q": '{"a": {id}}'})
        assert resolved is not None and resolved["body"]["q"] == '{"a": {id}}'
        from reflowfy.sources.api import _with_id

        assert _with_id('{"a": 1}/{id}', 5) == '{"a": 1}/5'

    def test_s3(self) -> None:
        asked: List[Dict[str, Any]] = []

        class Client:
            def get_paginator(self, name: str) -> Any:
                keys = ["d/2026-a.json", "d/2025-a.json"]
                return SimpleNamespace(
                    paginate=lambda **kw: [{"Contents": [{"Key": k} for k in keys]}]
                )

            def get_object(self, **kwargs: Any) -> Any:
                asked.append(kwargs)
                return {"Body": SimpleNamespace(read=lambda: b"text")}

        source = s3_source("{{ b }}", file_pattern="{{ y }}-*.json", content_type="{{ kind }}")
        setattr(source, "_client", Client())
        params = {"b": "bkt", "y": "2026", "kind": "text"}

        (job,) = source.split(params)
        assert job.config["keys"] == ["d/2026-a.json"]
        assert source.fetch(params) == [{"data": "text"}]
        assert asked == [{"Bucket": "bkt", "Key": "d/2026-a.json"}]

    def test_a_templated_address_gets_a_connection_of_its_own(self, tmp_path: Path) -> None:
        source = sql_source("sqlite:///{{ db }}", "SELECT 1 AS n")
        assert source.fetch({"db": str(tmp_path / "a.db")}) == [{"data": {"n": 1}}]
        assert source._client is None  # not the shared object's: other jobs name another
        assert list(source.split({"db": str(tmp_path / "a.db")})) == [source]

    def test_a_plain_address_keeps_its_connection(self) -> None:
        source = elastic_source("http://es", "i", {"query": {"term": {"a": "{{ a }}"}}})
        assert source.filled(source.resolve_parameters({"a": 1}) or {}) is source
        other = elastic_source("https://{{ h }}", "i", {}, verify_certs=False)
        filled = other.filled(other.resolve_parameters({"h": "es"}) or {})
        assert filled is not other and filled.connection_settings(filled.config)["hosts"] == [
            "https://es"
        ]

    def test_a_custom_source_is_itself(self) -> None:
        source = StaticSource([{"a": 1}])
        assert source.filled({"records": []}) is source


def test_a_secret_is_a_value_not_a_template(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HUNT_KEY", "p{{1}}w{% x")
    source = elastic_source("http://es", "i", {}, api_key=secret("HUNT_KEY"))
    resolved = parameter_resolver.resolve(source.config, {})
    assert resolved["api_key"] == "p{{1}}w{% x" and isinstance(resolved["api_key"], SecretRef)


# ---- S3 content, values without a JSON form ---------------------------------------------------


@pytest.mark.parametrize("wrong", ["jsonl", "JSON", ""])
def test_an_unknown_content_type_is_refused(wrong: str) -> None:
    with pytest.raises(ValueError, match="not one of json, csv, text, binary"):
        s3_source("b", content_type=wrong)


@pytest.mark.parametrize(
    "kind, body, records",
    [
        ("csv", b"\xef\xbb\xbfid,name\n1,a\n", [{"data": {"id": "1", "name": "a"}}]),
        ("json", b'\xef\xbb\xbf[{"id": 1}]', [{"data": {"id": 1}}]),
        ("text", b"\xef\xbb\xbfhi", [{"data": "hi"}]),
    ],
)
def test_a_byte_order_mark_is_not_content(kind: str, body: bytes, records: List[Any]) -> None:
    source = s3_source("b", content_type=kind, keys=["k"])
    answer = {"Body": SimpleNamespace(read=lambda: body)}
    setattr(source, "_client", SimpleNamespace(get_object=lambda **kw: answer))
    assert source.fetch({}) == records


class _Slotted:
    __slots__ = ("lo", "hi")

    def __init__(self) -> None:
        self.lo, self.hi = 1, 5

    def __str__(self) -> str:
        return "[1, 5)"


class _Range(_Slotted):  # psycopg2's NumericRange: slots, and an empty __dict__
    pass


class _Plain:
    def __init__(self) -> None:
        self.a = Decimal("1.5")


class _Model(BaseModel):  # pydantic declares slots of its own, beside the fields
    n: int


class _Weak:
    __slots__ = ("__dict__", "__weakref__")

    def __init__(self) -> None:
        self.a = 1


class _Empty:
    pass


class _One:
    __slots__ = "text"


class _OneSlot(_One):
    def __str__(self) -> str:
        return "one"


def test_values_without_a_json_form() -> None:
    assert to_json_safe({"r": _Range(), "rs": [_Range()]}) == {"r": "[1, 5)", "rs": ["[1, 5)"]}
    assert to_json_safe(_Plain()) == {"a": "1.5"}
    assert to_json_safe([_Model(n=1), _Weak(), _Empty(), _OneSlot()]) == [
        {"n": 1},
        {"a": 1},
        {},
        "one",
    ]
    assert to_json_safe([b"\x89PNG", bytearray(b"a"), memoryview(b"b")]) == [
        "iVBORw==",
        "YQ==",
        "Yg==",
    ]


# ---- retries, groups --------------------------------------------------------------------------


class _Uncopyable:
    def __deepcopy__(self, memo: Any) -> Any:
        raise TypeError("cannot pickle")


@pytest.mark.parametrize("attempts", [1, 3])
def test_a_value_that_cannot_be_copied_fails_no_step(attempts: int) -> None:
    client = _Uncopyable()
    given = input_per_attempt([{"n": 1, "client": client}], RetryConfig(max_attempts=attempts))
    first = given()
    assert first[0]["client"] is client
    first[0]["n"] = 2
    if attempts > 1:
        assert given() == [{"n": 1, "client": client}]


def test_a_list_that_holds_itself_beside_such_a_value() -> None:
    batch: List[Any] = [_Uncopyable()]
    batch.append(batch)
    given = input_per_attempt(batch, RetryConfig(max_attempts=2))
    assert given() is batch
    again = given()
    assert again is not batch and again[1] is again


class _Doubling:
    def __init__(self) -> None:
        self.calls = 0

    def attempt(self) -> None:
        self.calls += 1
        if self.calls == 1:
            raise ConnectionError("first")


@pytest.mark.parametrize("kind", ["sync", "async", "per_record", "async_per_record"])
async def test_a_retried_step_that_writes_in_place_applies_it_once(kind: str) -> None:
    remote = _Doubling()
    options: Dict[str, Any] = {"retry": RetryConfig(max_attempts=3, **FAST)}

    def double(record: Any) -> None:
        record["amount"] *= 2

    if kind == "sync":

        @transformation(f"hunt_{kind}", **options)
        def step(records: Any, params: Any) -> Any:
            for record in records:
                double(record)
            remote.attempt()
            return records

    elif kind == "async":

        @transformation(f"hunt_{kind}", **options)
        async def step(records: Any, params: Any) -> Any:
            for record in records:
                double(record)
            remote.attempt()
            return records

    elif kind == "per_record":

        @transformation(f"hunt_{kind}", per_record=True, **options)
        def step(record: Any, params: Any) -> Any:
            double(record)
            remote.attempt()
            return record

    else:

        @transformation(f"hunt_{kind}", per_record=True, **options)
        async def step(record: Any, params: Any) -> Any:
            double(record)
            remote.attempt()
            return record

    pipeline = SimpleNamespace(
        name="hunt",
        define_transformations=lambda records, params: [step()],
        define_destination=lambda records, params: None,
    )
    source = StaticSource([{"amount": 1.0}, {"amount": 2.0}])
    sent = (await _transformed(pipeline, source))[1]
    assert [r["amount"] for r in sent] == [2.0, 4.0]


async def _transformed(pipeline: Any, source: BaseSource) -> Any:
    from reflowfy.execution.transformation_runner import (
        apply_transformations_iteratively_async,
    )

    records = source.fetch({})
    out = await apply_transformations_iteratively_async(pipeline, records, {})
    return records, out[0]


class _Table(BaseDestination):
    """A custom destination that keeps its setting on ``self``, not in ``config``."""

    def __init__(self, table: str) -> None:
        super().__init__({})
        self.table = table

    async def send(self, records: Any, metadata: Any = None) -> None: ...

    async def health_check(self) -> bool:
        return True


class _Signer:
    def __init__(self, tenant: str) -> None:
        self.tenant = tenant

    def sign(self, record: Any) -> str:
        return self.tenant


class TestGroups:
    def _api(self, headers: Any) -> str:
        return _group_key(api_destination(url="http://x", per_record=True, headers=headers))

    def test_another_tenants_token_is_another_place(self) -> None:
        def headers(token: str) -> Any:
            return lambda record: {"Authorization": token}

        first, other, again = (self._api(headers(token)) for token in ("a", "b", "a"))
        assert first != other
        assert first == again  # a new function each record

    def test_defaults_and_containers_of_a_function(self) -> None:
        table = {"a": 1}

        def reads(source: Any) -> Any:
            return lambda record, *, k="x", t=source: {"k": str(t)}

        first, again = self._api(reads(table)), self._api(reads(table))
        assert first == again == self._api(reads(dict(table)))  # built per record
        assert self._api(reads(table)) != self._api(reads({"a": 2}))
        large = {str(n): n for n in range(1000)}  # not read through for every record
        first, again = self._api(reads(large)), self._api(reads(large))
        assert first == again != self._api(reads(dict(large)))

    def test_what_a_custom_destination_may_hold(self) -> None:
        def key(*held: Any) -> str:
            made = _Table("orders")
            setattr(made, "held", held)
            return _group_key(made)

        def held(tenant: str) -> List[Any]:
            signer = _Signer(tenant)
            return [
                *(threading.Lock(), threading.RLock(), asyncio.Lock(), logging.getLogger("x")),
                *({"b", "a"}, Decimal("1.5"), tenant.encode(), deque([tenant]), _Signer),
                *(signer, signer.sign, functools.partial(signer.sign, "k"), OrderedDict(a=1)),
            ]

        first, again = key(*held("a")), key(*held("a"))
        assert first == again
        for one, other in zip(held("a")[6:8], held("b")[6:8]):
            assert key(one) != key(other)
        for one, other in zip(held("a")[9:12], held("b")[9:12]):
            assert key(one) != key(other)

    def test_what_cannot_be_compared_is_only_equal_to_itself(self) -> None:
        def key(held: Any) -> str:
            made = _Table("orders")
            setattr(made, "held", held)
            return _group_key(made)

        def lines() -> Any:
            yield 1

        one = lines()
        assert key(one) == key(one) != key(lines())
        many = [_Signer(str(n)) for n in range(300)]  # past what is looked into
        assert key(many) == key(many) != key([*many[:-1], _Signer("299")])

    def test_a_destination_that_holds_itself(self) -> None:
        def key(table: str) -> str:
            made = _Table(table)
            setattr(made, "again", made.health_check)
            return _group_key(made)

        assert key("a") == key("a") != key("b")

    async def test_a_destination_all_records_share_is_looked_into_once(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Its config, with the whole job in it, was gone through for every record: minutes."""
        looked: List[Any] = []

        def key(made: Any, named: Any) -> str:
            looked.append(made)
            return _group_key(made, named)

        monkeypatch.setattr("reflowfy.destinations.record._group_key", key)
        records = [{"id": i} for i in range(500)]
        whole, table = _Table("whole"), _Table("t")
        whole.config["records"] = records
        route = fan_out(whole, table, optional=[table])
        await route.route(records, {})
        assert looked == [whole, table]
        assert route._group_required == [True, False]

    async def test_a_lock_per_destination_makes_no_group_per_record(self) -> None:
        def build(record: Any, runtime_params: Any) -> Any:
            made = _Table(record["table"])
            setattr(made, "lock", asyncio.Lock())
            return made

        route = destination(per_record=True)(build)()
        await route.route([{"table": t} for t in "abab"], {})
        assert len(route._groups) == 2

    def test_a_function_that_reads_a_variable_not_set_yet(self) -> None:
        def build() -> Any:
            if len(sys.argv) < 0:
                later = 1

            def headers(record: Any) -> Any:
                return {"n": str(later)}

            return headers

        assert self._api(build())

    def test_an_attribute_of_a_custom_destination(self) -> None:
        assert _group_key(_Table("orders")) != _group_key(_Table("audit"))
        first, again = _group_key(_Table("orders")), _group_key(_Table("orders"))
        assert first == again

    def test_a_certificate(self) -> None:
        def kafka(context: ssl.SSLContext) -> str:
            made = kafka_destination("b", "t", security_protocol="SSL", ssl_context=context)
            return _group_key(made)

        one, other = ssl.create_default_context(), ssl.create_default_context()
        assert kafka(one) == kafka(one) and kafka(one) != kafka(other)

    def test_what_a_group_sets_is_not_part_of_it(self) -> None:
        joined, fresh = _Table("t"), _Table("t")
        joined.request_budget = RequestBudget(4)
        assert _group_key(joined) == _group_key(fresh)

    def test_lists_in_the_config(self) -> None:
        def key(body: Any) -> str:
            return _group_key(api_destination(url="http://x", body=body))

        assert key([{"a": [1, "b"]}]) == key([{"a": [1, "b"]}]) != key([{"a": [1, "c"]}])


def test_the_default_tls_context_is_one_per_process(monkeypatch: pytest.MonkeyPatch) -> None:
    def context() -> Any:
        return kafka_settings.connection_kwargs("b:1", "SASL_SSL", None, "u", "p")["ssl_context"]

    first = context()
    assert context() is first
    monkeypatch.setenv("SSL_CERT_DIR", "/somewhere/else")
    assert context() is not first


# ---- secrets in logs, traces and answers ------------------------------------------------------


@pytest.mark.parametrize(
    "url, shown",
    [
        ("postgresql://app:pa/ss@h/db", "postgresql://app:***@h/db"),
        ("postgresql://app:pa#ss@h/db", "postgresql://app:***@h/db"),
        ("postgresql://app:p?s@h/db?opt=a@b", "postgresql://app:***@h/db?opt=a@b"),
        ("postgresql://app:p@ss@h/db", "postgresql://app:***@h/db"),
        ("redis://:pw@h", "redis://:***@h"),
        ("https://u:p@h/x?api_key=k", "https://u:***@h/x?api_key=***"),
        # no login: nothing to hide
        ("https://h:8080/x?mail=a@b", "https://h:8080/x?mail=a@b"),
        ("http://[::1]:80/x@y", "http://[::1]:80/x@y"),
        ("postgresql://h:5432/db", "postgresql://h:5432/db"),
        ("https://h:80", "https://h:80"),
        # a password that begins with a number, or holds a quote
        ("https://elastic:9aB3xyz@es:9200", "https://elastic:***@es:9200"),
        ("https://u:1p@h/x", "https://u:***@h/x"),
        ("https://u:12@h/x", "https://u:***@h/x"),
        ('postgresql://app:p"s@h/db', "postgresql://app:***@h/db"),
    ],
)
def test_a_password_ends_at_the_at_sign(url: str, shown: str) -> None:
    assert mask_url_password(url) == shown
    assert mask_url_passwords_in_text(f'could not reach "{url}" (x)') == (
        f'could not reach "{shown}" (x)'
    )
    assert redact_config({"connection_url": url}, ("connection_url",)) == {"connection_url": shown}


def test_a_long_text_of_url_starts_is_searched_quickly() -> None:
    text = "http://a:b," * 20_000 + " x@y"
    began = perf_counter()
    assert mask_url_passwords_in_text(text) == text
    assert perf_counter() - began < 20  # it grew with the square of the length


def test_a_row_with_line_breaks_is_not_quoted_either() -> None:
    text = "null value\nDETAIL:  Failing row contains (1, a\nPW, b).\n[SQL: INSERT 1]"
    assert mask_error_text(text) == "null value\n[SQL: INSERT 1]"
    assert mask_error_text("x\nDETAIL:  Key (a)=(1\nPW) exists.\n") == "x"
    chained = "x\nDETAIL:  Failing row contains (a\n\nPW).\n\nDuring handling of"
    assert mask_error_text(chained) == "x\n\nDuring handling of"


def test_a_declared_secret_that_is_no_url_is_hidden_whole() -> None:
    assert redact_config({"t": "ab c://d"}, ("t",)) == {"t": REDACTED}


def test_an_error_does_not_quote_the_row_or_the_document() -> None:
    text = (
        "(psycopg2.errors.InvalidTextRepresentation) invalid input syntax for type json\n"
        'DETAIL:  Token "NaN" is invalid.\nCONTEXT:  JSON data, line 1: {"password": "PW1", "x"\n'
        "DETAIL:  Failing row contains (1, PW2).\nDETAIL:  Key (id)=(PW3) already exists.\nHINT:  end"
    )
    masked = mask_error_text(text) or ""
    assert "PW" not in masked and 'Token "NaN"' in masked and masked.endswith("\nHINT:  end")


@pytest.mark.parametrize("as_json", [True, False])
def test_a_log_line_does_not_carry_the_values_of_a_statement(as_json: bool) -> None:
    from reflowfy.observability.logging import ECSJSONFormatter, TextFormatter

    formatter = ECSJSONFormatter() if as_json else TextFormatter()
    try:
        raise ValueError("boom\n[SQL: SELECT 1]\n[parameters: {'p0': 'alice@example.com'}]\n(x)")
    except ValueError:
        record = logging.LogRecord("n", 40, "f", 1, "failed", (), sys.exc_info())
    line = formatter.format(record)
    assert "boom" in line and "alice" not in line


def test_the_services_engines_do_not_quote_a_statements_values() -> None:
    from reflowfy.reflow_manager.database import engine
    from reflowfy.worker.job_store import JobStore

    assert engine.hide_parameters
    assert JobStore("postgresql://u:p@localhost/x")._engine.sync_engine.hide_parameters


# ---- pipelines that cannot be imported --------------------------------------------------------


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    before = set(sys.modules)
    (tmp_path / "hunt_pipes").mkdir()
    yield tmp_path / "hunt_pipes"
    for name in set(sys.modules) - before:
        if name.startswith("hunt_pipes"):
            del sys.modules[name]


def test_a_script_that_exits_is_a_file_that_failed(project: Path) -> None:
    (project / "bad.py").write_text("import sys\nsys.exit('missing X')\n")
    (project / "good.py").write_text("")

    assert pipeline_discovery._scan_directory("hunt_pipes", "pipeline") == 1
    ((where, why),) = pipeline_discovery.load_failures().items()
    assert where.endswith("bad.py") and why.startswith("SystemExit: missing X")


@pytest.mark.parametrize(
    "code, why",
    [
        ("import not_installed_lib", "ModuleNotFoundError: No module named 'not_installed_lib'"),
        ("raise RuntimeError('no config')", "RuntimeError: no config"),
    ],
)
def test_a_broken_package_is_not_a_missing_one(project: Path, code: str, why: str) -> None:
    (project / "__init__.py").write_text(code + "\n")
    (project / "good.py").write_text("")

    assert pipeline_discovery._scan_directory("hunt_pipes", "pipeline") == 0
    ((where, reason),) = pipeline_discovery.load_failures().items()
    assert where == str(project / "__init__.py") and why in reason


def test_a_folder_the_project_does_not_have_is_no_failure(project: Path) -> None:
    assert pipeline_discovery._scan_directory("hunt_no_such.sources", "source") == 0
    assert pipeline_discovery.load_failures() == {}


# ---- fixtures give a step the real values -----------------------------------------------------


class _Rows(BaseSource):
    """What a database driver gives: numbers and dates, not their text."""

    row = {
        "price": Decimal("19.99"),
        "at": datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc),
        "day": date(2026, 1, 2),
        "clock": time(3, 4),
        "took": timedelta(days=1, microseconds=5),
        "id": UUID(int=7),
        "raw": b"\x00\xff",
        "n": [1, None, 2.5, True],
    }

    def fetch(self, runtime_params: Any, limit: Any = None) -> Any:
        return iter([dict(self.row)]) if self.config.get("lazy") else [dict(self.row)]

    def health_check(self) -> bool:
        return True


@pytest.mark.parametrize("lazy", [False, True])
def test_a_recorded_lookup_is_replayed_as_it_was(lazy: bool) -> None:
    recorded = Session("record")
    recorded.in_job = True
    with activate(recorded):
        first = _Rows({"lazy": lazy}).fetch({})
    assert first == [_Rows.row]

    calls = json.loads(json.dumps(recorded.recorded_source_calls))
    replay = Session("replay", source_calls=calls, strict_sources=True)
    replay.in_job = True
    with activate(replay):
        assert _Rows({"lazy": lazy}).fetch({}) == first


def test_a_value_a_fixture_cannot_hold_is_refused() -> None:
    assert from_stored(to_stored(memoryview(b"a"), "S")) == b"a"
    with pytest.raises(FixtureError, match="S, read by a step, gives a _Range"):
        to_stored([{"r": _Range()}], "S")


# ---- an old database --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "columns, dropped", [(["pipeline_name"], True), (["schedule_name"], False)]
)
def test_an_old_schedules_table_is_made_again(
    monkeypatch: pytest.MonkeyPatch, columns: List[str], dropped: bool
) -> None:
    from contextlib import nullcontext

    import sqlalchemy

    from reflowfy.reflow_manager import database

    ran: List[str] = []
    conn = SimpleNamespace(execute=lambda statement: ran.append(str(statement)))
    monkeypatch.setattr(database, "engine", SimpleNamespace(begin=lambda: nullcontext(conn)))
    tables = SimpleNamespace(
        has_table=lambda name: True, get_columns=lambda name: [{"name": c} for c in columns]
    )
    monkeypatch.setattr(sqlalchemy, "inspect", lambda engine: tables)
    database._drop_old_schedules()
    assert ("DROP TABLE pipeline_schedules" in ran) is dropped
    tables.has_table = lambda name: False
    ran.clear()
    database._drop_old_schedules()
    assert ran == []


# ---- Elasticsearch: `now`, and what range windows take ----------------------------------------

NOW = "2026-01-02T03:04:05.000Z"


@pytest.mark.parametrize(
    "spec, fixed",
    [
        ({"gte": "now-1d/d"}, {"gte": f"{NOW}||-1d/d", "format": elastic._DATE_FORMAT}),
        (
            {"gte": "2026-01-01", "lt": "now"},
            {"gte": "2026-01-01", "lt": NOW, "format": elastic._DATE_FORMAT},
        ),
        (
            {"lt": "now", "format": "yyyy"},
            {"lt": NOW, "format": f"yyyy||{elastic._DATE_FORMAT}"},
        ),
        ({"gte": "nowhere"}, {"gte": "nowhere"}),
        ({"gte": 5}, {"gte": 5}),
        ({"gte": None, "lt": "now"}, {"gte": None, "lt": NOW, "format": elastic._DATE_FORMAT}),
    ],
)
def test_now_is_the_time_of_the_plan(spec: Dict[str, Any], fixed: Dict[str, Any]) -> None:
    query = {"bool": {"filter": [{"range": {"at": spec}}, {"term": {"a": "now"}}]}}
    want = {"bool": {"filter": [{"range": {"at": fixed}}, {"term": {"a": "now"}}]}}
    assert elastic._fixed_now(query, NOW) == want


@pytest.mark.parametrize("bound", ["02/01/2026", 1700000000])  # epoch_second, say
def test_a_bound_in_the_mappings_own_format_stays_in_it(bound: Any) -> None:
    query = {"range": {"at": {"gte": bound, "lt": "now", "boost": 2}}}
    assert elastic._fixed_now(query, NOW) == {
        "bool": {
            "must": [
                {"range": {"at": {"boost": 2, "lt": NOW, "format": elastic._DATE_FORMAT}}},
                {"range": {"at": {"boost": 2, "gte": bound}}},
            ]
        }
    }


def test_now_in_a_query_string_is_warned_about(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=elastic.logger.name)
    text = {"bool": {"must": [{"query_string": {"query": "at:[now-1d TO now]"}}]}}
    elastic._with_fixed_now({"base_query": {"query": text}})
    assert [getattr(r, "event", "") for r in caplog.records] == ["elastic_now_in_query_string"]


@pytest.mark.parametrize(
    "edges, types, fitted",
    [
        ([0, 1], {"boolean"}, [False, True]),
        ([1.5], {"double"}, [1.5]),
        ([2.0**63], {"long"}, [2**63 - 1]),
        ([-1e30], {"long"}, [-(2**63)]),
        ([10], {"integer", "long"}, [10]),
        ([-(2**31), 2**31 - 1], {"integer", "long"}, [-(2**31), 2**31 - 1]),
    ],
)
def test_edges_a_range_query_takes(edges: List[Any], types: Any, fitted: List[Any]) -> None:
    assert elastic._fitting_edges(edges, frozenset(types), "k") == fitted


def test_an_edge_that_fits_one_index_only_is_refused() -> None:
    for edge in (2**40, 2**31, -(2**31) - 1):
        with pytest.raises(SourceError, match="mapped as integer and long"):
            elastic._fitting_edges([edge], frozenset({"integer", "long"}), "k")


@pytest.mark.parametrize(
    "sort", ["v", {"v": "desc"}, [{"v": {"order": "desc", "missing": "_first"}}]]
)
def test_a_sort_option_is_added_to_the_first_key(sort: Any) -> None:
    base_query = {"sort": sort}
    key = elastic._first_sort_key(base_query)._replace(order="desc").with_options(format="f")
    changed = key.sorting({"base_query": base_query})
    first = changed["base_query"]["sort"][0]["v"]
    assert first["order"] == "desc" and first["format"] == "f"


def test_a_literal_edge_stays_data() -> None:
    assert parameter_resolver.resolve(literal("{{ x }}"), {}) == "{{ x }}"


def test_a_disconnected_s3_source_makes_a_new_client(monkeypatch: pytest.MonkeyPatch) -> None:
    from reflowfy.sources import s3

    made: List[object] = []

    def client(name: str, **settings: Any) -> object:
        made.append(object())
        return made[-1]

    monkeypatch.setattr(s3.boto3, "client", client)
    source = s3.S3Source(bucket="b")
    first = source._get_client()
    assert source._get_client() is first
    source.disconnect()
    assert source._get_client() is made[1] is not first


def test_a_time_from_now_is_the_databases() -> None:
    from sqlalchemy import create_engine, select
    from sqlalchemy.dialects import postgresql

    from reflowfy.store.db_clock import utc_in, utc_now

    on_postgres = str(select(utc_in(30)).compile(dialect=postgresql.dialect()))
    assert "statement_timestamp() + make_interval(secs => " in on_postgres
    with create_engine("sqlite://").connect() as db:
        now, later, before = db.execute(select(utc_now(), utc_in(30), utc_in(-30))).one()
    assert 29 < (later - now).total_seconds() < 31
    assert 29 < (now - before).total_seconds() < 31


class _AheadByAnHour(datetime):
    @classmethod
    def now(cls, tz: Any = None) -> Any:
        return datetime.now(tz) + timedelta(hours=1)


def test_a_manager_whose_clock_is_ahead_takes_no_running_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Judged by the manager's clock, a job whose worker had just beaten was started again."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from reflowfy.reflow_manager import job_manager
    from reflowfy.store.models import Base, Execution, Job

    monkeypatch.setattr(job_manager, "datetime", _AheadByAnHour)
    made = create_engine("sqlite://")
    Base.metadata.create_all(made)
    beat = datetime.now(timezone.utc).replace(tzinfo=None)
    with Session(made) as db:
        db.add(Execution(execution_id="e", pipeline_name="p", state="running"))
        for job_id, updated_at in (("alive", beat), ("lost", beat - timedelta(minutes=10))):
            db.add(
                Job(
                    job_id=job_id,
                    execution_id="e",
                    batch_number=1,
                    state="running",
                    attempts=1,
                    job_payload={},
                    updated_at=updated_at,
                )
            )
        db.commit()
        counts = job_manager.JobManager(db).reclaim_expired_leases("e", 300, 3600, 3)
        assert counts["requeued_running"] == 1
        states = {job.job_id: job.state for job in db.query(Job)}
    assert states == {"alive": "running", "lost": "pending"}
