"""Reads that used to lose records, hang or ignore a setting, without an error saying so."""

import json
from types import SimpleNamespace
from typing import Any, Dict, Iterator, List, Optional

import httpx
import pytest
from botocore.exceptions import EndpointConnectionError, ResponseStreamingError
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from reflowfy import elastic_source, id_based_api_source, sql_source
from reflowfy.core.exceptions import SourceError
from reflowfy.core.secrets import secret
from reflowfy.execution.job_runner import plan_slices
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.sources import elastic, sql
from reflowfy.sources.elastic import ElasticSource
from reflowfy.sources.s3 import S3Source, s3_source
from reflowfy.sources.step_fetch import job_fetches

FAILED: Dict[str, Any] = {
    "total": 5,
    "failed": 1,
    "failures": [{"reason": {"type": "node_gone", "reason": "left"}}],
}
OK = {"total": 5, "successful": 5, "skipped": 4, "failed": 0}


class LiveIndex:
    """An Elasticsearch index that changes: ``on_open`` runs just before a PIT is opened."""

    def __init__(self, keys: List[Any]):
        self.keys = keys
        self.pits: Dict[str, List[Any]] = {}
        self.closed: List[str] = []
        self.shards: Dict[str, Any] = OK
        self.timed_out = False
        self.on_open: Any = lambda: None
        self.scan_error: Optional[Exception] = None

    def count(self, index: str, body: Any = None) -> Dict[str, Any]:
        return {"count": len(self.keys), "_shards": self.shards}

    def open_point_in_time(self, index: str, keep_alive: str) -> Dict[str, Any]:
        self.on_open()
        pit = f"pit{len(self.pits)}"
        self.pits[pit] = list(self.keys)
        return {"id": pit}

    def close_point_in_time(self, id: str) -> None:
        self.closed.append(id)

    def search(self, *, body: Any, allow_partial_search_results: bool, **sent: Any) -> Any:
        assert allow_partial_search_results is False
        assert "pit" not in body or "index" not in sent  # Elasticsearch refuses both
        keys = sorted(self.pits[body["pit"]["id"]] if "pit" in body else self.keys)
        page: Dict[str, Any] = {"_shards": self.shards, "timed_out": self.timed_out}
        if "aggs" in body:
            composite = body["aggs"]["by"]["composite"]
            after = composite.get("after", {}).get("k")
            keys = [k for k in keys if after is None or k > after][: composite["size"]]
            agg: Dict[str, Any] = {"buckets": [{"key": {"k": k}} for k in keys]}
            if keys:
                agg["after_key"] = {"k": keys[-1]}
            return {**page, "aggregations": {"by": agg}}
        if not body.get("track_total_hits") and self.scan_error:
            raise self.scan_error
        total = {"value": len(keys)}
        if "slice" in body:
            keys = keys[body["slice"]["id"] :: body["slice"]["max"]]
        if body.get("search_after"):
            keys = [k for k in keys if k > body["search_after"][0]]
        hits = [{"_source": {"k": k}, "sort": [k]} for k in keys[: sent["size"]]]
        return {**page, "_scroll_id": "s", "hits": {"total": total, "hits": hits}}

    def scroll(self, scroll_id: str, scroll: str) -> Any:
        return {"_scroll_id": "s", "_shards": FAILED, "hits": {"hits": []}}


@pytest.fixture
def index(monkeypatch: pytest.MonkeyPatch) -> LiveIndex:
    live = LiveIndex([f"k{i:02d}" for i in range(10)])
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: live)
    return live


COMPOSITE = {"aggs": {"by": {"composite": {"sources": [{"k": {"terms": {"field": "k"}}}]}}}}


def source(query: Any = None, **options: Any) -> ElasticSource:
    return elastic_source("http://es", "i", query or {"sort": [{"k": "asc"}]}, size=4, **options)


def read(jobs: List[ElasticSource]) -> List[Any]:
    rows = [r["data"] for job in jobs for r in job.fetch({})]
    return [r["key"]["k"] if "key" in r else r["k"] for r in rows]


# -- Elasticsearch: partial results are an error ------------------------------------------


@pytest.mark.parametrize(
    "page, why",
    [
        ({"_shards": FAILED}, r"1 of 5 shards failed \(node_gone: left\)"),
        ({"_shards": {"total": 2, "failed": 2}}, "2 of 2 shards failed$"),
        ({"_shards": OK, "timed_out": True}, "it timed out"),
    ],
)
def test_an_answer_missing_documents_is_an_error(page: Any, why: str) -> None:
    with pytest.raises(SourceError, match=f"Incomplete results: {why}"):
        elastic._complete(page)


def test_skipped_shards_are_not_missing_documents() -> None:
    page = {"_shards": OK, "timed_out": False}
    assert elastic._complete(page) is page


def test_a_count_a_search_and_a_scroll_page_are_checked(index: LiveIndex) -> None:
    with pytest.raises(SourceError, match="Incomplete"):
        source().fetch({})  # the first page is whole, the scroll's next is not
    index.shards = FAILED
    with pytest.raises(SourceError, match="Incomplete"):
        list(source().split({}))
    with pytest.raises(SourceError, match="Incomplete"):
        source().fetch({})


# -- Elasticsearch: jobs planned and read on one point in time ------------------------------


def test_documents_indexed_before_the_pit_opens_move_nothing_out(index: LiveIndex) -> None:
    index.on_open = lambda: index.keys.extend(["a1", "a2", "a3"])  # sorted before the others

    jobs = list(source(docs_per_job=2).split({}))

    assert sorted(read(jobs)) == sorted(index.keys)
    assert index.closed == []  # its jobs read it


@pytest.mark.parametrize("left, jobs", [(0, 0), (2, 1)])
def test_a_pit_that_turns_out_too_small_to_share_is_closed(
    index: LiveIndex, left: int, jobs: int
) -> None:
    index.on_open = lambda: index.keys.__delitem__(slice(left, None))
    planned = source(docs_per_job=2)

    assert list(planned.split({})) == [planned] * jobs
    assert index.closed == ["pit0"]


@pytest.mark.parametrize("docs_per_job", [None, 100])
def test_one_job_opens_no_pit(index: LiveIndex, docs_per_job: Optional[int]) -> None:
    planned = source(docs_per_job=docs_per_job)
    assert list(planned.split({})) == [planned]
    assert index.pits == {}


def test_slices_share_a_pit(index: LiveIndex) -> None:
    jobs = list(source(num_slices=3).split({}))
    assert [job.config["pit_id"] for job in jobs] == ["pit0"] * 3
    assert sorted(read(jobs)) == index.keys and index.closed == []


def test_a_plan_that_fails_closes_its_pit(index: LiveIndex) -> None:
    index.scan_error = SourceError("elasticsearch", "gone", None)
    with pytest.raises(SourceError, match="gone"):
        list(source(docs_per_job=2).split({}))
    assert index.closed == ["pit0"]


def test_a_bucket_that_appears_mid_run_pushes_none_out(index: LiveIndex) -> None:
    before = list(index.keys)
    jobs = list(source(COMPOSITE, docs_per_job=5).split({}))
    index.keys.append("k03x")

    assert len(jobs) == 2 and read(jobs) == before
    assert index.closed == []


def test_a_composite_of_one_page_needs_no_pit(index: LiveIndex) -> None:
    planned = source(COMPOSITE, docs_per_job=50)
    assert list(planned.split({})) == [planned]
    assert index.closed == ["pit0"]
    assert read([planned]) == index.keys


# -- settings reach the client, on the workers too -----------------------------------------


def over_the_wire(planned: Any) -> Any:
    return SourceFactory.from_descriptor(json.loads(json.dumps(SourceFactory.serialize(planned))))


def test_elasticsearch_client_settings_reach_every_job(
    index: LiveIndex, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("UT_ES_KEY", "k3y")
    parent = source(docs_per_job=5, request_timeout=60, api_key=("id", secret("UT_ES_KEY")))
    wires = [json.dumps(SourceFactory.serialize(p.source)) for p in plan_slices(parent, {})]
    assert len(wires) == 2 and "k3y" not in "".join(wires)
    made: List[Dict[str, Any]] = []
    monkeypatch.undo()
    monkeypatch.setenv("UT_ES_KEY", "k3y")
    monkeypatch.setattr(elastic, "Elasticsearch", lambda **sent: made.append(sent))

    for wire in wires:
        SourceFactory.from_descriptor(json.loads(wire))._get_client()

    assert [(m["request_timeout"], m["api_key"]) for m in made] == [(60, ("id", "k3y"))] * 2


def test_a_setting_of_the_users_wins_over_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    made: List[Dict[str, Any]] = []

    def client(**sent: Any) -> Any:
        made.append(sent)
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(elastic, "Elasticsearch", client)
    given = {"ssl_show_warn": True, "connections_per_node": 3}
    with job_fetches():
        elastic_source("https://es", "i", {}, verify_certs=False, **given)._get_client()
        elastic_source("https://es", "i", {}, verify_certs=False)._get_client()
    assert [(m["ssl_show_warn"], m["connections_per_node"]) for m in made] == [
        (True, 3),
        (False, elastic.MAX_THREADS),
    ]


@pytest.mark.parametrize("name", ["request_timout", "basic_auth", "hosts"])
def test_an_unknown_elasticsearch_setting_is_refused(name: str) -> None:
    with pytest.raises(TypeError, match=f"elastic_source: unknown setting {name}"):
        elastic_source("http://es", "i", {}, **{name: "x"})


def test_an_unknown_s3_setting_is_refused() -> None:
    with pytest.raises(TypeError, match="s3_source: unknown setting session_token.*aws_session"):
        s3_source("b", session_token="t")


def test_s3_client_settings_reach_the_client() -> None:
    given = {"aws_access_key_id": "a", "aws_secret_access_key": "s", "aws_session_token": "TOK"}
    built = over_the_wire(s3_source("b", verify=False, **given))
    client = built._get_client()
    assert client._request_signer._credentials.token == "TOK"
    assert built.config["verify"] is False


def test_credentials_among_the_settings_are_hidden() -> None:
    es = elastic_source(
        "http://es", "i", {}, bearer_auth="HIDE1", headers={"X-Key": "HIDE2"}, api_key="HIDE3"
    )
    s3 = s3_source("b", aws_session_token="HIDE4")
    shown = repr(es) + repr(s3) + str(SourceFactory.redact(SourceFactory.serialize(es)))
    assert "HIDE" not in shown


# -- S3: a body cut short ------------------------------------------------------------------


class CutBody:
    def read(self) -> bytes:
        raise ResponseStreamingError(error="IncompleteRead")


def test_an_s3_body_cut_short_is_a_source_error(monkeypatch: pytest.MonkeyPatch) -> None:
    planned = S3Source.from_config({"bucket": "b", "keys": ["a.json"]})
    client = SimpleNamespace(get_object=lambda **_: {"Body": CutBody()})
    monkeypatch.setattr(planned, "_get_client", lambda: client)
    with pytest.raises(SourceError, match="Failed to read object a.json"):
        planned.fetch({})


def test_an_s3_listing_that_cannot_connect_is_a_source_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def paginate(**_: Any) -> Iterator[Any]:
        raise EndpointConnectionError(endpoint_url="http://s3")

    client = SimpleNamespace(get_paginator=lambda _: SimpleNamespace(paginate=paginate))
    planned = s3_source("b")
    monkeypatch.setattr(planned, "_get_client", lambda: client)
    with pytest.raises(SourceError, match="Failed to fetch data"):
        planned.fetch({})


# -- SQL: connections ----------------------------------------------------------------------


KEEPALIVES = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}


@pytest.mark.parametrize(
    "url, given, expected",
    [
        ("postgresql://h/d", {}, {"connect_timeout": 10, **KEEPALIVES}),
        ("postgresql+psycopg://h/d", {}, {"connect_timeout": 10, **KEEPALIVES}),
        (
            "postgresql://h/d?connect_timeout=3&keepalives=0",
            {"keepalives_idle": 5, "sslmode": "require"},
            {
                "keepalives_idle": 5,
                "keepalives_interval": 10,
                "keepalives_count": 3,
                "sslmode": "require",
            },
        ),
        ("mysql+pymysql://h/d", {}, {"connect_timeout": 10}),
        ("mysql+mysqldb://h/d", {"connect_timeout": 2}, {"connect_timeout": 2}),
        ("sqlite:///x.db", {}, {}),
    ],
)
def test_connection_defaults_fill_in_what_the_user_left_out(
    url: str, given: Dict[str, Any], expected: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("PGCONNECT_TIMEOUT", raising=False)
    assert sql._connect_args(make_url(url), given) == expected


def test_libpqs_own_connect_timeout_variable_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "4")
    assert sql._connect_args(make_url("postgresql://h/d"), {}) == KEEPALIVES
    assert sql._connect_args(make_url("mysql+pymysql://h/d"), {}) == {"connect_timeout": 10}


def test_the_engine_is_built_with_them(monkeypatch: pytest.MonkeyPatch) -> None:
    made: List[Any] = []
    monkeypatch.setattr(sql, "create_engine", lambda url, **sent: made.append(sent))
    built = sql_source("postgresql://h/d", "SELECT 1", connect_args={"connect_timeout": 7})
    built._get_engine()
    assert made[0]["connect_args"] == {"connect_timeout": 7, **KEEPALIVES}
    assert built.config["connect_args"] == {"connect_timeout": 7}  # the job message as given


def _numbers(url: str, ids: str) -> None:
    engine = create_engine(url)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id)")
        conn.exec_driver_sql(f"INSERT INTO t VALUES {ids}")
    engine.dispose()


@pytest.mark.parametrize("stop_early", [False, True])
def test_planning_leaves_no_connection_open(tmp_path: Any, stop_early: bool) -> None:
    url = f"sqlite:///{tmp_path}/t.db"
    _numbers(url, "(1), (2), (3)")
    planned = sql_source(url, "SELECT id FROM t", id_column="id", batch_size=1)
    plan = planned.split({})
    next(plan)
    assert planned._engine is not None and planned._engine.pool.checkedin() == 1  # type: ignore[attr-defined]
    if stop_early:  # a run cancelled while it is planned
        plan.close()  # type: ignore[attr-defined]
    else:
        assert len(list(plan)) == 2
    assert planned._engine.pool.checkedin() == 0  # type: ignore[attr-defined]


def test_a_database_in_memory_survives_planning() -> None:
    planned = sql_source("sqlite://", "SELECT id FROM t")
    with planned._get_engine().begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id)")
        conn.exec_driver_sql("INSERT INTO t VALUES (7)")
    [job] = planned.split({})
    assert job.fetch({}) == [{"data": {"id": 7}}]


# -- SQL: ids that are not whole numbers ---------------------------------------------------


@pytest.mark.parametrize(
    "ids", ["(-2.5), (-1.5), (0.5), (1.5)", "(-900000.5), (-3), (0.25), (900000.75)"]
)
def test_fractional_ids_are_all_read(tmp_path: Any, ids: str) -> None:
    url = f"sqlite:///{tmp_path}/t.db"
    _numbers(url, ids)
    planned = sql_source(url, "SELECT id FROM t", id_column="id", batch_size=1)
    got = [r["data"]["id"] for job in planned.split({}) for r in job.fetch({})]
    assert got == [float(i.strip(" ()")) for i in ids.split(",")]


@pytest.mark.parametrize("ids", ["('1'), ('2'), ('10')", "(1), ('x')", "(1), (9e999)"])
def test_ids_that_cannot_be_ranged_are_refused(tmp_path: Any, ids: str) -> None:
    url = f"sqlite:///{tmp_path}/t.db"
    _numbers(url, ids)
    planned = sql_source(url, "SELECT id FROM t", id_column="id", batch_size=1)
    with pytest.raises(ValueError, match="'id' must hold integers.*Cast it to a number"):
        list(planned.split({}))


# -- API: an id is one piece of the URL ----------------------------------------------------


@pytest.mark.parametrize(
    "template, id_value, asked",
    [
        ("/items/{id}", "A1#red", "/items/A1%23red"),
        ("/items/{id}", "A1?size=2", "/items/A1%3Fsize%3D2"),
        ("/items/{id}", "100%25", "/items/100%2525"),
        ("/items/{id}", "../users/B9", "/items/..%2Fusers%2FB9"),
        ("/items/{id}", "..", "/items/%2E%2E"),
        ("/items/{id}", "a b", "/items/a%20b"),
        ("/items?sku={id}", "a&b=1+1", "/items?sku=a%26b%3D1%2B1"),
        ("/items/{id}/v/{id:05d}", 7, "/items/7/v/00007"),
    ],
)
def test_an_id_is_encoded_for_the_url_and_only_there(
    template: str, id_value: Any, asked: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: List[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"ok": True})

    planned = id_based_api_source(
        "http://api", template, ids=[id_value], method="POST", body={"id": "{id}"}
    )
    client = httpx.Client(base_url="http://api", transport=httpx.MockTransport(answer))
    monkeypatch.setattr(planned, "_get_client", lambda: client)

    planned.fetch({})

    assert seen[0].url.raw_path.decode() == asked
    assert json.loads(seen[0].content) == {"id": str(id_value)}
