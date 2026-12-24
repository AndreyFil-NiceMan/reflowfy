"""Archaeologist: finding a push pipeline's records in Elasticsearch
(``reflow_manager/archaeologist.py``, ``ElasticSource.find_ids``), and running them."""

import logging
import sys
import types
from typing import Any, Dict, Iterator, List, Optional

import pytest
from elastic_transport import ApiResponseMeta, ConnectionError, HttpHeaders, NodeConfig
from elasticsearch import ApiError
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from typing_extensions import NotRequired, Required

import reflowfy.reflow_manager.app as app_module
import reflowfy.reflow_manager.start as start_module
import reflowfy.sources.elastic as elastic_module
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.exceptions import SourceError
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.reflow_manager import archaeologist
from reflowfy.reflow_manager.database import get_db
from reflowfy.sources.base import BaseSource
from reflowfy.sources.elastic import ElasticSource, FoundIds, elastic_source
from reflowfy.store.models import Base, Execution


def api_error(status: int, body: Any) -> ApiError:
    meta = ApiResponseMeta(status, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "es", 9200))
    return ApiError("refused", meta, body)


class FakeElasticsearch:
    """An index: ``rows`` are each document's ``fields``, None for one without the field."""

    def __init__(self, rows: List[Any], error: Optional[Exception] = None) -> None:
        self.rows = rows
        self.error = error
        self.searches: List[Dict[str, Any]] = []
        self.options_given: List[Dict[str, Any]] = []
        self.opened: List[str] = []
        self.closed: List[str] = []

    def options(self, **given: Any) -> "FakeElasticsearch":
        self.options_given.append(given)
        return self

    def open_point_in_time(self, index: str, keep_alive: str) -> Dict[str, Any]:
        self.opened.append(index)
        return {"id": f"pit-{len(self.opened)}"}

    def close_point_in_time(self, id: str) -> None:
        self.closed.append(id)

    def search(self, body: Dict[str, Any], size: int, **_: Any) -> Dict[str, Any]:
        self.searches.append(body)
        if self.error:
            raise self.error
        start = body.get("search_after", [0])[0]
        hits = [
            {"_id": f"doc-{i}", "sort": [i + 1], **({"fields": row} if row else {})}
            for i, row in enumerate(self.rows)
        ][start : start + size]
        return {"hits": {"total": {"value": len(self.rows)}, "hits": hits}}


def source_over(es: Any) -> ElasticSource:
    source = elastic_source(url="http://es:9200", index="i", base_query={})
    source._client = es
    return source


def find(es: FakeElasticsearch, field: str = "id", **given: Any) -> FoundIds:
    given = {"query": {"match_all": {}}, "max_documents": 1000, "timeout": 5.0, **given}
    return source_over(es).find_ids("orders-*", field, given.pop("query"), **given)


class TestFindIds:
    def test_every_page_is_read_and_each_id_is_kept_once(self, monkeypatch):
        monkeypatch.setattr(elastic_module, "FIND_IDS_PAGE", 2)
        es = FakeElasticsearch([{"id": ["a"]}, {"id": ["b"]}, None, {"id": ["a"]}, {"id": ["c"]}])

        found = find(es)

        assert found.ids == ["a", "b", "c"]
        assert (found.documents, found.repeated, found.without_id) == (5, 1, 1)
        assert [s.get("search_after") for s in es.searches] == [None, [2], [4]]
        # All on one point in time, left open for the run.
        assert es.opened == ["orders-*"] and es.closed == []
        assert {s["pit"]["id"] for s in es.searches} == {found.pit_id}

    def test_a_list_and_a_nested_field_give_each_of_their_values(self):
        es = FakeElasticsearch([{"id": [1, 2]}, {"items": [{"id": [3]}, {"id": [None, 1]}]}])
        found = find(es)
        assert found.ids == [1, 2, 3] and found.repeated == 1 and found.without_id == 0

    def test_equal_values_of_two_types_are_two_ids(self):
        assert find(FakeElasticsearch([{"id": [1]}, {"id": [True]}, {"id": ["1"]}])).ids == [
            1,
            True,
            "1",
        ]

    def test_the_documents_own_id(self):
        es = FakeElasticsearch([None, None])
        assert find(es, "_id").ids == ["doc-0", "doc-1"]
        assert "fields" not in es.searches[0]

    def test_the_same_search_is_read_again_on_its_point_in_time(self):
        """``now`` is fixed once, so a run half an hour later finds what was approved."""
        es = FakeElasticsearch([{"id": ["a"]}])
        found = find(es, query={"range": {"at": {"gte": "now-1d"}}})
        assert found.query["range"]["at"]["gte"].endswith("||-1d")

        again = find(es, query=found.query, pit_id=found.pit_id)

        assert again == found and len(es.opened) == 1

    def test_what_is_typed_is_never_a_template(self):
        es = FakeElasticsearch([])
        find(es, query={"term": {"name": "{{ 6*7 }}"}})
        assert es.searches[0]["query"] == {"term": {"name": "{{ 6*7 }}"}}

    def test_too_many_documents_are_refused_and_the_search_is_closed(self):
        es = FakeElasticsearch([{"id": ["a"]}] * 3)
        with pytest.raises(SourceError, match="3 documents match; at most 2"):
            find(es, max_documents=2)
        assert es.closed == ["pit-1"]

    def test_a_loaded_search_stays_open_when_reading_it_again_fails(self):
        es = FakeElasticsearch([], error=ConnectionError("down"))
        with pytest.raises(ConnectionError):
            find(es, pit_id="pit-7")
        assert es.closed == []

    def test_no_request_outlives_the_time_given(self):
        es = FakeElasticsearch([])
        find(es, timeout=5.0)
        assert all(
            0 < o["request_timeout"] <= 5 and o["max_retries"] == 0 for o in es.options_given
        )
        with pytest.raises(SourceError, match="Not done after 0 seconds"):
            find(es, timeout=0.0)

    def test_only_a_range_has_its_now_fixed(self):
        """Why a run compares the IDs: the rest means another time when it is read again."""
        query = {"query_string": {"query": "title:now"}}
        assert find(FakeElasticsearch([{"id": ["a"]}]), query=query).query == query

    def test_closing_a_search_waits_two_seconds_at_most(self):
        """A run is started by then: a longer wait would be told as a failure."""
        es = FakeElasticsearch([])
        source_over(es).close_pit("pit-1")
        assert es.options_given == [{"request_timeout": 2.0, "max_retries": 0}]
        assert es.closed == ["pit-1"]

    def test_an_address_the_client_refuses_is_no_connection(self):
        source = elastic_source(url="http://es", index="i", base_query={})
        with pytest.raises(ValueError, match="port"):
            source.connection_only({})

    def test_connection_only_keeps_the_login_and_fills_its_templates(self):
        source = elastic_source(
            url="http://{{ env }}:9200",
            index="logs-{{ day }}",
            base_query={"query": {"term": {"x": "{{ day }}"}}},
            auth=("u", "p"),
            request_timeout=7,
        )
        only = source.connection_only({"env": "prod"})
        settings = only.connection_settings(only.config)
        assert settings["hosts"] == ["http://prod:9200"]
        assert settings["basic_auth"] == ("u", "p") and settings["request_timeout"] == 7
        with pytest.raises(ValueError, match="env"):
            source.connection_only({})


class _PullParams(RuntimeParams, total=False):
    cluster: NotRequired[str]


class _ArchPull(AbstractPipeline[_PullParams]):
    name = "arch_pull"

    def define_source(self, runtime_params: Any) -> BaseSource:
        return elastic_source(url="http://u:pw@es-pull:9200", index="pulled", base_query={})

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("dispatch is stubbed out")


class _ArchNeedsRun(_ArchPull):
    name = "arch_needs_run"

    def define_source(self, runtime_params: Any) -> BaseSource:
        url = f"http://{runtime_params['cluster']}:9200"
        return elastic_source(url=url, index="x", base_query={})


class _PushParams(RuntimeParams, total=False):
    tag: Required[str]


class _ArchPush(PushPipeline[_PushParams]):
    name = "arch_push"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise AssertionError("dispatch is stubbed out")


@pytest.fixture(autouse=True)
def fresh_sources() -> Iterator[None]:
    archaeologist._known.clear()
    archaeologist._left_out.clear()
    yield
    archaeologist._known.clear()
    archaeologist._left_out.clear()


def _module(monkeypatch: pytest.MonkeyPatch, name: str, code: str) -> None:
    module = types.ModuleType(name)
    exec("from reflowfy import *\n" + code, module.__dict__)
    monkeypatch.setitem(sys.modules, name, module)


ES = "elastic_source(url='http://es:9200', index='orders-*', base_query={})"


class TestSearchableSources:
    def test_functions_objects_and_pipelines_that_read_elasticsearch(self, monkeypatch):
        _module(
            monkeypatch,
            "sources.shop",
            f"""
def orders(**overrides) -> BaseSource: return {ES}
def base() -> BaseSource: return orders()
archive = {ES}
_private = {ES}
def by_tenant(tenant) -> BaseSource: return {ES}
def numbers() -> BaseSource: return mock_source(data=[])
called = []
def wipe(): called.append(elastic_source)
def other(): called.append('it has nothing to do with a source')
def broken() -> BaseSource: raise KeyError('ES_URL')
async def later() -> BaseSource: return {ES}
""",
        )
        _module(monkeypatch, "sources.other", f"def orders() -> 'ElasticSource': return {ES}")
        _module(monkeypatch, "sources_not", f"def not_mine() -> BaseSource: return {ES}")

        found = archaeologist.searchable_sources()

        ours = {n: s.kind for n, s in found.items() if s.own_index in ("orders-*", "pulled")}
        assert {n: k for n, k in ours.items() if k == "function"} == {
            "orders": "function",
            "orders (sources.shop)": "function",
            "archive": "function",
            "base": "function",
        }
        assert ours["arch_pull"] == "pipeline"
        assert sys.modules["sources.shop"].called == []
        assert not {"arch_needs_run", "arch_push", "numbers"} & set(found)

    def test_a_source_is_asked_for_once_unless_it_failed(self, monkeypatch, caplog):
        code = f"""
calls, down = [], [True]
def orders() -> BaseSource:
    calls.append('orders')
    if down[0]: raise OSError('the secret store is down')
    return {ES}
def steady() -> BaseSource:
    calls.append('steady')
    return {ES}
def numbers() -> BaseSource:
    calls.append('numbers')
    return mock_source(data=[])
"""
        _module(monkeypatch, "sources.shop", code)
        shop = sys.modules["sources.shop"]
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
        with caplog.at_level(logging.INFO):
            assert "orders" not in archaeologist.searchable_sources()
            assert "orders" not in archaeologist.searchable_sources()
        assert [getattr(r, "source_name", "") for r in caplog.records].count("orders") == 1
        shop.down[0] = False
        assert {"orders", "steady"} <= set(archaeologist.searchable_sources())
        archaeologist.searchable_sources()
        assert sorted(shop.calls) == ["numbers", "orders", "orders", "orders", "steady"]
        # One that is known is found without asking for the others.
        archaeologist._known.pop(("orders", "function", "shop"))
        archaeologist._named("steady")
        assert shop.calls.count("orders") == 3

    def test_a_pipeline_that_needs_a_run_is_asked_once(self, monkeypatch):
        calls: List[int] = []

        def source(self: Any, runtime_params: Any) -> Any:
            calls.append(1)
            raise KeyError("cluster")

        monkeypatch.setattr(_ArchNeedsRun, "define_source", source)
        archaeologist.searchable_sources()
        archaeologist.searchable_sources()
        assert calls == [1]

    def test_a_pipeline_and_a_function_of_one_name_are_both_offered(self, monkeypatch):
        """Even one in a module called ``pipeline``."""
        for module in ("sources.other", "sources.pipeline"):
            _module(monkeypatch, module, f"def arch_pull() -> BaseSource: return {ES}")
        found = archaeologist.searchable_sources()
        assert found["arch_pull"].kind == "function"
        assert found["arch_pull (sources.pipeline)"].kind == "function"
        assert found["arch_pull (pipeline)"].kind == "pipeline"

    def test_a_pipeline_that_cannot_be_described_leaves_the_others(self, monkeypatch):
        def broken(self: Any) -> Any:
            raise KeyError("DB_URL")

        monkeypatch.setattr(_ArchNeedsRun, "describe_params", broken)
        assert "arch_pull" in archaeologist.searchable_sources()

    def test_a_source_left_out_is_logged_with_its_reason(self, monkeypatch, caplog):
        _module(
            monkeypatch,
            "sources.shop",
            f"def plain(): return {ES}\ndef made(): return ElasticSource(**{{}})",
        )
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
        with caplog.at_level(logging.INFO):
            archaeologist.searchable_sources()
        left = [
            r for r in caplog.records if getattr(r, "event", "") == "archaeologist_source_left_out"
        ]
        said = {r.source_name: r.error_type for r in left}
        assert said["arch_needs_run"] == "KeyError" and said["plain"] == "NotAnnotated"
        assert said["made"] == "NotAnnotated"


@pytest.fixture
def es() -> FakeElasticsearch:
    return FakeElasticsearch([{"order_id": ["a"]}, {"order_id": [7]}, {"order_id": ["a"]}, None])


@pytest.fixture
def factory(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path}/arch.db", connect_args={"check_same_thread": False}
    )
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


@pytest.fixture
def dispatched(monkeypatch) -> List[Dict[str, Any]]:
    calls: List[Dict[str, Any]] = []
    monkeypatch.setattr(start_module, "on_thread_of_its_own", lambda _id, target: target())
    monkeypatch.setattr(app_module, "_dispatch_pipeline_jobs", lambda **kw: calls.append(kw))
    return calls


@pytest.fixture
def client(factory, monkeypatch, es, dispatched) -> Iterator[TestClient]:
    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    shop = archaeologist.Searchable("function", "orders-*", source_over(es))
    archaeologist._known["shop", "function", "shop"] = shop

    def db_override() -> Iterator[Session]:
        with factory() as session:
            yield session

    app_module.app.dependency_overrides[get_db] = db_override
    yield TestClient(app_module.app)
    app_module.app.dependency_overrides.clear()


SEARCH: Dict[str, Any] = {
    "source": "shop",
    "index": " orders-* ",
    "id_field": "order_id",
    "query": {"term": {"status": "failed"}},
}


def loaded(client: TestClient, **over: Any) -> Dict[str, Any]:
    answer = client.post("/archaeologist/search", json=SEARCH).json()
    keys = ("source", "index", "id_field", "query", "pit_id", "records", "digest")
    return {**{k: answer[k] for k in keys}, **over}


class TestSearchRoute:
    def test_it_says_how_many_and_the_first_ids(self, client, es, caplog):
        with caplog.at_level(logging.INFO):
            response = client.post("/archaeologist/search", json=SEARCH)
        assert response.status_code == 200, response.text
        assert response.json() == {
            "digest": archaeologist._digest([7, "a"]),
            "source": "shop",
            "index": "orders-*",
            "id_field": "order_id",
            "query": {"term": {"status": "failed"}},
            "pit_id": "pit-1",
            "records": 2,
            "documents": 4,
            "repeated": 1,
            "without_id": 1,
            "samples": ["a", "7"],
            "minutes": 30,
        }
        (line,) = [r for r in caplog.records if getattr(r, "event", "") == "archaeologist_searched"]
        assert (line.source_name, line.records, line.documents) == ("shop", 2, 4)
        assert line.for_run is False

    def test_a_pasted_search_body_gives_its_query(self, client, es):
        body = {
            **SEARCH,
            "query": {"query": {"match_all": {}}},
            "replaces": {"source": "shop", "pit_id": "old"},
        }
        assert client.post("/archaeologist/search", json=body).status_code == 200
        assert es.searches[0]["query"] == {"match_all": {}} and es.closed == ["old"]

    def test_a_replaced_search_is_closed_on_its_own_source(self, client, es):
        other = FakeElasticsearch([])
        crm = archaeologist.Searchable("function", "", source_over(other))
        archaeologist._known["crm", "function", "crm"] = crm
        body = {**SEARCH, "replaces": {"source": "crm", "pit_id": "old"}}
        assert client.post("/archaeologist/search", json=body).status_code == 200
        assert other.closed == ["old"] and es.closed == []
        # One that is gone is no reason to refuse the new search.
        body["replaces"] = {"source": "gone", "pit_id": "old"}
        assert client.post("/archaeologist/search", json=body).status_code == 200

    @pytest.mark.parametrize(
        ("over", "status", "message"),
        [
            ({"query": {"query": {}, "size": 5, "sort": []}}, 422, "remove size, sort"),
            ({"query": {"query": "failed"}}, 422, "must be a JSON object"),
            ({"id_field": "order.*"}, 422, "not a pattern"),
            ({"source": "nope"}, 404, "No Elasticsearch source named 'nope'"),
            ({"index": "  "}, 422, "at least 1 character"),
        ],
    )
    def test_what_cannot_be_searched(self, client, es, over, status, message):
        response = client.post("/archaeologist/search", json={**SEARCH, **over})
        assert response.status_code == status and message in response.text
        assert es.searches == []

    @pytest.mark.parametrize(
        ("error", "status", "message"),
        [
            (
                api_error(
                    400, {"error": {"root_cause": [{"type": "parsing", "reason": "[trem]"}]}}
                ),
                422,
                "Elasticsearch refused the search: parsing: [trem]",
            ),
            (api_error(403, {}), 422, "does not let shop read this"),
            (api_error(503, {}), 503, "Elasticsearch did not answer (ApiError)"),
            (ConnectionError("http://u:pw@es"), 503, "did not answer (ConnectionError)"),
            (SourceError("elasticsearch", "Incomplete results"), 422, '"Incomplete results"'),
        ],
    )
    def test_an_error_of_elasticsearch_is_told(self, client, es, caplog, error, status, message):
        es.error = error
        with caplog.at_level(logging.WARNING):
            response = client.post("/archaeologist/search", json=SEARCH)
        assert response.status_code == status and message in response.text
        assert "pw" not in response.text
        assert "archaeologist_search_failed" in [getattr(r, "event", "") for r in caplog.records]

    def test_the_sources_are_listed_without_their_password(self, client, monkeypatch):
        source = elastic_source(url="http://u:pw@es:9200", index="", base_query={})
        known = {"shop": archaeologist.Searchable("pipeline", "orders", source)}
        monkeypatch.setattr(archaeologist, "searchable_sources", lambda: known)
        assert client.get("/archaeologist/sources").json() == {
            "enabled": True,
            "sources": [
                {
                    "name": "shop",
                    "kind": "pipeline",
                    "url": "http://u:***@es:9200",
                    "index": "orders",
                }
            ],
        }

    def test_a_deployment_can_turn_it_off(self, client, es, monkeypatch):
        monkeypatch.setenv("ARCHAEOLOGIST_ENABLED", "false")
        assert client.get("/archaeologist/sources").json() == {"enabled": False, "sources": []}
        response = client.post("/archaeologist/search", json=SEARCH)
        assert response.status_code == 404 and "turned off" in response.text
        assert es.searches == []


class TestRunRoute:
    def _run(self, client: TestClient, found: Dict[str, Any], **over: Any) -> Any:
        body = {
            "pipeline_name": "arch_push",
            "found": found,
            "runtime_params": {"tag": "t"},
            **over,
        }
        return client.post("/archaeologist/run", json=body)

    @pytest.mark.parametrize("field", ["rate_limit", "record_rate_limit"])
    def test_a_rate_that_is_not_finite_is_refused(self, client, field):
        response = client.post(
            "/archaeologist/run",
            content=f'{{"pipeline_name": "p", "{field}": 1e999}}',
            headers={"content-type": "application/json"},
        )
        assert response.status_code == 422
        wrong = {e["loc"][-1]: e["type"] for e in response.json()["detail"]}
        assert wrong[field] == "finite_number"

    def test_the_reason_never_holds_part_of_a_password_the_query_quotes(self, client, factory):
        query = {"term": {"url": f"https://user:{'hunter2' * 100}@shop.example/x"}}
        response = self._run(client, loaded(client, query=query))
        assert response.status_code == 202, response.text
        with factory() as db:
            reason = db.get(Execution, response.json()["execution_id"]).reason
        assert "https://user:" in reason and "hunter2" not in reason

    def test_the_run_gets_one_record_per_id(self, client, es, factory, dispatched, caplog):
        with caplog.at_level(logging.INFO):
            response = self._run(client, loaded(client), reason="INC-1", record_rate_limit=60)

        assert response.status_code == 202, response.text
        run = response.json()["execution_id"]
        (call,) = dispatched
        assert call["execution_id"] == run
        assert call["runtime_params"] == {
            "tag": "t",
            "records": [{"order_id": "a"}, {"order_id": 7}],
        }
        with factory() as db:
            row = db.get(Execution, run)
            assert row.record_rate_limit == 60
            assert row.reason == (
                "INC-1; Archaeologist: shop, orders-*, order_id, " '{"term": {"status": "failed"}}'
            )
        assert es.closed == ["pit-1"]
        reads = [r for r in caplog.records if getattr(r, "event", "") == "archaeologist_searched"]
        assert [r.for_run for r in reads] == [False, True]
        (line,) = [
            r for r in caplog.records if getattr(r, "event", "") == "archaeologist_run_started"
        ]
        assert (line.execution_id, line.records) == (run, 2)

    @pytest.mark.parametrize(
        ("over", "status", "message"),
        [
            ({"pipeline_name": "arch_pull"}, 422, "not a PushPipeline"),
            ({"pipeline_name": "arch_nobody"}, 404, "not found"),
            ({"runtime_params": {"tag": "t", "records": []}}, 422, "come from the search"),
            ({"runtime_params": {}}, 422, "tag"),
        ],
    )
    def test_a_refused_run_keeps_the_search(self, client, es, dispatched, over, status, message):
        response = self._run(client, loaded(client), **over)
        assert response.status_code == status and message in response.text
        assert dispatched == [] and es.closed == []

    def test_other_records_than_were_loaded_are_not_run(self, client, es, dispatched, caplog):
        found = loaded(client)
        es.rows[1] = {"order_id": [8]}  # as many, but another
        with caplog.at_level(logging.WARNING):
            response = self._run(client, found)
        assert response.status_code == 409 and dispatched == []
        assert "does not find the 2 records loaded" in response.text
        (line,) = [
            r for r in caplog.records if getattr(r, "event", "") == "archaeologist_records_changed"
        ]
        assert (line.source_name, line.pipeline_name, line.records) == ("shop", "arch_push", 2)

    def test_a_search_that_expired_says_so(self, client, es, dispatched):
        found = loaded(client)
        cause = {"type": "search_context_missing_exception", "reason": "No search context found"}
        es.error = api_error(404, {"error": {"root_cause": [cause]}})
        response = self._run(client, found)
        assert response.status_code == 409 and "older than 30 minutes" in response.text
        assert dispatched == []
