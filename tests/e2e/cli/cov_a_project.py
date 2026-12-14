"""Pipeline modules the cov_a CLI tests write into a scaffolded project.

Each pipeline picks what to build from a ``case`` parameter, so one module serves a
parametrized test: every case is one ``reflowfy test`` run against the real service.
"""

#: Elasticsearch: scroll, sliced scroll, search_after, composite, range windows.
ES_SOURCES = """
import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, elastic_source
from reflowfy.core.runtime_params import Param

INDEX = "cov_a_docs"
MATCH_ALL: Dict[str, Any] = {"match_all": {}}
GROUPS = {"g": {"terms": {"field": "group"}}}


def composite(size: int = 2) -> Dict[str, Any]:
    return {"composite": {"size": size, "sources": [GROUPS]}}


CASES: Dict[str, Dict[str, Any]] = {
    "scroll": {"base_query": {"query": MATCH_ALL}, "size": 7},
    "slices": {"base_query": {"query": MATCH_ALL}, "size": 7, "num_slices": 3},
    "search_after": {
        "base_query": {"query": MATCH_ALL, "sort": [{"seq": "asc"}], "search_after": [10]},
        "size": 7,
    },
    "search_after_no_sort": {"base_query": {"query": MATCH_ALL, "search_after": [10]}},
    "composite": {
        "base_query": {
            "query": MATCH_ALL,
            "aggs": {"by_group": composite(), "top": {"max": {"field": "seq"}}},
        }
    },
    "composite_jobs": {
        "base_query": {"aggs": {"by_group": composite()}},
        "docs_per_job": 2,
        "num_slices": 2,
    },
    "composite_nested": {
        "base_query": {
            "aggs": {
                "only_g1": {
                    "filter": {"term": {"group": "g1"}},
                    "aggs": {"by_group": {**composite(), "aggs": {"n": {"max": {"field": "seq"}}}}},
                }
            }
        },
        "docs_per_job": 5,
    },
    "composite_two": {
        "base_query": {"aggs": {"a": composite(), "b": composite()}},
    },
    "composite_under_terms": {
        "base_query": {"aggs": {"t": {"terms": {"field": "group"}, "aggs": {"c": composite()}}}},
    },
    "range_asc": {
        "base_query": {"query": MATCH_ALL, "sort": [{"seq": "asc"}]},
        "size": 7,
        "docs_per_job": 20,
        "window_mode": "range",
    },
    "range_desc": {
        "base_query": {"query": MATCH_ALL, "sort": [{"seq": {"order": "desc"}}]},
        "size": 9,
        "docs_per_job": 25,
        "window_mode": "range",
    },
    "range_one_window": {
        "base_query": {"query": MATCH_ALL, "sort": "seq"},
        "docs_per_job": 500,
        "window_mode": "range",
    },
    "range_bad_sort": {
        "base_query": {"query": MATCH_ALL, "sort": [{"_doc": "asc"}]},
        "docs_per_job": 20,
        "window_mode": "range",
    },
    "snapshot": {
        "base_query": {"query": MATCH_ALL, "sort": [{"seq": "asc"}]},
        "size": 6,
        "docs_per_job": 25,
    },
    "snapshot_one_window": {"base_query": {"query": MATCH_ALL}, "docs_per_job": 500},
    "empty": {"base_query": {"query": {"term": {"group": "nope"}}}, "num_slices": 3},
    "missing_index": {"base_query": {"query": MATCH_ALL}, "index": "cov_a_no_such_index"},
}


class EsParams(RuntimeParams, total=False):
    case: Annotated[NotRequired[str], Param(default="scroll")]


class CovAEs(AbstractPipeline[EsParams]):
    name = "cov_a_es"

    def define_source(self, runtime_params: EsParams) -> Any:
        options = dict(CASES[runtime_params.get("case", "scroll")])
        index = options.pop("index", INDEX)
        return elastic_source(url=os.environ["ELASTICSEARCH_URL"], index=index, **options)

    def define_transformations(self, records: List[Any], runtime_params: EsParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: EsParams) -> Any:
        return console_destination(max_records_display=0)
"""

#: SQL: bound values, identifiers, expanding binds, comments, and every template error.
SQL_SOURCES = """
import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, sql_source
from reflowfy.core.runtime_params import Param

T = "cov_a_events"

CASES: Dict[str, Dict[str, Any]] = {
    "ident_windows": {
        "query": "SELECT * FROM {{ table | ident }} WHERE kind = {{ kind }};",
        "id_column": "id",
        "batch_size": 15,
    },
    "in_list": {"query": "SELECT * FROM " + T + " WHERE id IN {{ ids }}"},
    "in_parens": {"query": "SELECT * FROM " + T + " WHERE id IN ({{ ids }})", "id_column": "id"},
    "hand_bind": {
        "query": "SELECT * FROM " + T + " WHERE id IN :wanted AND kind = {{ kind }}",
        "params": {"wanted": [1, 3, 4]},
    },
    "comments": {
        "query": (
            "SELECT * FROM " + T + " -- only {{ kind }} rows\\n"
            "WHERE id < 6 /* {{ kind }} is ignored here */ AND 'it''s' <> kind ;"
        ),
    },
    "cast": {"query": "SELECT * FROM " + T + " WHERE created >= {{ day }}::timestamp"},
    "pool_kwargs": {
        "query": "SELECT id FROM " + T + " WHERE id <= 4",
        "pool_size": 2,
        "id_column": "id",
    },
    "nothing": {"query": "SELECT * FROM " + T + " WHERE id < 0"},
    "nothing_windowed": {"query": "SELECT * FROM " + T + " WHERE id < 0", "id_column": "id"},
    "quoted_value": {"query": "SELECT * FROM " + T + " WHERE kind = '{{ kind }}'"},
    "value_as_table": {"query": "SELECT * FROM {{ table }}"},
    "value_after_dot": {"query": "SELECT * FROM public.{{ table }}"},
    "value_in_dquotes": {"query": 'SELECT * FROM "{{ table }}"'},
    "bad_ident": {"query": "SELECT * FROM {{ kind | ident }}"},
    "missing_param": {"query": "SELECT * FROM " + T + " WHERE id = {{ nope }}"},
    "missing_in_comment": {"query": "SELECT * FROM " + T + " /* {{ nope }} */ WHERE id = 1"},
    "syntax": {"query": "SELECT * FROM " + T + " WHERE id = {{ kind "},
    "clash": {
        "query": "SELECT * FROM " + T + " WHERE kind = {{ kind }}",
        "params": {"reflowfy_p0": 1},
    },
    "bad_id_column": {"query": "SELECT * FROM " + T, "id_column": "id; DROP TABLE x"},
}


class SqlParams(RuntimeParams, total=False):
    case: Annotated[NotRequired[str], Param(default="ident_windows")]
    kind: Annotated[NotRequired[str], Param(default="a")]
    table: Annotated[NotRequired[str], Param(default=T)]
    day: Annotated[NotRequired[str], Param(default="2026-01-31")]
    ids: Annotated[NotRequired[List[int]], Param(default=[2, 5, 7])]


class CovASql(AbstractPipeline[SqlParams]):
    name = "cov_a_sql"

    def define_source(self, runtime_params: SqlParams) -> Any:
        options = dict(CASES[runtime_params.get("case", "ident_windows")])
        return sql_source(connection_url=os.environ["SQL_CONNECTION_URL"], **options)

    def define_transformations(self, records: List[Any], runtime_params: SqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: SqlParams) -> Any:
        return console_destination(max_records_display=0)
"""

#: The id-based API source against the mock API: per-ID and batch modes, failures.
API_SOURCES = """
import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, id_based_api_source
from reflowfy.core.runtime_params import Param

CASES: Dict[str, Dict[str, Any]] = {
    "per_id": {
        "endpoint_template": "/users/{id}",
        "ids": [1, 2, 3, 999],
        "batch_size": 2,
        "auth_type": "bearer",
        "auth_token": "t0ken",
        "params": {"trace": "cov-a"},
    },
    "per_id_post": {
        "endpoint_template": "/users/{id}/enrich",
        "ids": [4, 5],
        "method": "post",
        "body": {"context": "cov-a {id}", "source_id": "{id}", "n": 1},
    },
    "per_id_raw_body": {
        "endpoint_template": "/users/{id}/enrich",
        "ids": [6],
        "method": "POST",
        "headers": {"Content-Type": "application/json"},
        "body": '{"context": "raw"}',
    },
    "per_id_get_ignores_body": {
        "endpoint_template": "/users/{id}",
        "ids": [7],
        "body": {"ignored": True},
        "auth_type": "apikey",
        "auth_token": "k",
    },
    "per_id_500": {
        "endpoint_template": "/slow-users/cov-a/{id}",
        "ids": [1],
        "params": {"status": 500},
    },
    "per_id_unreachable": {
        "base_url": "http://127.0.0.1:1",
        "endpoint_template": "/users/{id}",
        "ids": [1],
    },
    "batch_get": {"endpoint_template": "/users", "params": {"limit": 5}, "response_key": "data"},
    "batch_post": {
        "endpoint_template": "/users/batch",
        "method": "POST",
        "body": {"ids": [1, 2, 3]},
        "response_key": "users",
        "auth_type": "basic",
        "auth_token": "user:pw",
    },
    "batch_raw_body": {
        "endpoint_template": "/users/search",
        "method": "POST",
        "headers": {"Content-Type": "application/json"},
        "body": "[1, 2]",
        "response_key": "results",
    },
    "batch_whole_response": {"endpoint_template": "/users", "response_key": None},
    "batch_key_not_found": {"endpoint_template": "/users", "response_key": "data.deeper"},
    "batch_scalar_key": {"endpoint_template": "/users", "response_key": "total"},
    "batch_422": {"endpoint_template": "/users", "params": {"limit": 1000}},
    "batch_unreachable": {"base_url": "http://127.0.0.1:1", "endpoint_template": "/users"},
}


class ApiParams(RuntimeParams, total=False):
    case: Annotated[NotRequired[str], Param(default="per_id")]


class CovAApi(AbstractPipeline[ApiParams]):
    name = "cov_a_api"

    def define_source(self, runtime_params: ApiParams) -> Any:
        options = dict(CASES[runtime_params.get("case", "per_id")])
        base_url = options.pop("base_url", os.environ["MOCK_API_URL"])
        return id_based_api_source(base_url=base_url, **options)

    def define_transformations(self, records: List[Any], runtime_params: ApiParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ApiParams) -> Any:
        return console_destination(max_records_display=0)
"""

#: Each built-in source's health check, against the live service and a dead port.
HEALTH = """
import os
from typing import Any, Dict, List

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    console_destination,
    elastic_source,
    id_based_api_source,
    mock_source,
    sql_source,
    transformation,
)

DEAD = "http://127.0.0.1:1"


def sources() -> Dict[str, Any]:
    q = {"query": {"match_all": {}}}
    return {
        "es_up": elastic_source(url=os.environ["ELASTICSEARCH_URL"], index="cov_a_docs", base_query=q),
        "es_down": elastic_source(url=DEAD, index="x", base_query=q),
        "es_https": elastic_source(url="https://127.0.0.1:1", index="x", base_query=q, verify_certs=False),
        "sql_up": sql_source(connection_url=os.environ["SQL_CONNECTION_URL"], query="SELECT 1"),
        "sql_down": sql_source(connection_url="postgresql://u:p@127.0.0.1:1/x", query="SELECT 1"),
        "api_up": id_based_api_source(base_url=os.environ["MOCK_API_URL"], endpoint_template="/users"),
        "api_down": id_based_api_source(base_url=DEAD, endpoint_template="/users"),
        "api_off": id_based_api_source(base_url=DEAD, endpoint_template="/u", health_check_enabled=False),
    }


@transformation
def probe(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    return [{"source": name, "healthy": s.health_check()} for name, s in sources().items()]


class CovAHealth(AbstractPipeline[RuntimeParams]):
    name = "cov_a_health"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"n": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [probe]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

#: A pipeline whose steps call out through every client the cassette records: httpx,
#: aiohttp, the Elasticsearch client (urllib3) and a source fetched inside a step.
#: ``__TAG__`` is replaced per test, so a test can change what the pipeline outputs.
FIXTURE_PIPELINE = """
import os
import random
import time
from typing import Any, Dict, List

import aiohttp
import httpx
from elasticsearch import Elasticsearch
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    elastic_source,
    sql_source,
    transformation,
)
from reflowfy.core.runtime_params import Param

TAG = "__TAG__"


class FixParams(RuntimeParams, total=False):
    group: Annotated[NotRequired[str], Param(default="g1")]


@transformation
def lookup(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    with httpx.Client(base_url=os.environ["MOCK_API_URL"], timeout=10) as client:
        for record in records:
            user = client.get(f"/users/{record['data']['seq']}").json()
            record["name"] = user["name"]
            record["user_email"] = user["email"]
    return records


@transformation(per_record=True, concurrency=2)
async def aio_lookup(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Dict[str, Any]:
    seq = record["data"]["seq"]
    if seq % 7 == 0:
        raise SkipRecord("multiple of seven")
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{os.environ['MOCK_API_URL']}/users/{seq}") as response:
            body = await response.json()
            record["active"] = body["active"]
        async with session.post(
            f"{os.environ['MOCK_API_URL']}/users/search", json=[seq]
        ) as response:
            record["found"] = (await response.json())["total"]
    return record


@transformation
def es_total(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    es = Elasticsearch(hosts=[os.environ["ELASTICSEARCH_URL"]])
    total = es.count(index="cov_a_docs")["count"]
    for record in records:
        record["index_total"] = total
    return records


@transformation
def side_rows(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    rows = sql_source(
        connection_url=os.environ["SQL_CONNECTION_URL"],
        query="SELECT id, amount FROM cov_a_events WHERE id <= 3 ORDER BY id",
    ).fetch(dict(runtime_params))
    for record in records:
        record["amounts"] = [row["data"]["amount"] for row in rows]
    return records


@transformation
def lucky(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    for record in records:
        record["lucky"] = random.random()
    return records


@transformation
def stamp(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    for record in records:
        record["processed_at"] = time.time()
        record["tag"] = TAG  # after the frozen step, whose output replaces the records
    return records


class CovAFix(AbstractPipeline[FixParams]):
    name = "cov_a_fix"

    def define_source(self, runtime_params: FixParams) -> Any:
        return elastic_source(
            url=os.environ["ELASTICSEARCH_URL"],
            index="cov_a_docs",
            base_query={
                "query": {"term": {"group": runtime_params.get("group", "g1")}},
                "sort": [{"seq": "asc"}],
            },
            size=50,
        )

    def define_transformations(self, records: List[Any], runtime_params: FixParams) -> Any:
        return [lookup, aio_lookup, es_total, side_rows, lucky, stamp]

    def define_destination(self, records: List[Any], runtime_params: FixParams) -> Any:
        return console_destination(max_records_display=0)


class CovAFixOther(AbstractPipeline[FixParams]):
    name = "cov_a_fix_other"

    def define_source(self, runtime_params: FixParams) -> Any:
        return elastic_source(
            url=os.environ["ELASTICSEARCH_URL"], index="cov_a_docs", base_query={}
        )

    def define_transformations(self, records: List[Any], runtime_params: FixParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: FixParams) -> Any:
        return console_destination(max_records_display=0)
"""

#: The project's own tests of cov_a_fix, with the reflowfy.testing toolkit.
FIXTURE_TESTS = """
import json
import os
from typing import Any, Dict, List

import pytest
from typing_extensions import TypedDict

from reflowfy import SkipJob, SkipRecord, TypedRecord, transformation
from reflowfy.testing import (
    UnmockedCallError,
    apply_transformation,
    assert_job_dropped,
    assert_matches_fixture,
    assert_ok,
    assert_sent,
    assert_skipped,
    assert_valid_records,
    diff_fixture,
    load_fixture,
    make_params,
    make_records,
    mock_network,
    record,
    run_fixture,
    run_pipeline,
    update_fixture,
)
from reflowfy.testing.diff import redact, without_fields

FIXTURE = "tests/fixtures/cov_a_fix.json"


class Seq(TypedDict):
    seq: int


def test_the_recorded_fixture_replays_offline():
    result = run_fixture(FIXTURE)
    assert result.ok and len(result.sent) >= 1
    loaded = load_fixture(FIXTURE)
    assert diff_fixture(run_fixture(loaded, check=False), loaded) == []
    assert_matches_fixture(run_fixture(FIXTURE, check=False, freeze_steps=["lucky"]), loaded)
    assert "lucky" in loaded.frozen_steps and loaded.http
    assert "PipelineResult cov_a_fix ok" in repr(result)


def test_update_fixture_on_a_copy(tmp_path):
    copy = tmp_path / "copy.json"
    copy.write_text(open(FIXTURE).read())
    _, changes = update_fixture(str(copy))
    assert changes == []


def test_a_changed_expectation_is_a_difference(tmp_path):
    data = json.load(open(FIXTURE))
    data["expected"]["sent"][0][0]["name"] = "Somebody Else"
    data["expected"]["sent"][0].append({"extra": True})
    changed = tmp_path / "changed.json"
    changed.write_text(json.dumps(data))
    loaded = load_fixture(changed)
    lines = diff_fixture(run_fixture(loaded, check=False), loaded)
    assert any("Somebody Else" in line for line in lines), lines
    with pytest.raises(AssertionError):
        run_fixture(changed)


def test_a_fixture_file_that_is_not_one(tmp_path):
    from reflowfy.testing import FixtureError

    bad = tmp_path / "bad.json"
    bad.write_text("[1, 2]")
    with pytest.raises(FixtureError):
        load_fixture(bad)
    newer = tmp_path / "newer.json"
    data = json.load(open(FIXTURE))
    data["reflowfy_fixture"] = 999
    newer.write_text(json.dumps(data))
    with pytest.raises(FixtureError):
        load_fixture(newer)
    with pytest.raises(FixtureError):
        load_fixture(tmp_path / "missing.json")


def test_the_live_services_with_network_allowed():
    result = run_pipeline("cov_a_fix", params={"group": "g2"}, allow_network=True, limit=4)
    assert_ok(result)
    assert result.fetched == 4
    assert all(r["tag"] for r in result.sent)


def test_replay_without_network_fails_on_the_first_call():
    with pytest.raises(UnmockedCallError):
        run_pipeline("cov_a_fix", records=[{"seq": 1}])


def test_mocked_http_answers_every_client(mock_http, mock_source):
    base = os.environ["MOCK_API_URL"]
    mock_http.get(f"{base}/users/3", json={"name": "Three", "email": "t@x", "active": True})
    mock_http.post(f"{base}/users/search", json={"total": 1})
    mock_http.post(__import__("re").compile(r".*/cov_a_docs/_count.*"), json={"count": 99},
                   headers={"X-Elastic-Product": "Elasticsearch"})
    mock_source("SqlSource", [{"id": 1, "amount": 5}])
    result = run_pipeline("cov_a_fix", records=[{"seq": 3}])
    assert_ok(result)
    assert_sent(
        result,
        [{"data": {"seq": 3}, "name": "Three", "user_email": "t@x", "active": True,
          "found": 1, "index_total": 99, "amounts": [5], "tag": result.sent[0]["tag"]}],
        ignore=["lucky", "processed_at"],
        ordered=False,
    )
    with pytest.raises(AssertionError) as failed:
        assert_sent(result, [{"data": {"seq": 4}}], ignore=["lucky"])
    assert "data.seq: 4" in str(failed.value)
    assert mock_http.calls


def test_skips_and_drops_are_asserted():
    @transformation(per_record=True)
    def odd_only(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Dict[str, Any]:
        if record["data"]["n"] % 2 == 0:
            raise SkipRecord("even")
        return record

    out, skips = apply_transformation(odd_only, make_records([{"n": 1}, {"n": 2}]))
    assert len(out) == 1 and skips == {"even": 1}

    @transformation
    def drop(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise SkipJob("nothing to do")

    with pytest.raises(SkipJob):
        apply_transformation(drop(), [record({"n": 1}, extra=True)])
    assert record({"n": 1}, extra=True) == {"data": {"n": 1}, "extra": True}
    assert make_params("cov_a_fix", group="g0")["group"] == "g0"


def test_assertion_messages():
    result = run_pipeline("cov_a_fix_other", records=[{"seq": 1}])
    assert_ok(result)
    with pytest.raises(AssertionError, match="expected at least 1"):
        assert_skipped(result)
    with pytest.raises(AssertionError, match="expected 2"):
        assert_skipped(result, reason="x", count=2)
    assert_skipped(result, reason="x", count=0)
    with pytest.raises(AssertionError, match="dropped"):
        assert_job_dropped(result, reason="why")
    with pytest.raises(AssertionError, match="dropped"):
        assert_job_dropped(result)
    assert_valid_records(TypedRecord[Seq], result.sent)
    with pytest.raises(AssertionError):
        assert_valid_records(TypedRecord[Seq], [{"data": {"seq": "x"}}])
    assert redact({"a": [{"email": 1}], "b": {"email": 2}}, ["b.email"]) == {
        "a": [{"email": 1}], "b": {"email": "<redacted>"}}
    assert without_fields({"a": 1, "b": 2}, ["a"]) == {"b": 2}


def test_a_failing_run_is_reported():
    with mock_network() as session:
        result = run_pipeline("cov_a_fix", records=[{"other": 1}])
    assert not result.ok and session.mode == "replay"
    with pytest.raises(AssertionError, match="failed"):
        assert_ok(result)
"""

#: Parameters of every kind, for the interactive prompts of ``reflowfy test``.
PROMPTED = """
from typing import Any, List, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
from reflowfy.core.runtime_params import Param


class AskParams(RuntimeParams, total=False):
    who: Annotated[Required[str], Param("Who runs it")]
    count: Annotated[NotRequired[int], Param(default=3)]
    ratio: NotRequired[float]
    loud: Annotated[NotRequired[bool], Param(default=True)]
    quiet: NotRequired[bool]
    mode: Annotated[NotRequired[Literal["a", "b"]], Param(default="a")]
    tags: NotRequired[List[str]]


class Asks(AbstractPipeline[AskParams]):
    name = "cov_a_asks"

    def define_source(self, runtime_params: AskParams) -> Any:
        return mock_source([{"who": runtime_params.get("who"), "n": i} for i in range(2)])

    def define_transformations(self, records: List[Any], runtime_params: AskParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: AskParams) -> Any:
        return console_destination(max_records_display=0)


class NoParams(AbstractPipeline[RuntimeParams]):
    name = "cov_a_no_params"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"n": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination(max_records_display=0)
"""

#: A file outside the project's pipeline folders, with no pipeline in it.
NOT_A_PIPELINE = """
VALUE = 1
"""

#: A file outside the project's pipeline folders, with a pipeline that fails to import.
BROKEN = """
raise RuntimeError("cov_a broken on import")
"""

#: A one-pipeline file outside the project's pipeline folders.
OUTSIDE = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class Outside(AbstractPipeline[RuntimeParams]):
    name = "cov_a_outside"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"n": 1}, {"n": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination(max_records_display=0)
"""

#: Query templates read from the project's queries/ folder (written by the test).
QUERIES = """
import os
from typing import Any, Dict, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, sql_source, transformation
from reflowfy.core.query_loader import load_query, load_query_text


def outcome(call: Any) -> str:
    try:
        value = call()
    except (FileNotFoundError, ValueError) as exc:
        return type(exc).__name__ + ": " + str(exc).split(" under ")[0].split(":")[0]
    return type(value).__name__


PIPELINE: List[Any] = []


@transformation
def cov_a_loader_report(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    pipeline = PIPELINE[0]
    checks = {
        "json": outcome(lambda: pipeline.load_query("cov_a_body.json")),
        "json_text": outcome(lambda: pipeline.load_query_text("cov_a_body.json")),
        "again": outcome(lambda: pipeline.load_query("cov_a_by_kind.sql")),
        "missing": outcome(lambda: pipeline.load_query("cov_a_nope.sql")),
        "ambiguous": outcome(lambda: pipeline.load_query("cov_a_twice.sql")),
        "global": outcome(lambda: load_query("cov_a_root.sql")),
        "global_text": outcome(lambda: load_query_text("cov_a_root.sql")),
    }
    return [{"checks": checks, "rows": len(records)}]


class CovAQueries(AbstractPipeline[RuntimeParams]):
    name = "cov_a_queries"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return sql_source(
            connection_url=os.environ["SQL_CONNECTION_URL"],
            query=self.load_query("cov_a_by_kind.sql"),
            id_column="id",
        )

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        PIPELINE[:] = [self]
        return [cov_a_loader_report]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

#: The S3 source against the test's own S3-compatible server (S3_ENDPOINT).
S3_SOURCES = """
import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, s3_source, transformation
from reflowfy.core.runtime_params import Param

CASES: Dict[str, Dict[str, Any]] = {
    "json_pages": {"prefix": "data/", "file_pattern": "*.json", "page_size": 1},
    "csv": {"prefix": "data/", "file_pattern": "*.csv", "content_type": "csv"},
    "text": {"prefix": "data/notes", "content_type": "text"},
    "binary": {"prefix": "data/notes", "content_type": "binary"},
    "metadata": {"prefix": "data/", "read_content": False, "page_size": 2},
    "templated": {"prefix": "{{ folder }}/", "file_pattern": "*.json"},
    "no_bucket": {"bucket": "cov-a-missing"},
}


def source(**options: Any) -> Any:
    options = {"bucket": "cov-a-bucket", **options}
    return s3_source(
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id="cov-a-key",
        aws_secret_access_key="cov-a-secret",
        **options,
    )


class S3Params(RuntimeParams, total=False):
    case: Annotated[NotRequired[str], Param(default="json_pages")]
    folder: Annotated[NotRequired[str], Param(default="data")]


@transformation
def listed(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    # A source fetched without split(): fetch() lists the bucket itself.
    whole = source(prefix="data/", file_pattern="*.json").fetch({}, limit=None)
    meta = source(prefix="data/", read_content=False).fetch({}, limit=2)
    csv = source(prefix="data/", file_pattern="*.csv", content_type="csv").fetch({})
    try:
        source(keys=["data/gone.json"]).fetch({})
        missing = "read"
    except Exception as exc:
        missing = type(exc).__name__
    try:
        source(bucket="cov-a-missing").fetch({})
        no_bucket = "read"
    except Exception as exc:
        no_bucket = type(exc).__name__
    keys_only = source(keys=["data/a.json", "data/b.json"], read_content=False).fetch({}, limit=1)
    by_keys = source(keys=["data/a.json", "data/b.json"]).fetch({}, limit=1)
    return [
        {
            "whole": len(whole),
            "meta": [r["data"]["key"] for r in meta],
            "csv": len(csv),
            "missing": missing,
            "no_bucket": no_bucket,
            "keys_only": len(keys_only),
            "by_keys": len(by_keys),
            "healthy": source().health_check(),
            "unhealthy": source(bucket="cov-a-missing").health_check(),
        }
    ]


class CovAS3(AbstractPipeline[S3Params]):
    name = "cov_a_s3"

    def define_source(self, runtime_params: S3Params) -> Any:
        return source(**CASES[runtime_params.get("case", "json_pages")])

    def define_transformations(self, records: List[Any], runtime_params: S3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: S3Params) -> Any:
        return console_destination(max_records_display=0)


class CovAS3Inside(AbstractPipeline[RuntimeParams]):
    name = "cov_a_s3_inside"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return source(prefix="data/b")

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [listed]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""
