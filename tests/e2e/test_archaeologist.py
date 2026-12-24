"""E2E: Archaeologist, a push pipeline's records found in a real Elasticsearch.

Everything goes through the public API, as the console does it. The source is the scaffold's own
``src/sources/example_source.py`` (``example_elastic``); the pipelines are in
``test_pipelines/archaeologist_pipelines.py``.
"""

import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

from tests.e2e.conftest import API_URL
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_push_define_source import ES_URL, MOCK_URL

PIPELINE = "e2e_arch_push"
DOCUMENTS = 12_000


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60) as client:
        client.get("/health").raise_for_status()
        yield client


@pytest.fixture(scope="module")
def es() -> Iterator[Elasticsearch]:
    client = Elasticsearch(hosts=[ES_URL])
    yield client
    client.close()


@pytest.fixture(scope="module")
def index(es: Elasticsearch) -> Iterator[str]:
    """12 000 failed orders over several pages, plus what a search has to sort out."""
    name = f"e2e-arch-{uuid.uuid4().hex[:8]}"
    fields = {
        "order_id": {"type": "keyword"},
        "status": {"type": "keyword"},
        "at": {"type": "date"},
        "customer": {"properties": {"id": {"type": "long"}}},
        "lines": {"type": "nested", "properties": {"sku": {"type": "keyword"}}},
    }
    es.indices.create(index=name, mappings={"properties": fields}, settings={"number_of_shards": 3})
    now = int(time.time() * 1000)
    rows: List[Dict[str, Any]] = [
        {"order_id": f"o-{i}", "status": "failed", "at": now, "customer": {"id": i % 50}}
        for i in range(DOCUMENTS)
    ]
    rows += [{"order_id": "o-1", "status": "failed"}, {"status": "failed"}]
    rows += [
        {
            "order_id": f"few-{i}",
            "status": "few",
            "at": now,
            "customer": {"id": 2**62 + i},
            "lines": [{"sku": f"sku-{i}"}, {"sku": "sku-0"}],
        }
        for i in range(3)
    ]
    bulk(es, [{"_index": name, "_id": f"d{i}", "_source": row} for i, row in enumerate(rows)])
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)


def _search(api: httpx.Client, index: str, query: Dict[str, Any], **over: Any) -> httpx.Response:
    asked = {"source": "example_elastic", "index": index, "id_field": "order_id", "query": query}
    return api.post("/archaeologist/search", json={**asked, **over})


def _found(api: httpx.Client, index: str, query: Dict[str, Any], **over: Any) -> Dict[str, Any]:
    response = _search(api, index, query, **over)
    assert response.status_code == 200, response.text
    return dict(response.json())


def _run(api: httpx.Client, found: Dict[str, Any], run: str, **over: Any) -> httpx.Response:
    keys = ("source", "index", "id_field", "query", "pit_id", "records")
    body = {
        "pipeline_name": PIPELINE,
        "found": {k: found[k] for k in keys},
        "runtime_params": {"run": run},
    }
    return api.post("/archaeologist/run", json={**body, **over})


def _wait(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + 90
    while time.time() < deadline:
        stats = api.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            return dict(stats)
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish")


def _arrived(run: str) -> List[Any]:
    calls = httpx.get(f"{MOCK_URL}/gaps/{run}/dest", timeout=10).json()["requests"]
    return [call["body"] for call in calls]


FEW = {"term": {"status": "few"}}


def test_the_projects_elasticsearch_sources_are_offered(api: httpx.Client) -> None:
    answer = api.get("/archaeologist/sources").json()
    assert answer["enabled"] is True
    offered = {s["name"]: s for s in answer["sources"]}
    assert offered["example_elastic"]["kind"] == "function"
    assert offered["example_elastic"]["index"] == "logs-*"
    assert offered["e2e_arch_reads"]["kind"] == "pipeline"
    # Its address comes from a parameter with no default.
    assert "e2e_arch_needs_run" not in offered
    assert PIPELINE not in offered


def test_every_match_is_counted_and_each_id_once(api: httpx.Client, index: str) -> None:
    found = _found(api, index, {"query": {"term": {"status": "failed"}}})
    assert (found["records"], found["documents"]) == (DOCUMENTS, DOCUMENTS + 2)
    assert (found["repeated"], found["without_id"]) == (1, 1)
    assert len(found["samples"]) == 10 and all(s.startswith("o-") for s in found["samples"])


@pytest.mark.parametrize(
    ("field", "samples"),
    [
        ("customer.id", [str(2**62 + i) for i in range(3)]),
        ("lines.sku", ["sku-0", "sku-1", "sku-2"]),
        ("_id", [f"d{DOCUMENTS + 2 + i}" for i in range(3)]),
    ],
)
def test_nested_large_and_own_ids(
    api: httpx.Client, index: str, field: str, samples: List[str]
) -> None:
    found = _found(api, index, FEW, id_field=field)
    assert sorted(found["samples"]) == samples and found["without_id"] == 0


def test_the_run_gets_exactly_what_was_loaded(
    api: httpx.Client, es: Elasticsearch, index: str
) -> None:
    """A document indexed between the look and the start is not in the run, and a large number
    arrives whole."""
    run = f"arch-{uuid.uuid4().hex[:8]}"
    query = {"bool": {"filter": [FEW, {"range": {"at": {"gte": "now-1d"}}}]}}
    found = _found(api, index, query, id_field="customer.id")
    late = {"status": "few", "at": int(time.time() * 1000), "customer": {"id": 5}}
    es.index(index=index, id="late", document=late, refresh=True)
    try:
        response = _run(api, found, run, reason="INC-7")
        assert response.status_code == 202, response.text
        stats = _wait(api, response.json()["execution_id"])
    finally:
        es.delete(index=index, id="late", refresh=True)

    assert stats["state"] == "completed" and stats["records_in"] == 3, stats
    ids = sorted(r["customer.id"] for r in _arrived(run))
    assert ids == [2**62 + i for i in range(3)]
    assert stats["reason"].startswith(
        f"INC-7; Archaeologist: example_elastic, {index}, customer.id"
    )

    again = _run(api, found, run)
    assert again.status_code == 409 and "Find the records again" in again.text


def test_what_is_refused_says_why(api: httpx.Client, index: str) -> None:
    unknown = _search(api, index, {"trem": {}})
    assert unknown.status_code == 422 and "unknown query [trem]" in unknown.text
    missing = _search(api, "e2e-arch-nowhere", FEW)
    assert missing.status_code == 422 and "no such index [e2e-arch-nowhere]" in missing.text
    assert _search(api, index, FEW, source="nobody").status_code == 404
    assert _search(api, index, FEW, id_field="order*").status_code == 422
    assert _search(api, index, {"query": FEW, "size": 3}).status_code == 422
    assert _search(api, index, {"query": "few"}).status_code == 422
    moving = _search(api, index, {"query_string": {"query": "at:[now-1h TO now]"}})
    assert moving.status_code == 422 and "use a range query" in moving.text
    down = _search(api, index, FEW, source="e2e_arch_down")
    assert down.status_code == 503 and "Elasticsearch did not answer" in down.text


def test_a_run_that_is_refused_keeps_the_search(api: httpx.Client, index: str) -> None:
    run = f"arch-{uuid.uuid4().hex[:8]}"
    found = _found(api, index, FEW)
    assert _run(api, found, run, pipeline_name="e2e_arch_reads").status_code == 422
    own = _run(api, found, run, runtime_params={"run": run, "records": [{}]})
    assert own.status_code == 422
    assert _run(api, {**found, "records": 2}, run).status_code == 409

    accepted = _run(api, found, run)

    assert accepted.status_code == 202, accepted.text
    assert _wait(api, accepted.json()["execution_id"])["state"] == "completed"
    assert sorted(r["order_id"] for r in _arrived(run)) == ["few-0", "few-1", "few-2"]


def test_a_new_search_closes_the_one_it_replaces(api: httpx.Client, index: str) -> None:
    first = _found(api, index, FEW)
    _found(api, index, FEW, replaces={"source": "example_elastic", "pit_id": first["pit_id"]})
    assert _run(api, first, "arch-replaced").status_code == 409
