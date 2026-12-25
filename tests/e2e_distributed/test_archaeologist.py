"""Distributed E2E: the records Archaeologist finds in Elasticsearch, delivered by the workers.

The pipeline is ``pipelines/dist_archaeologist_pipelines.py``, the source the scaffold's own
(``example_elastic`` in ``src/sources/example_source.py``). The test writes an index of its own to
the Elasticsearch that the manager reads (``ELASTICSEARCH_URL`` there, ``E2E_DIST_ES_URL`` here).
"""

import os
import uuid
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest
from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

from .conftest import MANAGER_URL
from .helpers import Manager, Sink, assert_exactly_once

ES_URL = os.getenv("E2E_DIST_ES_URL", "http://localhost:9201")
RECORDS = 7_000


@pytest.fixture(scope="module")
def index() -> Iterator[str]:
    """Each order twice, so a run that did not drop the repeated IDs would deliver them twice."""
    name = f"dist-arch-{uuid.uuid4().hex[:8]}"
    with Elasticsearch(hosts=[ES_URL]) as es:
        es.indices.create(index=name, settings={"number_of_shards": 3})
        rows = [{"order": {"id": i}, "copy": n} for i in range(RECORDS) for n in range(2)]
        bulk(es, [{"_index": name, "_source": row} for row in rows])
        es.indices.refresh(index=name)
        yield name
        es.indices.delete(index=name)


def test_the_workers_deliver_each_record_found_once(
    manager: Manager, sink: Sink, channel: str, params: Callable[..., Dict[str, Any]], index: str
):
    search = {
        "source": "example_elastic",
        "index": index,
        "id_field": "order.id",
        "query": {"match_all": {}},
    }
    sources = httpx.get(f"{MANAGER_URL}/archaeologist/sources", timeout=60).json()["sources"]
    assert [s["name"] for s in sources] == ["example_elastic"]  # none of the pipelines
    found = httpx.post(f"{MANAGER_URL}/archaeologist/search", json=search, timeout=60).json()
    assert (found["records"], found["documents"]) == (RECORDS, RECORDS * 2), found

    kept = {key: found[key] for key in (*search, "pit_id", "records", "digest")}
    body = {"pipeline_name": "dist_arch_push", "found": kept, "runtime_params": params()}
    response = httpx.post(f"{MANAGER_URL}/archaeologist/run", json=body, timeout=60)
    assert response.status_code == 202, response.text

    stats = manager.wait(response.json()["execution_id"])
    assert stats["state"] == "completed" and stats["total_jobs"] == RECORDS // 100, stats
    assert_exactly_once(sink, channel, list(range(RECORDS)))
