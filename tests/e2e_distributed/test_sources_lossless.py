"""Distributed E2E: sources planned on the manager and read on workers lose no record.

Pipelines: ``pipelines/dist_sources_lossless_pipelines.py``.
"""

import os
import uuid
from typing import Any, Callable, Dict, Iterator
from urllib.parse import quote

import httpx
import pytest

from .helpers import Manager, Sink, assert_exactly_once

ES_URL = os.getenv("E2E_DIST_ES_URL", "http://localhost:9201")
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
DOCS = 200

Params = Callable[..., Dict[str, Any]]


@pytest.fixture
def index() -> Iterator[str]:
    """seq 0..199, over two shards."""
    name = f"dist-lossless-{uuid.uuid4().hex[:8]}"
    with httpx.Client(base_url=ES_URL, timeout=60) as es:
        es.put(
            f"/{name}",
            json={
                "settings": {"number_of_shards": 2, "number_of_replicas": 0},
                "mappings": {"properties": {"seq": {"type": "integer"}}},
            },
        ).raise_for_status()
        lines = "".join(f'{{"index": {{}}}}\n{{"seq": {seq}}}\n' for seq in range(DOCS))
        es.post(
            f"/{name}/_bulk?refresh=true",
            content=lines,
            headers={"Content-Type": "application/x-ndjson"},
        ).raise_for_status()
        yield name
        es.delete(f"/{name}")


@pytest.mark.needs_es
def test_documents_indexed_as_the_snapshot_opens_push_none_out(
    manager: Manager, sink: Sink, channel: str, es_params: Params, index: str
):
    execution = manager.run("dist_lossless", es_params(index=index, kind="snapshot"))
    stats = manager.wait(execution)

    assert (stats["state"], stats["total_jobs"]) == ("completed", 12), stats
    assert_exactly_once(sink, channel, [*range(DOCS), *range(1000, 1030)])
    # Every job got the client's settings; the key among them is hidden.
    configs = [job["job_payload"]["source"]["config"] for job in manager.jobs(execution)]
    assert {c["request_timeout"] for c in configs} == {30}
    assert "dist-hidden-key" not in str(configs)


@pytest.mark.needs_es
def test_a_bucket_that_appears_mid_run_pushes_none_out(
    manager: Manager, sink: Sink, channel: str, es_params: Params, index: str
):
    stats = manager.wait(manager.run("dist_lossless", es_params(index=index, kind="composite")))

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(DOCS))


def test_fractional_ids_below_zero_are_all_read(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    execution = manager.run("dist_lossless", params(kind="sql", sql_url=SQL_INTERNAL_URL))
    stats = manager.wait(execution)

    assert stats["state"] == "completed", stats
    assert sorted(float(i) for i in sink.ids(channel)) == [n - 0.5 for n in range(-49, 51)]


def test_an_id_with_url_characters_asks_for_itself(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    ids = ["7", "7#red", "7?size=2", "100%25", "a/b", "a b"]
    stats = manager.wait(manager.run("dist_lossless", params(kind="api", ids=ids)))

    assert stats["state"] == "completed", stats
    # The sink's API answers with the id as it stood in the URL.
    assert_exactly_once(sink, channel, [f"user-{quote(i, safe='')}" for i in ids])


def test_an_s3_object_cut_short_is_read_again(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    execution = manager.run("dist_lossless_s3", params(records=[{"id": 0}]))
    stats = manager.wait(execution)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(500))
    [job] = manager.jobs(execution)
    assert job["stats"]["step_retries"] == {"source:S3Source": 1}
