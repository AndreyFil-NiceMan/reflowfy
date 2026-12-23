"""E2E: built-in sources lose no record, and say so when they cannot read them all.

Pipelines: ``test_pipelines/sources_lossless_pipeline.py``. What arrived is in the mock's
``/gaps/{run}/{name}`` logs, one request per job.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List
from urllib.parse import quote

import httpx
import pytest
from elasticsearch import Elasticsearch

from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
DATABASE_URL = os.getenv(
    "E2E_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
TERMINAL = ("completed", "failed", "cancelled")
DOCS = 20


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=MANAGER_URL, timeout=30) as client:
        client.get("/health").raise_for_status()
        yield client


@pytest.fixture
def index() -> Iterator[str]:
    """``{name}``: n 0..19 with a key k each; ``{name}-other`` has neither field."""
    name = f"e2e-lossless-{uuid.uuid4().hex[:8]}"
    es = Elasticsearch(hosts=[ES_URL])
    fields = {"n": {"type": "integer"}, "k": {"type": "keyword"}}
    es.indices.create(
        index=name,
        mappings={"properties": fields},
        settings={"number_of_shards": 2, "number_of_replicas": 0},
    )
    operations: List[Any] = []
    for n in range(DOCS):
        operations += [{"index": {}}, {"n": n, "k": f"k{n:02d}"}]
    es.bulk(index=name, operations=operations, refresh=True)
    es.index(index=f"{name}-other", document={"m": 1}, refresh=True)
    yield name
    es.indices.delete(index=name)
    es.indices.delete(index=f"{name}-other")
    es.close()


@pytest.fixture
def run() -> str:
    return f"lossless-{uuid.uuid4().hex[:8]}"


def _run(manager: httpx.Client, pipeline: str = "e2e_lossless", **params: Any) -> Dict[str, Any]:
    sent = {"pipeline_name": pipeline, "runtime_params": params}
    response = manager.post("/run", json=sent)
    assert response.status_code == 202, response.text
    execution_id = response.json()["execution_id"]
    deadline = time.time() + 60
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return {"execution_id": execution_id, **stats}
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish")


def _delivered(run: str) -> List[Any]:
    calls = httpx.get(f"{MOCK_URL}/gaps/{run}/dest", timeout=10).json()["requests"]
    return [row for call in calls for row in call["body"]]


class TestElasticsearch:
    def test_documents_indexed_as_the_snapshot_opens_push_none_out(
        self, manager: httpx.Client, index: str, run: str
    ):
        result = _run(manager, run=run, index=index)

        assert result["state"] == "completed", result
        assert result["total_jobs"] == 6  # 27 documents, not the 20 counted before
        got = sorted(row["n"] for row in _delivered(run))
        assert got == [*range(DOCS), *range(100, 107)]
        # The client's settings are in every job, its key hidden from the API.
        shown = manager.get(f"/executions/{result['execution_id']}/jobs").text
        assert '"request_timeout":30' in shown.replace(" ", "")
        assert "e2e-hidden-key" not in shown

    @pytest.mark.parametrize("change, left", [("one", [0]), ("empty", [])])
    def test_a_snapshot_left_with_little_or_nothing(
        self, manager: httpx.Client, index: str, run: str, change: str, left: List[int]
    ):
        result = _run(manager, run=run, index=index, change=change)

        assert (result["state"], result["total_jobs"]) == ("completed", len(left)), result
        assert [row["n"] for row in _delivered(run)] == left

    def test_a_bucket_that_appears_mid_run_pushes_none_out(
        self, manager: httpx.Client, index: str, run: str
    ):
        result = _run(manager, run=run, index=index, kind="composite")

        assert (result["state"], result["total_jobs"]) == ("completed", 4), result
        got = sorted(row["key"]["k"] for row in _delivered(run))
        assert got == [f"k{n:02d}" for n in range(DOCS)]

    @pytest.mark.parametrize(
        "kind, jobs",
        [("slices", 3), ("range_counts", 4), ("range_scan", 4), ("search_after", 1)],
    )
    def test_every_document_is_read_once(
        self, manager: httpx.Client, index: str, run: str, kind: str, jobs: int
    ):
        result = _run(manager, run=run, index=index, kind=kind)

        assert (result["state"], result["total_jobs"]) == ("completed", jobs), result
        assert sorted(row["n"] for row in _delivered(run)) == list(range(DOCS))

    def test_buckets_that_fit_one_page_are_one_job(
        self, manager: httpx.Client, index: str, run: str
    ):
        result = _run(manager, run=run, index=index, kind="one_page")

        assert (result["state"], result["total_jobs"]) == ("completed", 1), result
        assert [row["key"]["k"] for row in _delivered(run)] == [f"k{n:02d}" for n in range(DOCS)]

    def test_a_failed_shard_fails_the_run(self, manager: httpx.Client, index: str, run: str):
        result = _run(manager, run=run, index=f"{index}*", kind="failing_shard")

        assert result["state"] == "failed", result
        assert "Incomplete results: 1 of 3 shards failed" in str(result["error_message"])
        assert _delivered(run) == []


@pytest.mark.parametrize("source", ["elastic", "s3"])
def test_a_misspelt_setting_fails_the_run(manager: httpx.Client, run: str, source: str):
    result = _run(manager, run=run, kind=f"{source}_typo")

    assert result["state"] == "failed", result
    assert f"{source}_source: unknown setting request_timout" in str(result["error_message"])


class TestSql:
    def test_fractional_ids_below_zero_are_all_read(self, manager: httpx.Client, run: str):
        result = _run(manager, run=run, kind="sql_fractions")

        assert result["state"] == "completed", result
        got = sorted(float(row["n"]) for row in _delivered(run))
        assert got == [n - 0.5 for n in range(-4, 6)]

    def test_no_connection_is_left_open(self, manager: httpx.Client, run: str):
        from sqlalchemy import create_engine, text

        assert _run(manager, run=run, kind="sql_fractions")["state"] == "completed"
        query = text("SELECT count(*) FROM pg_stat_activity WHERE application_name = :run")
        engine = create_engine(DATABASE_URL)
        try:
            with engine.connect() as conn:
                deadline = time.time() + 5  # a closed session takes a moment to go
                while conn.execute(query, {"run": run}).scalar() and time.time() < deadline:
                    conn.rollback()  # pg_stat_activity is one snapshot per transaction
                    time.sleep(0.2)
                conn.rollback()
                assert conn.execute(query, {"run": run}).scalar() == 0
        finally:
            engine.dispose()

    def test_text_ids_are_refused(self, manager: httpx.Client, run: str):
        result = _run(manager, run=run, kind="sql_text")

        assert result["state"] == "failed", result
        assert "id_column 'n' must hold integers" in str(result["error_message"])


def test_an_id_with_url_characters_asks_for_itself(manager: httpx.Client, run: str):
    ids = ["A1", "A1#red", "A1?size=2", "100%25", "a b", "..", 7]
    result = _run(manager, run=run, kind="api", ids=ids)

    assert (result["state"], result["total_jobs"]) == ("completed", len(ids)), result
    for item in ids:
        log = httpx.get(
            f"{MOCK_URL}/gaps/{run}/{quote(str(item), safe='').replace('..', '%2E%2E')}", timeout=10
        ).json()
        assert len(log["requests"]) == 1, item


def test_an_s3_object_cut_short_is_read_again(manager: httpx.Client, run: str):
    result = _run(manager, "e2e_lossless_s3", run=run, records=[{"id": 1}])

    assert result["state"] == "completed", result
    [record] = _delivered(run)
    assert record == {"id": 1, "rows": 500, "calls": ["list", "get", "list", "get"]}
