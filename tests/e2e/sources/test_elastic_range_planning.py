"""E2E: how ``window_mode="range"`` windows are planned, on a real Elasticsearch.

A numeric or date first sort key is planned from histogram counts (a few aggregation
requests); a keyword one falls back to the scan of every document's sort key. Whatever
the plan, every document must reach the mock webhook exactly once. The skewed index
(most documents in one second of a year) checks that the histogram plan splits its
dense bucket again instead of handing one job most of the index.

Needs the E2E stack (manager, Elasticsearch with the seeded ``e2e-test-events``, the
mock HTTP server): ``./scripts/run_e2e_tests.sh --test-file <this file>``.
"""

import os
import time

import httpx
import pytest

from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
MOCK_HTTP_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091").replace("/webhook", "")


@pytest.fixture(scope="module")
def client():
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


SKEW_INDEX = "e2e-range-skew"


@pytest.fixture(scope="module")
def skewed_index():
    """300 docs by @timestamp: 240 within one second, 60 spread over a year.

    The planner's first histogram has ~10-minute buckets, so the dense second is one
    bucket of 240 docs, far over docs_per_job=20: only splitting it again (a refining
    round) gives the run its ~15 jobs instead of a few big ones.
    """
    from elasticsearch import Elasticsearch, helpers

    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    try:
        es.options(ignore_status=404).indices.delete(index=SKEW_INDEX)
        es.indices.create(
            index=SKEW_INDEX,
            mappings={
                "properties": {
                    "@timestamp": {"type": "date"},
                    "score": {"type": "double"},  # the same skew, as decimal seconds
                    "n": {"type": "long"},
                }
            },
            settings={"number_of_shards": 1, "number_of_replicas": 0},
        )
        t0 = 1_700_000_000_000
        stamps = [t0 + i * 4 for i in range(240)]  # one second
        stamps += [t0 - k * 525_600_000 for k in range(1, 61)]  # back over a year
        helpers.bulk(
            es,
            (
                {"_index": SKEW_INDEX, "_source": {"@timestamp": ts, "score": ts / 1000, "n": i}}
                for i, ts in enumerate(stamps)
            ),
            refresh=True,
        )
        yield len(stamps)
        es.options(ignore_status=404).indices.delete(index=SKEW_INDEX)
    finally:
        es.close()


class TestElasticRangeWindows:
    """window_mode="range": value-range windows, each job with its own PIT.

    Sorting on ``user_id`` (an integer cycling 1-100, 5 docs per value over 500 docs)
    puts equal values on every window boundary; the windows are cut from histogram
    counts. ``event_type`` is a keyword, so its windows come from the scan of the sort
    keys. All docs must still arrive exactly once.
    """

    def _run_and_count(self, client, params) -> dict:
        health = httpx.get(f"{MOCK_HTTP_URL}/health", timeout=5.0)
        assert health.status_code == 200, f"mock HTTP server at {MOCK_HTTP_URL}: {health}"

        httpx.delete(f"{MOCK_HTTP_URL}/reset", timeout=5.0)
        response = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_elastic_range_windows_test",
                "runtime_params": params,
            },
        )
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        stats = {}
        start = time.time()
        while time.time() - start < 180:
            stats = client.get(f"/executions/{execution_id}/stats").json()
            if stats.get("state") in ("completed", "failed"):
                break
            time.sleep(POLL_INTERVAL)
        assert stats.get("state") == "completed", f"Expected completed, got {stats}"
        assert stats["jobs_failed"] == 0
        return stats

    def _delivered(self, expected: int) -> int:
        mock = {}
        deadline = time.time() + 15
        while time.time() < deadline:
            mock = httpx.get(f"{MOCK_HTTP_URL}/stats", timeout=10.0).json()
            if mock.get("total_records", 0) >= expected:
                break
            time.sleep(POLL_INTERVAL)
        return mock.get("total_records", 0)

    @pytest.mark.parametrize("sort_field", ["user_id", "event_type"], ids=["histogram", "scan"])
    def test_range_windows_deliver_every_doc_exactly_once(self, client, sort_field):
        from elasticsearch import Elasticsearch

        es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
        try:
            expected = es.count(index="e2e-test-events")["count"]
        finally:
            es.close()
        assert expected >= 200, f"needs the seeded index, got {expected} docs"

        stats = self._run_and_count(client, {"sort_field": sort_field})

        assert stats["total_jobs"] >= 2, "range mode should fan out into several jobs"
        assert self._delivered(expected) == expected, f"expected {expected} records exactly once"

    @pytest.mark.parametrize(
        "sort_field,order",
        [("@timestamp", "asc"), ("score", "desc")],
        ids=["date-asc", "double-desc"],
    )
    def test_a_skewed_date_index_still_gets_jobs_near_docs_per_job(
        self, client, skewed_index, sort_field, order
    ):
        stats = self._run_and_count(
            client,
            {"index": SKEW_INDEX, "sort_field": sort_field, "order": order, "docs_per_job": 20},
        )

        assert (
            stats["total_jobs"] >= 12
        ), f"the dense second was not split: {stats['total_jobs']} jobs"
        assert self._delivered(skewed_index) == skewed_index
