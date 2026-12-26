"""E2E: how ``window_mode="range"`` windows are planned, on a real Elasticsearch.

A numeric or date first sort key is planned from histogram counts (a few aggregation
requests); a keyword one falls back to the scan of every document's sort key. Whatever
the plan, every document must reach the mock webhook exactly once. The skewed index
(most documents in one second of a year) checks that the histogram plan splits its
dense bucket again instead of handing one job most of the index.

Needs the E2E stack (manager, Elasticsearch with the seeded ``e2e-test-events``, the
mock HTTP server): ``./scripts/run_e2e_tests.sh --test-file <this file>``.
"""

import json
import os
import time
from collections import Counter
from typing import Any, Dict, Tuple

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
                    "refunded": {"type": "long"},  # in no document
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


class TestRangeWindowPlanning:
    """window_mode="range": value-range windows, each job with its own PIT.

    Sorting on ``user_id`` (an integer cycling 1-100, 5 docs per value over 500 docs)
    puts equal values on every window boundary; the windows are cut from histogram
    counts. ``event_type`` is a keyword, so its windows come from the scan of the sort
    keys. All docs must still arrive exactly once.
    """

    def _run(self, client, params) -> Tuple[str, Dict[str, Any]]:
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
        return execution_id, stats

    def _assert_each_doc_delivered_once(self, index: str) -> None:
        """The webhook received exactly the index's documents: each once, none missing."""
        from elasticsearch import Elasticsearch, helpers

        es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
        try:
            want = Counter(
                json.dumps(h["_source"], sort_keys=True) for h in helpers.scan(es, index=index)
            )
        finally:
            es.close()
        got: Counter = Counter()
        deadline = time.time() + 15
        while time.time() < deadline:
            total = httpx.get(f"{MOCK_HTTP_URL}/stats", timeout=10.0).json()["total_records"]
            if total >= sum(want.values()):
                break
            time.sleep(POLL_INTERVAL)
        offset = 0
        while True:
            page = httpx.get(
                f"{MOCK_HTTP_URL}/records", params={"limit": 500, "offset": offset}, timeout=10.0
            ).json()
            got.update(json.dumps(r["data"], sort_keys=True) for r in page["records"])
            offset += len(page["records"])
            if not page["records"] or offset >= page["total"]:
                break
        assert got == want, (
            f"{sum(got.values())} delivered for {sum(want.values())} docs: "
            f"{sum((got - want).values())} extra, {sum((want - got).values())} missing"
        )

    @staticmethod
    def _plan_of(execution_id: str) -> Dict[str, Any]:
        """The manager's ``range_windows_planned`` log line for this execution, as shipped
        to the e2e Elasticsearch (``reflowfy-logs-*``): which planner ran, and its cost."""
        from elasticsearch import Elasticsearch

        query = {
            "bool": {
                "filter": [
                    {"match_phrase": {"event.action": "range_windows_planned"}},
                    {"match_phrase": {"execution_id": execution_id}},
                ]
            }
        }
        es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
        try:
            deadline = time.time() + 30  # the handler ships in batches
            while True:
                es.indices.refresh(index="reflowfy-logs-*", ignore_unavailable=True)
                hits = es.search(
                    index="reflowfy-logs-*", query=query, size=1, ignore_unavailable=True
                )["hits"]["hits"]
                if hits or time.time() > deadline:
                    break
                time.sleep(POLL_INTERVAL)
        finally:
            es.close()
        assert hits, f"no range_windows_planned log for execution {execution_id}"
        return hits[0]["_source"]

    @pytest.mark.parametrize(
        "sort_field,method,reason",
        [
            ("user_id", "histogram", None),
            ("event_type", "scan", "field type keyword"),
            # only purchases have an amount: the others are read by a job of their own
            ("amount", "histogram", None),
        ],
        ids=["histogram", "scan", "missing-values"],
    )
    def test_range_windows_deliver_every_doc_exactly_once(self, client, sort_field, method, reason):
        # ~1 doc in 6 is a purchase with an amount: smaller jobs keep that case windowed
        per_job = 20 if sort_field == "amount" else 60
        execution_id, stats = self._run(client, {"sort_field": sort_field, "docs_per_job": per_job})

        plan = self._plan_of(execution_id)
        assert (plan["method"], plan.get("fallback_reason")) == (method, reason), plan
        # field_caps, min/max, one histogram, the missing count, the check for arrays
        if method == "histogram":
            assert plan["requests"] == 5, plan
        assert (plan["missing_docs"] > 0) is (sort_field == "amount"), plan
        jobs = plan["windows"] + (1 if plan["missing_docs"] else 0)
        assert jobs == stats["total_jobs"] and plan["windows"] >= 2, (plan, stats)
        self._assert_each_doc_delivered_once("e2e-test-events")

    def test_a_sort_field_no_document_has_leaves_them_all_to_one_job(self, client, skewed_index):
        params = {"index": SKEW_INDEX, "sort_field": "refunded", "docs_per_job": 20}
        _, stats = self._run(client, params)

        assert (stats["total_jobs"], stats["records_in"]) == (1, skewed_index), stats
        self._assert_each_doc_delivered_once(SKEW_INDEX)

    @pytest.mark.parametrize(
        "sort_field,order",
        [("@timestamp", "asc"), ("score", "desc")],
        ids=["date-asc", "double-desc"],
    )
    def test_a_skewed_date_index_still_gets_jobs_near_docs_per_job(
        self, client, skewed_index, sort_field, order
    ):
        execution_id, stats = self._run(
            client,
            {"index": SKEW_INDEX, "sort_field": sort_field, "order": order, "docs_per_job": 20},
        )

        plan = self._plan_of(execution_id)
        assert plan["method"] == "histogram", plan
        # field_caps, min/max, the histogram, the missing count, then at least one round
        # splitting the dense bucket: without it the 240 docs of that second would be one
        # or two jobs.
        assert plan["requests"] >= 5, plan
        assert plan["windows"] == stats["total_jobs"] >= 12, (plan, stats)
        self._assert_each_doc_delivered_once(SKEW_INDEX)
