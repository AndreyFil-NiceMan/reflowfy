"""E2E: review 32, part H, on a running stack (local mode).

Pipelines: ``tests/e2e/test_pipelines/review32_h_pipelines.py`` (and ``e2e_gb_elastic`` of
``gaps_b_pipelines.py``). They send to the mock API's ``/gaps/{run}/{name}``.

1. a source raising ``SourceError(source_type, message)`` with no ``original_error`` fails
   with that ``SourceError``, which ``job_retry`` retries: it used to raise a ``TypeError``
   in its place, which is never retried;
2. ``define_jobs`` returning record dicts fails planning saying how to make one job, in
   words (the hint said ``[records]``, which Rich swallowed in ``reflowfy test``);
3. a step built with an option nothing is close to fails the job listing the options the
   step takes, or saying it takes none;
4. ``window_mode="range"`` with ``_doc`` as the first sort key fails planning naming the
   key it got (the no-sort case: ``test_round3_fixes.py``).
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager(check_reflow_manager: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30) as client:
        yield client


def _run_key(name: str) -> str:
    return f"r32h-{name}-{uuid.uuid4().hex[:8]}"


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _finished(
    manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str
) -> Dict[str, Any]:
    """Run ``pipeline`` to its end in ``state``; its stats."""
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    execution_id = str(resp.json()["execution_id"])
    deadline = time.time() + MAX_WAIT
    while True:
        stats: Dict[str, Any] = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            break
        assert time.time() < deadline, f"{execution_id} did not finish in {MAX_WAIT}s"
        time.sleep(POLL_INTERVAL)
    assert stats["state"] == state, stats
    stats["execution_id"] = execution_id
    return stats


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


# ---------------------------------------------------------------------------
# 1. SourceError with no original_error
# ---------------------------------------------------------------------------


def test_a_source_error_without_original_error_is_the_jobs_error_and_is_retried(
    manager: httpx.Client,
) -> None:
    run = _run_key("srcerr")

    stats = _finished(manager, "e2e_r32h_source_error", {"run": run}, "failed")

    (job,) = _jobs(manager, stats["execution_id"])
    job_stats: Dict[str, Any] = job["stats"] or {}
    message = job["error_message"] or ""
    # SourceError("e2e_r32h_api", "HTTP 500") raised a TypeError (a missing argument),
    # which job_retry never retries: one run, counted as TypeError.
    assert "raised SourceError: Source 'e2e_r32h_api' error: HTTP 500" in message, job
    assert job_stats["error_type"] == "SourceError", job_stats
    assert [e["type"] for e in job_stats["error_history"]] == ["SourceError", "SourceError"]
    assert job_stats["retry_count"] == 1, job_stats
    assert _gaps(run, "source_error") == []


# ---------------------------------------------------------------------------
# 2. define_jobs returning records
# ---------------------------------------------------------------------------


def test_define_jobs_returning_records_fails_planning_saying_how_to_make_one_job(
    manager: httpx.Client,
) -> None:
    run = _run_key("plan")

    stats = _finished(manager, "e2e_r32h_plan_records", {"run": run}, "failed")

    message = str(stats.get("error_message") or "")
    assert "define_jobs of pipeline 'e2e_r32h_plan_records' raised TypeError" in message, stats
    assert (
        "each element must be one job: a list of records or a BaseSource, got dict. "
        "Wrap records with chunk(records, size=N), or put them in a list of one element "
        "for a single job."
    ) in message, stats
    assert "[records]" not in message, stats
    assert _jobs(manager, stats["execution_id"]) == []
    assert _gaps(run, "plan_records") == []


# ---------------------------------------------------------------------------
# 3. an option nothing is close to
# ---------------------------------------------------------------------------


def test_an_option_far_from_any_fails_the_job_listing_what_the_step_takes(
    manager: httpx.Client,
) -> None:
    run = _run_key("far")

    stats = _finished(manager, "e2e_r32h_option_hint", {"run": run, "scenario": "far"}, "failed")

    (job,) = _jobs(manager, stats["execution_id"])
    message = job["error_message"] or ""
    assert "transformation 'e2e_r32h_scale': " in message, job
    assert "; it takes factor" in message, job
    assert "did you mean" not in message, job
    assert _gaps(run, "option_hint") == []


def test_an_option_given_to_a_step_without_options_says_it_takes_none(
    manager: httpx.Client,
) -> None:
    run = _run_key("none")

    stats = _finished(manager, "e2e_r32h_option_hint", {"run": run, "scenario": "none"}, "failed")

    (job,) = _jobs(manager, stats["execution_id"])
    message = job["error_message"] or ""
    assert "transformation 'e2e_r32h_plain': " in message, job
    assert "got an unexpected keyword argument 'factor'; it takes no options" in message, job
    assert _gaps(run, "option_hint") == []


def test_the_option_it_takes_builds_the_step_and_the_record_arrives(
    manager: httpx.Client,
) -> None:
    run = _run_key("ok")

    _finished(manager, "e2e_r32h_option_hint", {"run": run}, "completed")

    assert [r["body"]["value"] for r in _gaps(run, "option_hint")] == [6]


# ---------------------------------------------------------------------------
# 4. range windows sorted by _doc
# ---------------------------------------------------------------------------


@pytest.fixture
def es_index() -> Iterator[str]:
    """An index of 20 documents with a keyword ``k``; deleted after."""
    from elasticsearch import Elasticsearch, helpers

    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    index = f"e2e-r32h-{uuid.uuid4().hex[:10]}"
    es.indices.create(
        index=index,
        mappings={"properties": {"k": {"type": "keyword"}}},
        settings={"number_of_shards": 1, "number_of_replicas": 0},
    )
    try:
        docs = ({"_index": index, "_source": {"k": f"v{i:02d}"}} for i in range(20))
        helpers.bulk(es, docs, refresh=True)
        yield index
    finally:
        es.options(ignore_status=404).indices.delete(index=index)
        es.close()


def test_range_windows_sorted_by_doc_fail_planning_naming_the_key(
    manager: httpx.Client, es_index: str
) -> None:
    run = _run_key("docsort")

    stats = _finished(
        manager,
        "e2e_gb_elastic",
        {"run": run, "index": es_index, "sort_field": "_doc", "docs_per_job": 10},
        "failed",
    )

    message = str(stats.get("error_message") or "")
    assert 'window_mode="range" needs base_query["sort"] to start with a field' in message
    # It said only that a field was needed, not what it had been given.
    assert "(got {'_doc': 'asc'})" in message, message
    assert _jobs(manager, stats["execution_id"]) == []
    assert _gaps(run, "es") == []
