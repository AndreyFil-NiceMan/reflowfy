"""Review 32, part H, over Kafka and real workers.

Pipelines: ``pipelines/dist_review32_h_pipelines.py``.

1. a source raising ``SourceError(source_type, message)`` with no ``original_error`` fails
   the worker's job with that ``SourceError``, which ``job_retry`` retries (it used to be a
   ``TypeError``, never retried);
2. ``define_jobs`` returning record dicts fails planning on the manager saying how to make
   one job, in words (no ``[records]``, which Rich swallowed in ``reflowfy test``);
3. a step built with an option nothing is close to fails the worker's job listing the
   options the step takes, or saying it takes none;
4. ``window_mode="range"`` with no sort, or ``_doc`` first, fails planning naming what it
   got (needs Elasticsearch: ``E2E_DIST_ES=1``);
5. (chaos) a run sent to the public API while the manager is down answers 502 with the
   error and no ``execution_id`` — nothing was created under the id the API picked. It
   stops the manager (``E2E_DIST_STOP_MANAGER_CMD`` / ``E2E_DIST_START_MANAGER_CMD``,
   default the local stack's ``docker stop`` / ``docker start``), so it runs with the
   other manager chaos tests, one at a time.
"""

import os
import subprocess
import time
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.conftest import MANAGER_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
STOP_MANAGER_CMD = os.getenv(
    "E2E_DIST_STOP_MANAGER_CMD", "docker stop -t 5 reflofy-e2e-reflow-manager"
)
START_MANAGER_CMD = os.getenv(
    "E2E_DIST_START_MANAGER_CMD", "docker start reflofy-e2e-reflow-manager"
)
TERMINAL = ("completed", "failed", "cancelled")

Params = Callable[..., Dict[str, Any]]


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Dict[str, Any]:
    """Run a one-job pipeline on the workers; its job row, in ``state``."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return job


def _planning_failed(manager: Manager, pipeline: str, params: Dict[str, Any]) -> str:
    """Run a pipeline whose planning must fail on the manager; the execution's error."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "failed", stats
    assert manager.jobs(execution) == [], "a job was planned"
    return str(stats.get("error_message") or "")


# --------------------------------------------------------------------------------
# 1. SourceError with no original_error
# --------------------------------------------------------------------------------


def test_a_source_error_without_original_error_fails_the_workers_job_and_is_retried(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _one_job(manager, "dist_r32h_source_error", params(), "failed")

    stats: Dict[str, Any] = job["stats"] or {}
    message = job["error_message"] or ""
    # A TypeError (the missing original_error) took its place: not retried, counted so.
    assert "raised SourceError: Source 'dist_r32h_api' error: HTTP 500" in message, job
    assert stats["error_type"] == "SourceError", stats
    assert [e["type"] for e in stats["error_history"]] == ["SourceError", "SourceError"], stats
    assert stats["retry_count"] == 1, stats
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. define_jobs returning records
# --------------------------------------------------------------------------------


def test_define_jobs_returning_records_fails_planning_saying_how_to_make_one_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    message = _planning_failed(manager, "dist_r32h_plan_records", params())

    assert "define_jobs of pipeline 'dist_r32h_plan_records' raised TypeError" in message
    assert (
        "each element must be one job: a list of records or a BaseSource, got dict. "
        "Wrap records with chunk(records, size=N), or put them in a list of one element "
        "for a single job."
    ) in message, message
    assert "[records]" not in message, message
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 3. an option nothing is close to
# --------------------------------------------------------------------------------


def test_an_option_far_from_any_fails_the_workers_job_listing_what_the_step_takes(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _one_job(manager, "dist_r32h_option_hint", params(scenario="far"), "failed")

    message = job["error_message"] or ""
    assert "transformation 'dist_r32h_scale': " in message, job
    assert "; it takes factor" in message, job
    assert "did you mean" not in message, job
    assert sink.ids(channel) == []


def test_an_option_given_to_a_step_without_options_says_it_takes_none_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _one_job(manager, "dist_r32h_option_hint", params(scenario="none"), "failed")

    message = job["error_message"] or ""
    assert "transformation 'dist_r32h_plain': " in message, job
    assert "got an unexpected keyword argument 'factor'; it takes no options" in message, job
    assert sink.ids(channel) == []


def test_the_option_it_takes_builds_the_step_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _one_job(manager, "dist_r32h_option_hint", params(), "completed")

    assert_exactly_once(sink, channel, [3])


# --------------------------------------------------------------------------------
# 4. range windows whose first sort key is not a field
# --------------------------------------------------------------------------------

RANGE_NEEDS = 'window_mode="range" needs base_query["sort"] to start with a field'


@pytest.mark.needs_es
def test_range_windows_without_a_sort_fail_planning_saying_no_sort(
    manager: Manager, sink: Sink, channel: str, es_params: Params
) -> None:
    message = _planning_failed(manager, "dist_r32h_es_sort", es_params(scenario="nosort"))

    assert RANGE_NEEDS in message, message
    assert "(no sort)" in message, message
    assert sink.ids(channel) == []


@pytest.mark.needs_es
def test_range_windows_sorted_by_doc_fail_planning_naming_the_key(
    manager: Manager, sink: Sink, channel: str, es_params: Params
) -> None:
    message = _planning_failed(manager, "dist_r32h_es_sort", es_params(scenario="doc"))

    assert RANGE_NEEDS in message, message
    assert "(got '_doc')" in message, message
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 5. the manager down: a 502 naming no execution
# --------------------------------------------------------------------------------


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _shell(cmd: str) -> None:
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, f"{cmd!r} failed: {result.stderr or result.stdout}"


def _manager_serves() -> None:
    deadline = time.time() + 180
    while time.time() < deadline:
        try:
            if httpx.get(f"{MANAGER_URL}/health", timeout=3).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(2)
    raise AssertionError("manager did not come back within 180s")


def _executions_of(manager: Manager, pipeline: str) -> List[str]:
    response = manager.http.get("/executions", params={"pipeline": pipeline, "limit": 500})
    assert response.status_code == 200, response.text
    return [str(r["execution_id"]) for r in response.json()]


def _started_by_this_test(
    manager: Manager, pipeline: str, before: List[str], run: str, parent: str = ""
) -> List[str]:
    """Executions of ``pipeline`` created since ``before`` that belong to this test: its
    ``run`` param, or ``parent`` as their parent. Other tests run the same pipelines at
    the same time (``-n 12 --dist load``), so a plain before/after count races them."""
    mine = []
    for execution in set(_executions_of(manager, pipeline)) - set(before):
        stats = manager.stats(execution)
        if (stats.get("runtime_params") or {}).get("run") == run or (
            parent and stats.get("parent_execution_id") == parent
        ):
            mine.append(execution)
    return mine


@pytest.mark.chaos
def test_a_run_sent_while_the_manager_is_down_is_a_502_naming_no_execution(
    manager: Manager, sink: Sink, channel: str, params: Params, api: httpx.Client
) -> None:
    listed = api.get("/pipelines").json()["pipelines"]
    run_path = str(next(p["run_path"] for p in listed if p["name"] == "dist_r32h_option_hint"))
    before = _executions_of(manager, "dist_r32h_option_hint")

    _shell(STOP_MANAGER_CMD)
    try:
        response = api.post(run_path, params=params())
    finally:
        _shell(START_MANAGER_CMD)
        _manager_serves()

    assert response.status_code == 502, response.text
    detail = response.json()["detail"]
    # The API never reached the manager, yet a 502 named the id it had picked, whose
    # /status then answered 404.
    assert "execution_id" not in detail, detail
    assert detail["error"].startswith("ReflowManager HTTP error: "), detail
    assert "could not be asked" not in detail["error"], detail
    assert _started_by_this_test(manager, "dist_r32h_option_hint", before, channel) == []
    assert sink.ids(channel) == []
