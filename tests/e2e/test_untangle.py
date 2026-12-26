"""Behaviour that the untangling of the framework fixed on its way, in local mode.

The pipelines, and what each is for: ``test_pipelines/untangle_pipelines.py``. The same runs
over Kafka and real workers: ``tests/e2e_distributed/test_untangle.py``.
"""

import math
import os
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.clickhouse_history import wait_until_copied
from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, MOCK_HTTP_URL
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")

pytestmark = pytest.mark.usefixtures("check_reflow_manager")


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


def _run(pipeline: str, **params: Any) -> str:
    response = httpx.post(
        f"{REFLOW_MANAGER_URL}/run",
        json={"pipeline_name": pipeline, "runtime_params": params},
        timeout=60,
    )
    assert response.status_code == 202, response.text
    return str(response.json()["execution_id"])


def _received(run: str) -> List[int]:
    """The IDs the mock server was sent under ``run``, each as often as it arrived."""
    base = MOCK_HTTP_URL.removesuffix("/webhook")
    got = httpx.get(f"{base}/items/{run}", timeout=10).json()["received"]
    return sorted(int(r["item_id"]) for r in got)


def _wait_for(what: Callable[[], Any], seconds: float = 60) -> Any:
    deadline = time.time() + seconds
    while time.time() < deadline:
        if found := what():
            return found
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"not within {seconds} s")


def _in_hand(api: httpx.Client, execution_id: str) -> bool:
    return any(job["state"] == "running" for job in _jobs(api, execution_id))


def _cancel(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    """Cancel the run; its job, once it has ended."""
    assert api.post(f"/executions/{execution_id}/cancel").status_code == 200
    _wait_for(lambda: not _in_hand(api, execution_id))
    [job] = _jobs(api, execution_id)
    return job


def _jobs(api: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    return list(api.get(f"/executions/{execution_id}/jobs").json())


@pytest.mark.parametrize("kind", ["elastic", "mock", "twin"])
def test_a_projects_own_subclass_of_a_source_is_cut_into_jobs(
    api, wait_for_pipeline_completion, kind
):
    execution_id = _run("e2e_untangle_sources", kind=kind)
    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "completed", stats

    if kind == "elastic":
        counted = httpx.get(f"{ELASTICSEARCH_URL}/e2e-test-events/_count", timeout=10).json()
        records, jobs = counted["count"], math.ceil(counted["count"] / 100)
        # The page size was a template: every job got the number.
        sizes = {job["job_payload"]["source"]["config"]["size"] for job in _jobs(api, execution_id)}
        assert sizes == {40}
    else:
        records, jobs = 25, 3
    assert (stats["total_jobs"], stats["records_in"]) == (jobs, records), stats


def test_a_source_that_resolves_to_nothing_fails_the_job_and_names_the_class(
    api, wait_for_pipeline_completion
):
    execution_id = _run("e2e_untangle_sources", kind="forgetful")
    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "failed", stats
    [job] = _jobs(api, execution_id)
    assert "ForgetfulElastic" in job["error_message"], job
    assert "No valid configuration resolved" in job["error_message"], job


def test_a_parked_job_keeps_the_optional_destination_an_earlier_slice_lost(
    api, wait_for_pipeline_completion
):
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    execution_id = _run("e2e_untangle_parked", run=run)
    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "completed", stats

    [job] = _jobs(api, execution_id)
    assert job["stats"]["record_rate_parks"] >= 1, job["stats"]
    assert job["stats"]["destinations_failed_optional"] == 1, job["stats"]
    assert _received(run) == list(range(1, 15))  # once each
    ids = _received(f"{run}-copy")
    assert ids and ids == list(range(ids[0], 15)) and ids[0] > 1  # the later slices only


def test_a_drop_without_a_reason_and_a_failed_hook_read_the_same_everywhere(
    api, wait_for_pipeline_completion
):
    execution_id = _run("e2e_untangle_ends")
    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "completed", stats
    [job] = _jobs(api, execution_id)
    assert job["stats"]["skip_reason"] == "no reason given", job["stats"]

    # The history counts the job as the metric does, and lists the run though its hook failed.
    wait_until_copied([execution_id])
    wait_until_copied([job["job_id"]], "job_outcomes", "job_id")
    [attempt] = api.get(f"/analytics/jobs/{job['job_id']}").json()["attempts"]
    assert attempt["outcome"] == "skipped", attempt
    listed = api.get("/analytics/executions", params={"pipeline": "e2e_untangle_ends"}).json()
    assert execution_id in [run["execution_id"] for run in listed["executions"]]

    deadline = time.time() + 60
    while not stats["hooks_finished_at"] and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        stats = api.get(f"/executions/{execution_id}/stats").json()
    assert stats["hooks_fired_at"] and stats["hooks_finished_at"], stats
    for error in (stats["hook_error"], stats["hooks"]["error"]):
        assert "postgresql://hooks:***@db.invalid/x" in error and "hunter2" not in error


@pytest.mark.parametrize("how", ["hook_raises", "hook_exits", "hook_hangs"])
def test_an_on_record_sent_that_fails_never_fails_the_write(api, wait_for_pipeline_completion, how):
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    stats = wait_for_pipeline_completion(_run("e2e_untangle_mistakes", run=run, how=how))
    assert (stats["state"], stats["records_out"]) == ("completed", 3), stats
    assert _received(run) == [1, 2, 3]  # once each: no retry


@pytest.mark.parametrize(
    "how, told",
    [
        ("headers", "record 1 of 3 must map str to str"),
        ("endless", "append without bound"),
        ("kafka", "Failed to send to topic 'e2e-untangle': record 1 of 3"),
    ],
)
def test_a_mistake_only_the_job_can_tell_fails_it_with_what_is_wrong(
    api, wait_for_pipeline_completion, how, told
):
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    execution_id = _run("e2e_untangle_mistakes", run=run, how=how)
    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "failed", stats
    [job] = _jobs(api, execution_id)
    assert told in job["error_message"], job


def test_a_name_that_no_run_or_schedule_has_is_a_404_through_the_api(api):
    """The manager says what is unknown, and the API passes its answer on."""
    for method, path, name in (
        ("GET", "/schedules/no_such_pipeline", "no_such_pipeline"),
        ("GET", "/executions/no-such-run/errors/page", "no-such-run"),
    ):
        answer = api.request(method, path)
        assert answer.status_code == 404 and name in answer.text, answer.text


def test_the_records_left_by_an_earlier_run_go_where_the_hook_now_sends_them(
    api, wait_for_pipeline_completion
):
    """The hook is asked again for the records left and answers a router, which leaves one out:
    only what it routed is claimed, so the third run asks about the other again."""
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    for last, known, skipped in ((3, 0, 0), (6, 3, 1), (6, 5, 1)):
        stats = wait_for_pipeline_completion(_run("e2e_untangle_overlap", run=run, last=last))
        assert stats["state"] == "completed", stats
        counts = (stats["records_deduplicated"], stats["records_skipped"])
        assert counts == (known, skipped), stats
    assert (_received(run), _received(f"{run}-left")) == ([1, 2, 3], [4, 6])


def test_a_job_that_fails_after_its_run_was_cancelled_is_not_retried(api):
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    execution_id = _run("e2e_untangle_overlap", run=run, how="retry")
    _wait_for(lambda: _in_hand(api, execution_id))
    job = _cancel(api, execution_id)
    assert (job["state"], job["stats"].get("retry_count", 0)) == ("failed", 0), job
    assert "the lookup was cut off" in job["error_message"], job


def test_a_cancelled_run_waits_for_no_other_runs_records(api, wait_for_pipeline_completion):
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    holder = _run("e2e_untangle_overlap", run=run, how="hold")
    _wait_for(lambda: _received(run))  # sent, and its job goes on for ten seconds
    late = _run("e2e_untangle_overlap", run=run, how="late")
    _wait_for(lambda: _in_hand(api, late))
    job = _cancel(api, late)
    assert job["state"] == "cancelled", job
    assert wait_for_pipeline_completion(holder)["state"] == "completed"
    assert _received(run) == [1, 2, 3]


def test_a_limited_job_whose_run_is_cancelled_during_a_send_is_not_parked_again(api):
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    execution_id = _run("e2e_untangle_slow_park", run=run)
    _wait_for(lambda: _received(run))
    job = _cancel(api, execution_id)
    assert job["state"] == "cancelled", job
    assert "7 of its records were not sent" in job["error_message"], job
    assert _received(run) == [1]


def test_a_step_that_asks_for_a_wait_is_retried_after_it(api, wait_for_pipeline_completion):
    """``job_retry`` would wait one second; the error, a class inside another, asks for four."""
    run = f"untangle-{uuid.uuid4().hex[:10]}"
    execution_id = _run("e2e_untangle_overlap", run=run, how="cut")

    def wait_asked() -> Any:
        return [
            wait
            for job in _jobs(api, execution_id)
            if (wait := (job["stats"] or {}).get("retry_in_seconds"))
        ]

    assert _wait_for(wait_asked) == [4]
    stats = wait_for_pipeline_completion(execution_id)
    assert stats["state"] == "completed", stats
    [job] = _jobs(api, execution_id)
    assert job["stats"]["retry_count"] == 1, job
    assert _received(run) == [1, 2, 3]
