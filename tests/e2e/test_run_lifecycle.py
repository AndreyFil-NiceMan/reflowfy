"""E2E: how a run is retried, resumed and ended, on a running stack.

Pipelines: ``tests/e2e/test_pipelines/run_lifecycle_pipelines.py``.

1. ``/retry-failed?error_type=`` requeues the jobs that error group counts, and with content
   dedup the retry leaves out the records already acknowledged; ``GET
   /executions/{id}/jobs/{job_id}`` is the job's row of the compact list;
2. a run resumed while its job is still running sends each record once, at the rate its
   plan saved;
3. a run that failed while planning leaves no job pending;
4. a run whose jobs were all deduplicated shows its checkpoint as completed;
5. a skip reason or an error holding text Postgres cannot store breaks no later read.

A schedule declared again after a manager restart is unit tested only
(``test_pipeline_scheduler_loop.py``): it needs two versions of the project's code.
"""

import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, MOCK_HTTP_URL
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_round2_fixes import _log_line

TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        assert http.get("/health").status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


@pytest.fixture
def run() -> str:
    return f"lifecycle-{uuid.uuid4().hex[:8]}"


def _start(api: httpx.Client, pipeline: str, **params: Any) -> str:
    (path,) = [
        p["run_path"] for p in api.get("/pipelines").json()["pipelines"] if p["name"] == pipeline
    ]
    response = api.post(path, params=params)
    assert response.status_code == 200, response.text
    return str(response.json()["execution_id"])


def _stats(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = api.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + 120
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(api, execution_id)
        if stats["state"] in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish: {stats}")


def _answers(run: str, record_id: int) -> List[int]:
    log = httpx.get(f"{MOCK_HTTP_URL}/gaps/{run}/{record_id}", timeout=10).json()["requests"]
    return [request["status"] for request in log]


def test_a_retry_by_error_type_sends_only_what_was_not_acknowledged(
    api: httpx.Client, run: str
) -> None:
    execution_id = _start(api, "e2e_run_dedup", run=run, refuse_once=3)
    assert _wait(api, execution_id)["state"] == "failed"
    assert [_answers(run, i) for i in range(1, 6)] == [[200], [200], [503], [], []]

    (group,) = api.get(f"/executions/{execution_id}/errors", params={"group": "error_type"}).json()
    assert group["count"] == 1
    (row,) = api.get(f"/executions/{execution_id}/jobs", params={"compact": "true"}).json()
    one = api.get(f"/executions/{execution_id}/jobs/{row['job_id']}")
    assert (one.status_code, one.json()) == (200, row)
    assert api.get(f"/executions/{execution_id}/jobs/{uuid.uuid4()}").status_code == 404

    retry = f"/executions/{execution_id}/retry-failed"
    for other in ("NoSuchError", ""):  # "": the jobs without a type
        assert api.post(retry, params={"error_type": other}).json()["requeued"] == 0
    # force: the retry must not wait for the history sync, which is not what is tested here
    answer = api.post(retry, params={"error_type": group["error_type"], "force": "true"})
    assert answer.json()["requeued"] == 1, answer.text

    assert _wait(api, execution_id)["state"] == "completed"
    # Records 1 and 2 were sent a second time.
    assert [_answers(run, i) for i in range(1, 6)] == [[200], [200], [503, 200], [200], [200]]
    job = api.get(f"/executions/{execution_id}/jobs/{row['job_id']}").json()
    assert (job["stats"]["records_output"], job["stats"]["records_deduplicated"]) == (3, 2)


def test_a_run_resumed_while_its_job_runs_sends_each_record_once(
    api: httpx.Client, run: str
) -> None:
    execution_id = _start(api, "e2e_run_slow", run=run, jobs=3, seconds=4)
    deadline = time.time() + 60
    while _stats(api, execution_id)["jobs_running"] == 0:
        assert time.time() < deadline, "no job started"
        time.sleep(0.2)

    assert api.post(f"/executions/{execution_id}/pause").status_code == 200
    assert api.post(f"/executions/{execution_id}/resume").status_code == 200

    # define_rate_limit cannot be asked again: the resume failed on its KeyError.
    stats = _wait(api, execution_id)
    assert stats["state"] == "completed", stats
    assert [_answers(run, i) for i in range(1, 4)] == [[200], [200], [200]]


def test_a_run_that_fails_while_planning_leaves_no_job_pending(api: httpx.Client, run: str) -> None:
    execution_id = _start(api, "e2e_run_broken_plan", run=run)

    stats = _wait(api, execution_id)

    assert stats["state"] == "failed", stats
    assert (stats["jobs_pending"], stats["jobs_cancelled"]) == (0, 1000), stats
    assert _log_line("unstarted_jobs_cancelled", execution_id)["jobs_cancelled"] == 1000


def test_a_deduplicated_run_shows_its_checkpoint_completed(api: httpx.Client, run: str) -> None:
    assert _wait(api, _start(api, "e2e_run_dedup", run=run))["state"] == "completed"

    stats = _wait(api, _start(api, "e2e_run_dedup", run=run))

    assert (stats["state"], stats["deduplicated_jobs"]) == ("completed", 1), stats
    assert [c["state"] for c in stats["checkpoints"]] == ["completed"], stats


def test_text_postgres_cannot_store_breaks_no_later_read(api: httpx.Client, run: str) -> None:
    """Every `->>` on such a job's stats raised: the run could not even be settled."""
    execution_id = _start(api, "e2e_run_odd_text", run=run)

    stats = _wait(api, execution_id)

    assert (stats["state"], stats["jobs_completed"], stats["jobs_failed"]) == ("failed", 1, 1)
    grouped = api.get(f"/executions/{execution_id}/errors", params={"group": "error_type"})
    assert [g["count"] for g in grouped.json()] == [1], grouped.text
    jobs = api.get(f"/executions/{execution_id}/jobs").json()
    (dropped,) = [j for j in jobs if j["state"] == "completed"]
    (failed,) = [j for j in jobs if j["state"] == "failed"]
    assert dropped["stats"]["skip_reason"] == "cut emoji ? and "
    assert "cut emoji ? and " in failed["error_message"]
