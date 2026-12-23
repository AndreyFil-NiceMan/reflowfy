"""How a run is retried, resumed and ended, over Kafka and real workers.

Pipelines: ``pipelines/dist_run_lifecycle_pipelines.py``.
"""

import time
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest

from tests.e2e_distributed.helpers import API_URL, Manager, Sink, assert_exactly_once
from tests.e2e_distributed.test_round2_fixes import _log_line

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        yield http


def test_a_retry_by_error_type_sends_only_what_was_not_acknowledged(
    manager: Manager, api: httpx.Client, sink: Sink, channel: str, params: Params
) -> None:
    sink.rules(channel, record_fail_once_ids=[3])
    execution = manager.run("dist_run_dedup", params(count=5))
    assert manager.wait(execution)["state"] == "failed"
    assert sink.ids(channel) == [1, 2]

    (group,) = api.get(f"/executions/{execution}/errors", params={"group": "error_type"}).json()
    (row,) = api.get(f"/executions/{execution}/jobs", params={"compact": "true"}).json()
    assert api.get(f"/executions/{execution}/jobs/{row['job_id']}").json() == row
    answer = api.post(
        f"/executions/{execution}/retry-failed",
        # force: the retry must not wait for the history sync, which is not tested here
        params={"error_type": group["error_type"], "force": "true"},
    )
    assert answer.json()["requeued"] == group["count"] == 1, answer.text

    assert manager.wait(execution)["state"] == "completed"
    assert_exactly_once(sink, channel, range(1, 6))
    (job,) = manager.jobs(execution)
    assert job["stats"]["records_deduplicated"] == 2, job


def test_a_local_run_stays_local_when_resumed(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    """The manager of a distributed deployment sent the rest of it to the workers."""
    execution = manager.run("dist_run_slow", params(jobs=4, seconds=3), mode="local")
    deadline = time.time() + 60
    while manager.stats(execution)["jobs_running"] == 0:
        assert time.time() < deadline, "no job started"
        time.sleep(0.2)
    manager.post(f"/executions/{execution}/pause").raise_for_status()
    manager.post(f"/executions/{execution}/resume").raise_for_status()

    stats = manager.wait(execution)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(1, 5))
    hosts = {batch["meta"]["query"]["host"][0] for batch in sink.batches(channel)}
    assert len(hosts) == 1, hosts  # the manager ran every job


def test_a_paused_run_resumes_at_the_rate_its_plan_saved(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    """define_rate_limit reads a key only planning adds: the resume failed on its KeyError
    and the run stayed `running` with nothing driving it."""
    execution = manager.run("dist_run_slow", params(jobs=30, seconds=1))
    manager.wait_jobs(execution, at_least=1)
    manager.post(f"/executions/{execution}/pause").raise_for_status()
    time.sleep(2)  # the loop looks at the state about once a second
    manager.post(f"/executions/{execution}/resume").raise_for_status()

    stats = manager.wait(execution)
    assert stats["state"] == "completed", stats
    assert stats["rate_limit"] == 6000, stats
    assert_exactly_once(sink, channel, range(1, 31))


def test_a_run_that_fails_while_planning_leaves_no_job_pending(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_run_broken_plan", params())

    stats = manager.wait(execution)

    assert stats["state"] == "failed", stats
    assert (stats["jobs_pending"], stats["jobs_cancelled"]) == (0, 1000), stats
    assert _log_line("unstarted_jobs_cancelled", execution)["jobs_cancelled"] == 1000
    assert sink.ids(channel) == []


def test_a_deduplicated_run_shows_its_checkpoint_completed(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    assert manager.wait(manager.run("dist_run_dedup", params()))["state"] == "completed"

    stats = manager.wait(manager.run("dist_run_dedup", params()))

    assert (stats["state"], stats["deduplicated_jobs"]) == ("completed", 1), stats
    assert [c["state"] for c in stats["checkpoints"]] == ["completed"], stats
    assert_exactly_once(sink, channel, range(1, 6))


def test_text_postgres_cannot_store_breaks_no_later_read(
    manager: Manager, api: httpx.Client, params: Params
) -> None:
    """Every `->>` on such a job's stats raised: the run could not even be settled."""
    execution = manager.run("dist_run_odd_text", params())

    stats = manager.wait(execution)

    assert (stats["state"], stats["jobs_completed"], stats["jobs_failed"]) == ("failed", 1, 1)
    grouped = api.get(f"/executions/{execution}/errors", params={"group": "error_type"})
    assert [g["count"] for g in grouped.json()] == [1], grouped.text
    reasons = [j["stats"].get("skip_reason") for j in manager.jobs(execution)]
    assert "cut emoji ? and " in reasons, reasons
