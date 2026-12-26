"""Distributed E2E: no pipeline code takes a real worker away from its other jobs.

Pipelines: ``pipelines/dist_never_stuck_pipelines.py``.
"""

from typing import Any, Callable, Dict

import pytest

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]


@pytest.mark.parametrize(
    "scenario, error_type",
    [
        ("stop_iteration", "StopIteration"),
        ("exit", "SystemExit"),
        ("cancel", "CancelledError"),
        ("nul", "ValueError"),
    ],
)
def test_the_workers_outlive_the_jobs_code(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, error_type: str
):
    """Each bad job fails at its first attempt: a worker it had killed or hung would have
    left it to the lease sweep, which runs it again (``attempts`` 2 and more)."""
    execution = manager.run("dist_never_stuck", params(scenario=scenario, bad=4, total=16))
    stats = manager.wait(execution, timeout=90)

    assert (stats["jobs_failed"], stats["jobs_completed"]) == (4, 12), stats
    assert_exactly_once(sink, channel, range(5, 17))
    failed = [j for j in manager.jobs(execution) if j["state"] == "failed"]
    assert [(j["attempts"], j["stats"]["error_type"]) for j in failed] == [(1, error_type)] * 4


def test_a_large_parked_job_resumes_and_is_deduplicated(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    """7.5 MB of transformed records, hashed, saved and read back off the event loop: each
    still arrives once, and a second run of the same records sends nothing."""
    execution = manager.run("dist_never_stuck_large", params(), record_rate_limit=120)
    stats = manager.wait(execution, timeout=120)

    assert stats["state"] == "completed", stats
    (job,) = manager.jobs(execution)
    assert job["stats"]["record_rate_parks"] == 1, job["stats"]
    assert_exactly_once(sink, channel, range(1, 26))

    again = manager.run("dist_never_stuck_large", params())
    manager.wait(again, timeout=60)
    assert [j["state"] for j in manager.jobs(again)] == ["deduplicated"]
    assert_exactly_once(sink, channel, range(1, 26))


@pytest.mark.chaos
@pytest.mark.exclusive_manager
def test_a_worker_whose_job_never_returns_fails_it_and_restarts(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    """JOB_TIMEOUT_SECONDS is 60 on the stack (scripts/e2e-distributed.override.yml). The
    jobs behind the hung one on its partition arrive too, each once, and so does a run
    started after it: the message of the hung job was committed, not delivered again.

    One at a time: a worker another test kills meanwhile leaves the hung job a second attempt."""
    execution = manager.run("dist_never_stuck", params(scenario="hang", total=30))
    stats = manager.wait(execution, timeout=240)

    assert (stats["jobs_failed"], stats["jobs_completed"]) == (1, 29), stats
    (failed,) = [j for j in manager.jobs(execution) if j["state"] == "failed"]
    assert (failed["attempts"], failed["stats"]["error_type"]) == (1, "JobTimeoutError")
    assert "JOB_TIMEOUT_SECONDS" in failed["error_message"]

    again = manager.run("dist_never_stuck", params(scenario="hang", bad=0, total=60))
    assert manager.wait(again, timeout=120)["jobs_completed"] == 60
    assert sorted(sink.ids(channel)) == sorted([*range(2, 31), *range(1, 61)])
