"""Distributed E2E: ``timeout=`` of a transformation on a real worker.

Pipeline: ``pipelines/dist_step_timeout_pipelines.py``.
"""

from typing import Any, Callable, Dict

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]


def test_a_batch_step_past_its_timeout_fails_its_job_only_once(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    execution = manager.run("dist_step_timeout", params(mode="batch_late", jobs=2))
    stats = manager.wait(execution, timeout=60)

    assert (stats["jobs_failed"], stats["jobs_completed"]) == (2, 0), stats
    outcomes = [(j["attempts"], j["stats"]["error_type"]) for j in manager.jobs(execution)]
    assert outcomes == [(1, "TimeoutError")] * 2
    assert "'dist_late_batch' failed: TimeoutError: timed out" in str(manager.errors(execution))
    assert_exactly_once(sink, channel, [])


def test_every_job_says_which_step_blocked(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    """The first record of each job blocks the worker's loop; the three beside it time out."""
    execution = manager.run("dist_step_timeout", params(mode="blocks", jobs=3))
    stats = manager.wait(execution, timeout=60)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 5, 9])
    for item in manager.jobs(execution):
        (step,) = item["stats"]["steps"]
        assert step["skip_reasons"] == {"TimeoutError": 3}, step
        assert step["blocked_ms"] >= 1000, step
