"""A mistake in a pipeline's code fails its job on a worker, with an error naming the hook.

Pipelines: ``pipelines/dist_declaration_checks_pipelines.py``.
"""

import os
from typing import Any, Callable, Dict

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
Params = Callable[..., Dict[str, Any]]
MISTAKES = [
    ("no_destination", "define_destination of pipeline 'dist_ac_mistakes' returned None"),
    ("should_apply", "should_apply_transformation returned None"),
    ("start", "called from define_transformations"),
    ("flat_key", "('amount' is under record['data']"),
]


@pytest.mark.parametrize("scenario, expected", MISTAKES)
def test_a_mistake_fails_the_workers_job_naming_it(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    execution = manager.run("dist_ac_mistakes", params(scenario=scenario))
    stats = manager.wait(execution, timeout=180)
    assert stats["state"] == "failed", stats
    (job,) = manager.jobs(execution)
    assert expected in job["error_message"], job
    assert "SEKRET-ac" not in job["error_message"]
    assert stats["child_pipelines"]["runs"] == []
    assert sink.ids(channel) == []


def test_the_pipeline_without_a_mistake_arrives_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    stats = manager.wait(manager.run("dist_ac_mistakes", params()), timeout=180)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1])


def test_a_changed_default_does_not_reach_the_next_run(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    for _ in range(2):
        stats = manager.wait(manager.run("dist_ac_defaults", params()), timeout=180)
        assert stats["state"] == "completed", stats
    assert sink.ids(channel) == ["ab", "ab"]


def test_a_parameter_with_a_default_is_optional_on_the_api_route(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    with httpx.Client(base_url=API_URL, timeout=60) as api:
        listed = api.get("/pipelines").json()["pipelines"]
        path = next(p["run_path"] for p in listed if p["name"] == "dist_ac_typed_list")
        response = api.post(path, params=params())
    assert response.status_code < 300, response.text
    stats = manager.wait(str(response.json()["execution_id"]), timeout=180)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [9])
