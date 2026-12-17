"""The round-5 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round5_fixes_pipelines.py``.

1. the manager's ``/run`` of a PushPipeline that declares a parameter does not warn that
   ``records`` is undeclared, and the workers deliver the push (a5acc16); a misspelt
   parameter is still named;
2. a record without its ``dedup_key`` field fails the worker's job, the field quoted once
   (b57e79e);
3. ``GET /executions/{id}/jobs`` masks a URL password inside the traceback a worker stored;
   a header value with a newline, on an ``api_destination`` or an ``id_based_api_source``,
   fails the worker's job and the stored traceback does not hold it (2ec48fc);
4. a batch transformation that returns None fails the worker's job naming the step
   (1ca6034);
5. ``define_transformations`` that drops or replaces a step that already ran fails the
   worker's job naming that step and the pipeline's hook (aa873c7);
6. this round's pipelines load on the API with no problem reported.

The API destination's health probe (8bbc349, 815b989) is covered in local mode only
(``tests/e2e/test_round5_fixes.py``): the sink answers every HEAD with 200.
"""

import os
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
TERMINAL = ("completed", "failed", "cancelled")
R5_PIPELINES = (
    "dist_r5_push",
    "dist_r5_dedup",
    "dist_r5_traceback",
    "dist_r5_header_newline",
    "dist_r5_forgets_return",
    "dist_r5_shrink",
)

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _accepted(manager: Manager, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    response = manager.try_run(pipeline, params)
    assert response.status_code == 202, response.text
    return dict(response.json())


def _failed_job(manager: Manager, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a one-job pipeline that must fail on a worker; its job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "failed", stats
    (job,) = manager.jobs(execution)
    assert job["state"] == "failed", job
    return job


def _errors(manager: Manager, execution: str) -> List[Dict[str, Any]]:
    response = manager.http.get(f"/executions/{execution}/errors")
    assert response.status_code == 200, response.text
    return list(response.json())


# --------------------------------------------------------------------------------
# 1. a push run is not told its records are undeclared
# --------------------------------------------------------------------------------


def test_a_push_run_with_a_declared_parameter_has_no_warning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    records = [{"id": 1}, {"id": 2}, {"id": 3}]

    accepted = _accepted(manager, "dist_r5_push", params(tag="W", records=records))

    # It answered "parameters not declared by the pipeline (ignored): ['records']".
    assert "warnings" not in accepted, accepted
    stats = manager.wait(str(accepted["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3])
    assert [b["meta"]["tag"] for b in sink.batches(channel)] == ["W"]


def test_a_misspelt_push_parameter_is_still_named_and_records_are_not(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    accepted = _accepted(manager, "dist_r5_push", params(tga="W", records=[{"id": 1}]))

    assert accepted.get("warnings") == [
        "parameters not declared by the pipeline (ignored): ['tga']"
    ], accepted
    stats = manager.wait(str(accepted["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1])
    assert [b["meta"]["tag"] for b in sink.batches(channel)] == ["none"]  # the default


# --------------------------------------------------------------------------------
# 2. a missing dedup_key field, quoted once
# --------------------------------------------------------------------------------


def test_a_missing_dedup_key_field_is_named_without_extra_quotes(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _failed_job(manager, "dist_r5_dedup", params())

    # str(KeyError(msg)) quoted the whole message: "\"dedup_key 'sku': ...\"".
    assert job["error_message"] == "dedup_key 'sku': a record has no field 'sku'", job
    assert job["attempts"] == 1, job
    assert sink.ids(channel) == []  # checked before the send


# --------------------------------------------------------------------------------
# 3. credentials and header values in stored tracebacks
# --------------------------------------------------------------------------------


def test_the_jobs_route_masks_a_url_password_in_a_workers_traceback(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    password = "R5PW" + channel.replace("-", "")

    execution = manager.run("dist_r5_traceback", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    response = manager.http.get(f"/executions/{execution}/jobs")
    assert response.status_code == 200, response.text
    (job,) = response.json()
    # /errors masked it; /jobs returned the traceback as the worker stored it.
    assert "postgresql://reflow:***@db:5432/app" in (job["error_traceback"] or ""), job
    assert "postgresql://reflow:***@db:5432/app" in (job["error_message"] or ""), job
    assert password not in response.text
    assert sink.ids(channel) == []


@pytest.mark.parametrize(
    "scenario,expected",
    [
        ("destination", "Invalid request: LocalProtocolError"),
        ("source", "LocalProtocolError"),
    ],
)
def test_a_header_value_with_a_newline_is_not_in_a_workers_traceback(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    hidden = f"R5HIDDEN{uuid.uuid4().hex[:10]}"

    job = _failed_job(manager, "dist_r5_header_newline", params(scenario=scenario, hidden=hidden))

    message = job["error_message"] or ""
    traceback = job["error_traceback"] or ""
    assert expected in message, job
    assert hidden not in message, job
    assert traceback, job  # a traceback is stored...
    # ...without httpx's error chained in it, which quoted the header value.
    assert hidden not in traceback, traceback
    (error,) = _errors(manager, str(job["execution_id"]))
    assert hidden not in (error["error_traceback"] or ""), error
    assert job["attempts"] == 1, job
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. a batch step that returns None
# --------------------------------------------------------------------------------


def test_a_batch_step_that_returns_none_fails_naming_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _failed_job(manager, "dist_r5_forgets_return", params())

    message = job["error_message"] or ""
    assert "Transformation 'dist_r5_forgets_return' failed:" in message, job
    assert (
        "returned NoneType; a batch transformation returns a list of records "
        "(did it forget `return records`?)"
    ) in message, job
    assert "has no len()" not in message, job
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 5. define_transformations drops or replaces a step that ran
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,expected",
    [
        (
            "shrink",
            "Transformation 'dist_r5_first' failed: define_transformations of pipeline "
            "'dist_r5_shrink' returned 0 step(s) after 1 had run; the list may only grow",
        ),
        (
            "replace",
            "Transformation 'dist_r5_first' failed: define_transformations of pipeline "
            "'dist_r5_shrink' changed step 1 from 'dist_r5_first' to 'dist_r5_second' "
            "after it had run",
        ),
    ],
)
def test_an_append_only_violation_names_the_step_and_the_hook(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    job = _failed_job(manager, "dist_r5_shrink", params(scenario=scenario))

    message = job["error_message"] or ""
    assert expected in message, job
    # It named the pipeline as if it were the transformation.
    assert "Transformation 'dist_r5_shrink'" not in message, job
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 6. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R5_PIPELINES) <= names, sorted(set(R5_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round5_fixes" in line or "dist_r5" in line]
    assert problems == [], problems
