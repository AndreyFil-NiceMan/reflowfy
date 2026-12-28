"""The round-7 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round7_fixes_pipelines.py``.

1. a per-record ``api_destination`` whose sink refuses some ids once: the worker's retry
   sends only what the failed attempt did not write, so the ledger holds every record
   exactly once and the job one ``step_retries`` (57de9bb). The sink's
   ``record_fail_once_ids`` rule refuses each listed id on its first request;
2. a job whose transformations drop every record sends nothing: no batch reaches the sink
   and the 503 health probe is never asked (184aede);
3. an unreachable ``api_destination`` fails the worker's job naming ``scheme://host:port``,
   never the URL's credentials, path or query (5fe9292);
4. ``GET /executions/{id}/jobs?state=bogus`` is a 422 naming the states (e99a0cb);
5. a declared list parameter sent in the API run route's query string is a 422 saying it
   goes in the JSON body (0375d1d);
6. a ``dedup_key`` function raising ``KeyError`` fails the worker's job naming the function
   and the key (7b7d7cd);
7. ``sql_source``: an empty list bound in the template fails the run at planning; a
   database error at planning is "Failed to plan jobs" without the bound value; ``FROM``
   inside ``EXTRACT`` and ``IS DISTINCT FROM`` take a value and the workers deliver the
   rows once (d5f8292);
8. ``job_retry``: an error in ``never_retry`` or outside ``retry_on`` fails the worker's job
   at once, no retry scheduled (275f99d);
9. this round's pipelines load on the API with no problem reported.

Not here: the text of 8's ``job_retry_exhausted`` log (it is the worker's, and the
distributed stack's workers log to stdout only; ``tests/e2e/test_round7_fixes.py`` reads it
in local mode). A ``kafka_destination`` retry after a partly acknowledged batch (57de9bb)
needs a broker that refuses one message of a batch. ``mode=distributed`` refused on a stack
without Kafka (bc23759) cannot happen on a stack that has Kafka.
"""

import os
import re
import time
from typing import Any, Callable, Dict, Iterator

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
TABLE = "test_events"
TERMINAL = ("completed", "failed", "cancelled")
R7_PIPELINES = (
    "dist_r7_resume",
    "dist_r7_sent_nothing",
    "dist_r7_unreachable",
    "dist_r7_body_param",
    "dist_r7_dedup_key",
    "dist_r7_sql",
    "dist_r7_retry_rule",
)
SECRETS = ("r7user", "r7secret", "r7tok", "/r7/private")

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline on the workers; its execution id and job row, in ``state``."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, job


def _planning_failed(manager: Manager, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a pipeline whose planning must fail on the manager; its stats."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "failed", stats
    assert manager.jobs(execution) == [], "a job was planned"
    return stats


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


# --------------------------------------------------------------------------------
# 1. a destination retry does not re-send what the failed attempt wrote
# --------------------------------------------------------------------------------


def test_a_per_record_retry_on_a_worker_delivers_each_record_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    size = 60
    sink.rules(channel, record_fail_once_ids=[7, 33])

    _, job = _one_job(manager, "dist_r7_resume", params(size=size), "completed")

    # The retry re-sent the whole job: every record the first attempt had written arrived
    # twice, and the job said completed.
    assert_exactly_once(sink, channel, range(1, size + 1))
    stats: Dict[str, Any] = job["stats"] or {}
    retries = stats["step_retries"]["destination:ApiDestination"]
    assert 1 <= retries <= 2, stats  # 7 and 33 refused in one attempt, or one each
    assert stats["records_output"] == size, stats
    assert job["attempts"] == 1, job  # the destination's retry, not a re-run of the job


# --------------------------------------------------------------------------------
# 2. a job whose transformations dropped every record sends nothing
# --------------------------------------------------------------------------------


def test_a_job_with_every_record_dropped_sends_and_probes_nothing(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, job = _one_job(
        manager, "dist_r7_sent_nothing", params(scenario="drop", head_status=503), "completed"
    )

    # Probing the destination (HEAD answers 503) failed the job; a healthy one got a POST
    # of {"records": []}, which the sink would have logged as a batch of 0.
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["records_input"] == 3 and stats["records_output"] == 0, stats
    assert sink.batches(channel) == []
    assert sink.ids(channel) == []


def test_the_same_job_with_records_left_is_delivered(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _one_job(manager, "dist_r7_sent_nothing", params(scenario="keep"), "completed")

    assert_exactly_once(sink, channel, [1, 2, 3])


# --------------------------------------------------------------------------------
# 3. an unreachable API destination names its host, nothing more
# --------------------------------------------------------------------------------


@pytest.mark.parametrize("scenario", ["send", "health"])
def test_an_unreachable_destination_names_its_host_only(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str
) -> None:
    _, job = _one_job(manager, "dist_r7_unreachable", params(scenario=scenario), "failed")

    # It was "ConnectError: All connection attempts failed", naming nothing.
    stats: Dict[str, Any] = job["stats"] or {}
    message = job["error_message"] or ""
    if scenario == "send":
        assert "Request failed: ConnectError" in message, job
        assert re.search(r"\(to http://[A-Za-z0-9.-]+:1\)", message), job
    else:
        assert message.startswith("Destination health check failed: "), job
        assert re.search(r"API destination http://[A-Za-z0-9.-]+:1\b", message), job
    for secret in SECRETS:
        assert secret not in message, (secret, job)
        assert secret not in str(stats.get("error")), (secret, job)
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. an unknown job state on /executions/{id}/jobs
# --------------------------------------------------------------------------------


def test_an_unknown_job_state_is_422_naming_the_states(
    manager: Manager, channel: str, params: Params
) -> None:
    execution, _ = _one_job(manager, "dist_r7_sent_nothing", params(scenario="drop"), "completed")

    response = manager.http.get(f"/executions/{execution}/jobs", params={"state": "complete"})

    # It answered 200 with [], as if the execution had no such jobs.
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert detail.startswith("Unknown job state 'complete': job state is one or more of "), detail
    assert "dispatched" in detail and "completed" in detail, detail
    listed = manager.http.get(f"/executions/{execution}/jobs", params={"state": "completed"})
    assert listed.status_code == 200, listed.text
    assert len(listed.json()) == 1


# --------------------------------------------------------------------------------
# 5. a list parameter sent in the API run route's query string
# --------------------------------------------------------------------------------


def test_a_list_parameter_in_the_query_string_says_it_goes_in_the_body(
    api: httpx.Client, sink: Sink, channel: str, params: Params
) -> None:
    query = {k: str(v) for k, v in params().items()}

    response = api.post(_run_path(api, "dist_r7_body_param"), params={**query, "tags": "a"})

    # It was "unknown query parameter(s) ['tags']" while declared_parameters listed it.
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert "go in the JSON request body, not the query string" in detail["error"], detail
    assert "'tags'" in detail["error"], detail
    assert "tags" in detail["declared_parameters"], detail
    time.sleep(2)
    assert sink.ids(channel) == []


def test_the_same_list_parameter_in_the_body_runs_on_the_workers(
    manager: Manager, api: httpx.Client, sink: Sink, channel: str, params: Params
) -> None:
    query = {k: str(v) for k, v in params().items()}

    response = api.post(
        _run_path(api, "dist_r7_body_param"), params=query, json={"tags": ["a", "b"]}
    )

    assert response.status_code == 200, response.text
    stats = manager.wait(str(response.json()["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, ["a", "b"])


# --------------------------------------------------------------------------------
# 6. a dedup_key function that raises KeyError
# --------------------------------------------------------------------------------


def test_a_dedup_key_function_missing_a_key_names_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, job = _one_job(manager, "dist_r7_dedup_key", params(scenario="missing"), "failed")

    # It failed with a bare "'order_id'".
    message = job["error_message"] or ""
    expected = "dedup_key dist_r7_order_key: KeyError 'order_id' (a record or the params lack"
    assert expected in message, job
    assert job["attempts"] == 1, job
    assert sink.ids(channel) == []


def test_records_with_the_dedup_key_are_delivered(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _one_job(manager, "dist_r7_dedup_key", params(), "completed")

    assert_exactly_once(sink, channel, [1, 2])


# --------------------------------------------------------------------------------
# 7. sql_source: an empty list, a value the database refuses, FROM taking a value
# --------------------------------------------------------------------------------


def test_an_sql_empty_list_is_refused_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    stats = _planning_failed(
        manager,
        "dist_r7_sql",
        params(sql_url=SQL_INTERNAL_URL, table=TABLE, scenario="empty_list", statuses=[]),
    )

    # It became CAST(NULL AS INTEGER) and failed on the text column.
    message = stats.get("error_message") or ""
    assert "is an empty list" in message, stats
    assert "{% if ids %}" in message, stats
    assert sink.ids(channel) == []


def test_an_sql_error_at_planning_does_not_show_the_bound_value(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    value = "r7-secret@example.com"

    stats = _planning_failed(
        manager,
        "dist_r7_sql",
        params(sql_url=SQL_INTERNAL_URL, table=TABLE, scenario="bad_value", since=value),
    )

    # It escaped as SQLAlchemy's DataError, with "[parameters: …]" and the value quoted.
    message = stats.get("error_message") or ""
    assert "Failed to plan jobs" in message, stats
    assert "invalid input syntax for type timestamp" in message, stats
    assert "[parameters:" not in message, stats
    # The run's own params are shown as given (runtime_params); the error is not.
    assert value not in message, stats
    assert value not in str(manager.jobs(stats["execution_id"]))
    assert sink.ids(channel) == []


def test_sql_from_inside_extract_takes_a_value_and_the_rows_arrive_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run(
        "dist_r7_sql",
        params(sql_url=SQL_INTERNAL_URL, table=TABLE, scenario="extract", since="2026-01-01"),
    )
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    # Refused as an "identifier position" at planning.
    assert stats["state"] == "completed", stats
    rows = sink.ids(channel)
    assert len(rows) == 5, rows
    assert_exactly_once(sink, channel, rows)


# --------------------------------------------------------------------------------
# 8. job_retry: errors it does not retry fail the worker's job at once
# --------------------------------------------------------------------------------


@pytest.mark.parametrize("scenario", ["never", "unlisted"])
def test_an_error_job_retry_refuses_fails_at_once(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str
) -> None:
    _, job = _one_job(manager, "dist_r7_retry_rule", params(scenario=scenario), "failed")

    assert job["attempts"] == 1, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert not stats.get("retry_scheduled"), stats
    assert not stats.get("retry_count"), stats
    expected = "DistR7Bad" if scenario == "never" else "DistR7Unlisted"
    assert expected in (job["error_message"] or ""), job
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 9. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R7_PIPELINES) <= names, sorted(set(R7_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round7_fixes" in line or "dist_r7" in line]
    assert problems == [], problems
