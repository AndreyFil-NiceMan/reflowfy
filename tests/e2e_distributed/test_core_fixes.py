"""The core and connector fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_core_fixes_pipelines.py``.

- CORE-1: the public API's ``GET /pipelines`` lists the deployment's ``problems`` (none
  for the suite's project) beside the pipelines;
- CORE-2: a ``TypedRecord`` subclass as ``record_type`` checks the ``data`` type on the
  workers: the bad orders are skipped, counted on each job, the rest delivered once;
- CORE-3: ``/run`` refuses broken JSON for a list parameter (422); records returned by
  ``define_source`` fail the run at planning; an option typo fails every job on the
  workers with "did you mean";
- CORE-4: non-ASCII header values reach the sink as UTF-8 (static, templated, a
  function); an unknown ``auth_type`` fails the jobs before any request; an ``sql_source``
  query ending ``;  -- note`` reads the stack's ``test_events`` once, split into
  ``id_column`` windows or whole.
"""

import os
from typing import Any, Callable, Dict, List

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
TABLE = "test_events"
TERMINAL = ("completed", "failed", "cancelled")

Params = Callable[..., Dict[str, Any]]


def _utf8(header_value: str) -> str:
    """The sink's http.server reads header bytes as Latin-1: read them back as UTF-8."""
    return header_value.encode("latin-1").decode("utf-8")


def _job_errors(manager: Manager, execution: str) -> List[str]:
    return [str(j.get("error_message") or "") for j in manager.jobs(execution)]


# --------------------------------------------------------------------------------
# CORE-1
# --------------------------------------------------------------------------------


def test_the_public_api_lists_no_problems_beside_the_pipelines() -> None:
    try:
        response = httpx.get(f"{API_URL}/pipelines", timeout=30)
    except httpx.HTTPError as exc:
        pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
    body = response.json()

    assert response.status_code == 200, body
    # The dev stack holds the local suite's pipelines too, two of which declare a parameter
    # of the run route's own on purpose.
    assert [p for p in body["problems"] if "reserved by its run route" not in p] == []
    names = {p["name"] for p in body["pipelines"]}
    assert {"dist_core_typed", "dist_core_planning", "dist_core_headers"} <= names


# --------------------------------------------------------------------------------
# CORE-2
# --------------------------------------------------------------------------------


def test_a_typed_record_subclass_skips_the_orders_whose_data_breaks_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_typed", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert stats["total_jobs"] == 3 and stats["jobs_completed"] == 3
    assert_exactly_once(sink, channel, [1, 2, 3, 5, 6, 7, 9, 10, 11])
    for job in manager.jobs(execution):
        job_stats = job["stats"]
        assert job_stats["records_input"] == 4, job
        assert job_stats["records_skipped"] == 1, job
        assert job_stats["record_skip_reasons"] == {"invalid data.id: int_type": 1}


# --------------------------------------------------------------------------------
# CORE-3
# --------------------------------------------------------------------------------


def test_run_refuses_a_list_parameter_given_as_broken_json(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    response = manager.try_run("dist_core_planning", params(items='[{"a": 1}, {"b"'))

    assert response.status_code == 422, response.text
    assert "Parameter 'items' must be array, got str" in response.json()["detail"]
    assert sink.ids(channel) == []


def test_the_same_parameter_as_a_list_runs(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_planning", params(items=[{"a": 1}, {"b": 2}]))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3, 4])


def test_records_from_define_source_fail_the_run_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_planning", params(scenario="records_from_define_source"))
    stats = manager.wait(execution, states=TERMINAL, timeout=60)

    assert stats["state"] == "failed", stats
    message = stats.get("error_message") or ""
    assert "DistCorePlanning.define_source returned a list holding dict" in message, stats
    assert "mock_source(data=records)" in message
    assert manager.jobs(execution) == []
    assert sink.ids(channel) == []


def test_an_option_typo_fails_every_job_on_the_workers_saying_what_was_meant(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_planning", params(scenario="option_typo"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    errors = _job_errors(manager, execution)
    assert len(errors) == 2
    assert all("did you mean 'facotr' → 'factor'?" in e for e in errors), errors
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# CORE-4
# --------------------------------------------------------------------------------

CITIES = {1: "Zürich", 2: "Kraków", 3: "São Paulo", 4: "Reykjavík"}


def test_static_and_templated_non_ascii_headers_arrive_as_utf8(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_headers", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3, 4])
    for record_id, batch in zip(sink.ids(channel), sink.batches(channel)):
        headers = batch["meta"]["headers"]
        assert _utf8(headers["x-static"]) == "café"
        assert _utf8(headers["x-city"]) == CITIES[record_id]


def test_a_headers_function_value_arrives_as_utf8(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_headers", params(scenario="function"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3, 4])
    for record_id, batch in zip(sink.ids(channel), sink.batches(channel)):
        assert _utf8(batch["meta"]["headers"]["x-owner"]) == f"José {record_id}"


def test_an_unknown_auth_type_fails_the_jobs_before_any_request(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_core_headers", params(scenario="bad_auth"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    errors = _job_errors(manager, execution)
    assert errors and all("unknown auth_type 'oauth'" in e for e in errors), errors
    assert sink.ids(channel) == []


def test_a_query_ending_in_a_comment_is_read_once_split_or_whole(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    """``test_events`` is the stack's seeded SQL table (``tests/e2e/sources``): the same
    rows arrive once each whether ``id_column`` windows wrap the query or not."""
    whole_channel = f"{channel}-whole"
    try:
        whole = manager.run(
            "dist_core_sql",
            params(run=whole_channel, sql_url=SQL_INTERNAL_URL, table=TABLE, split=False),
        )
        split = manager.run(
            "dist_core_sql", params(sql_url=SQL_INTERNAL_URL, table=TABLE, above=0, split=True)
        )
        whole_stats = manager.wait(whole, states=TERMINAL, timeout=120)
        split_stats = manager.wait(split, states=TERMINAL, timeout=120)

        assert whole_stats["state"] == "completed", whole_stats
        assert whole_stats["total_jobs"] == 1, whole_stats
        assert split_stats["state"] == "completed", split_stats
        assert split_stats["jobs_failed"] == 0, split_stats
        rows = sink.ids(whole_channel)
        assert rows and len(rows) == len(set(rows))
        assert_exactly_once(sink, channel, rows)
    finally:
        sink.reset(whole_channel)
