"""The round-2 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round2_fixes_pipelines.py``.

1. ``sql_source`` split by ``id_column``: rows with a NULL id get a job of their own and
   arrive once each, sparse ids are windowed with ``ROW_NUMBER()`` (few jobs), and a bad
   split (``batch_size=0``, a text ``id_column``, a value in ``$$ … $$``) fails the run at
   planning. The test makes its table through ``E2E_DIST_DATABASE_URL`` (the
   deployment's Postgres as the tests reach it; the local stack's by default) and the
   services read it at ``E2E_DIST_SQL_INTERNAL_URL``;
2. ``retry_on=(KeyError,)`` retries a ``KeyError`` on the workers, as a step retry and
   as a job retry;
3. an ``auth_type`` with an empty token fails every job before any request;
4. ``id_based_api_source`` in batch mode: a JSON object answer that ``response_key`` does
   not fit fails the job on the worker naming the keys it has;
5. a URL with a credential in its query is masked in the rows the manager returns, and
   in its access log (``E2E_DIST_MANAGER_LOGS_CMD``);
6. ``GET /executions`` and the pause/resume/cancel answers carry live job counters while
   workers run the jobs; resume answers 404 / 409;
7. + 8. the API logs a run as "accepted", and reflowfy's loggers are named
   ``reflowfy.<module>``: read from the logs the stack ships to Elasticsearch
   (``E2E_DIST_LOGS_ES_URL``, index ``reflowfy-logs-*``).
"""

import os
import subprocess
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import (
    Manager,
    Sink,
    assert_exactly_once,
    job_states,
    wait_until_nothing_in_flight,
)

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
MANAGER_LOGS_CMD = os.getenv(
    "E2E_DIST_MANAGER_LOGS_CMD", "docker logs --since 10m reflofy-e2e-reflow-manager"
)
TERMINAL = ("completed", "failed", "cancelled")
# One table per test process (the suite runs under xdist).
TABLE = f"dist_r2_sql_{uuid.uuid4().hex[:8]}"

Params = Callable[..., Dict[str, Any]]


def _job_errors(manager: Manager, execution: str) -> List[str]:
    return [str(j.get("error_message") or "") for j in manager.jobs(execution)]


def _log_line(event: str, execution_id: str, timeout: float = 40) -> Dict[str, Any]:
    """The first ``event`` log line of the execution shipped to Elasticsearch."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout  # the log handler ships in batches
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(
            f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json={"query": query, "size": 1}, timeout=10
        )
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {LOGS_ES_URL}"
    return dict(hits[0]["_source"])


# --------------------------------------------------------------------------------
# 1. sql_source
# --------------------------------------------------------------------------------

SQL_ROWS: Dict[str, Any] = {
    **{f"d{i}": i for i in range(1, 11)},
    "s1": 1_000_000,
    "s2": 1_000_000_000,
    "n1": None,
    "n2": None,
    "n3": None,
}


@pytest.fixture(scope="module")
def sql_table() -> Iterator[str]:
    from sqlalchemy import create_engine, text

    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {TABLE}"))
        conn.execute(text(f"CREATE TABLE {TABLE} (id BIGINT NULL, tag TEXT NOT NULL)"))
        for tag, row_id in SQL_ROWS.items():
            conn.execute(
                text(f"INSERT INTO {TABLE} (id, tag) VALUES (:id, :tag)"),
                {"id": row_id, "tag": tag},
            )
    yield TABLE
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {TABLE}"))
    engine.dispose()


def test_sql_rows_with_null_and_sparse_ids_arrive_once_in_few_jobs(
    manager: Manager, sink: Sink, channel: str, params: Params, sql_table: str
) -> None:
    execution = manager.run("dist_r2_sql", params(sql_url=SQL_INTERNAL_URL, table=sql_table))
    stats = manager.wait(execution, states=TERMINAL, timeout=180)

    assert stats["state"] == "completed", stats
    # Windows of four by ROW_NUMBER (edges 1, 5, 9) plus one job for the NULL ids.
    assert stats["total_jobs"] == 4, stats
    assert job_states(manager, execution) == {"completed": 4}
    assert_exactly_once(sink, channel, list(SQL_ROWS))
    per_job = sorted(j["stats"]["records_input"] for j in manager.jobs(execution))
    assert per_job == [3, 4, 4, 4], per_job

    windows = _log_line("sql_windows_planned", execution)
    assert (windows["method"], windows["windows"]) == ("row_number", 3), windows
    assert _log_line("sql_null_ids_planned", execution)["null_rows"] == 3
    assert windows["logger"] == "reflowfy.sources.sql", windows  # 8: not reflowfy.reflowfy.*


@pytest.mark.parametrize(
    "extra,expected",
    [
        ({"batch_size": 0}, "sql_source: batch_size must be an int >= 1, got 0"),
        ({"id_column": "tag"}, "id_column 'tag' must hold integers"),
        ({"scenario": "dollar"}, "-quoted string: values are bound as parameters"),
    ],
    ids=["batch_size_0", "text_id_column", "dollar_quoted_value"],
)
def test_a_bad_sql_split_fails_the_run_at_planning(
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    sql_table: str,
    extra: Dict[str, Any],
    expected: str,
) -> None:
    execution = manager.run(
        "dist_r2_sql", params(sql_url=SQL_INTERNAL_URL, table=sql_table, **extra)
    )
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    assert expected in (stats.get("error_message") or ""), stats
    assert manager.jobs(execution) == []
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. retry_on=(KeyError,)
# --------------------------------------------------------------------------------


def test_a_step_retry_named_for_key_error_retries_it_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    sink.api_rules(channel, fail_first={"1": 1})

    execution = manager.run("dist_r2_keyerror_step", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert sink.api_stats(channel)["calls"] == 2  # the failed call and its retry
    (job,) = manager.jobs(execution)
    assert job["stats"]["step_retries"] == {"dist_r2_keyerror_step": 1}, job
    assert "retry_count" not in job["stats"], job
    assert_exactly_once(sink, channel, [1, 2, 3, 4])


def test_a_job_retry_named_for_key_error_retries_the_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    sink.api_rules(channel, fail_first={"1": 1})

    execution = manager.run("dist_r2_keyerror_job", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert sink.api_stats(channel)["calls"] == 2  # one per run of the job
    (job,) = manager.jobs(execution)
    assert job["state"] == "completed", job
    assert job["stats"]["retry_count"] == 1, job
    assert len(job["stats"]["error_history"]) == 1, job
    assert_exactly_once(sink, channel, [1, 2, 3, 4])


# --------------------------------------------------------------------------------
# 3. auth_type with no token
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,expected",
    [
        ("bearer_empty", "auth_type 'bearer' is set but auth_token is empty"),
        ("basic_no_colon", "auth_type 'basic' needs auth_token as 'username:password'"),
    ],
)
def test_an_auth_type_without_a_usable_token_fails_every_job(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    execution = manager.run("dist_r2_auth", params(scenario=scenario))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats
    errors = manager.errors(execution)
    assert len(errors) == 2, errors
    assert all(expected in e["error_message"] for e in errors), errors
    assert all(j["attempts"] == 1 for j in manager.jobs(execution))  # not retried
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. id_based_api_source and response_key
# --------------------------------------------------------------------------------


def test_an_api_source_with_the_right_response_key_delivers(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r2_api_source", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3])


@pytest.mark.parametrize("rate", [600, None])
def test_a_limited_and_an_unlimited_run_deliver_the_same_records(
    manager: Manager, sink: Sink, channel: str, params: Params, rate: Any
) -> None:
    options = {} if rate is None else {"rate_limit": rate}
    execution = manager.run("dist_r2_api_source", params(), **options)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert stats["rate_limit"] == rate, stats
    assert_exactly_once(sink, channel, [1, 2, 3])


@pytest.mark.parametrize(
    "scenario,expected",
    [
        ("no_key", "set response_key to the key that holds the records (keys: users)"),
        ("missing_key", "response_key 'data': the response has no key 'data' (keys: users)"),
        ("empty_token", "auth_type 'apikey' is set but auth_token is empty"),
    ],
)
def test_an_api_source_whose_answer_does_not_fit_fails_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, expected: str
) -> None:
    execution = manager.run("dist_r2_api_source", params(scenario=scenario))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "failed", stats  # it used to complete with 0 records
    errors = _job_errors(manager, execution)
    assert len(errors) == 1 and expected in errors[0], errors
    assert "user-1" not in errors[0]  # keys only, never a value
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 5. credentials in a URL's query
# --------------------------------------------------------------------------------


def test_rows_the_manager_returns_hide_query_credentials(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    secret = f"R2SEKRET{uuid.uuid4().hex[:8]}"
    url = f"https://x.example/in?api_key={secret}1&v=1&sig={secret}2&key={secret}3"
    masked = "https://x.example/in?api_key=***&v=1&sig=***&key=***"

    execution = manager.run("dist_r2_masked", params(callback_url=url))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert stats["runtime_params"]["callback_url"] == masked, stats
    jobs = manager.http.get(f"/executions/{execution}/jobs")
    assert secret not in jobs.text and masked in jobs.text
    listing = manager.http.get("/executions", params={"pipeline": "dist_r2_masked"})
    assert secret not in listing.text
    assert secret not in manager.http.get(f"/executions/{execution}/stats").text
    assert_exactly_once(sink, channel, [1])


def test_query_credentials_stay_out_of_the_managers_access_log(manager: Manager) -> None:
    probe = uuid.uuid4().hex
    secret = f"R2SEKRET{uuid.uuid4().hex}"

    response = manager.http.get(
        "/executions", params={"probe": probe, "key": secret, "sig": secret, "limit": 1}
    )
    assert response.status_code == 200, response.text

    marker = f"probe={probe}&key=***&sig=***"
    deadline = time.time() + 20
    output = ""
    while time.time() < deadline:
        result = subprocess.run(
            MANAGER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
        )
        assert result.returncode == 0, f"{MANAGER_LOGS_CMD!r} failed: {result.stderr}"
        output = result.stdout + result.stderr
        if marker in output:
            break
        time.sleep(0.5)
    assert marker in output, "the request's access line is not in the manager's output"
    assert secret not in output


# --------------------------------------------------------------------------------
# 6. live job counters; resume's 404 / 409
# --------------------------------------------------------------------------------


def _listed(manager: Manager, execution: str) -> Dict[str, Any]:
    response = manager.http.get(
        "/executions", params={"pipeline": "dist_r2_counters", "limit": 500}
    )
    assert response.status_code == 200, response.text
    return dict(next(r for r in response.json() if r["execution_id"] == execution))


def test_listing_pause_resume_and_cancel_answer_with_live_counts(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r2_counters", params(), rate_limit=60)
    try:
        before = manager.wait_jobs(execution, at_least=2, timeout=90)
        row = _listed(manager, execution)
        after = manager.stats(execution)

        assert row["state"] == "running", row
        # The row's own counters are written at drive-loop checkpoints only: a running
        # execution used to list 0 jobs completed while the workers finished them.
        assert before["jobs_completed"] <= row["jobs_completed"] <= after["jobs_completed"]
        assert row["jobs_completed"] >= 2, row

        paused = manager.post(f"/executions/{execution}/pause")
        assert paused.status_code == 200, paused.text
        answer = paused.json()["execution"]
        assert answer["state"] == "paused"
        assert answer["jobs_completed"] >= after["jobs_completed"], answer

        wait_until_nothing_in_flight(manager, execution)
        settled = manager.stats(execution)
        assert settled["state"] == "paused", settled
        assert answer["jobs_completed"] <= settled["jobs_completed"] < 30, settled
        row = _listed(manager, execution)
        assert row["jobs_completed"] == settled["jobs_completed"], (row, settled)
        assert len(sink.ids(channel)) == settled["jobs_completed"]  # one record per job

        resumed = manager.post(f"/executions/{execution}/resume")
        assert resumed.status_code == 200, resumed.text
        assert resumed.json()["execution"]["state"] == "running"
        assert resumed.json()["execution"]["jobs_completed"] >= settled["jobs_completed"]
        again = manager.post(f"/executions/{execution}/resume")
        assert again.status_code == 409, again.text
        assert again.json()["detail"] == f"Execution '{execution}' is not paused"

        cancelled = manager.post(f"/executions/{execution}/cancel")
        assert cancelled.status_code == 200, cancelled.text
        body = cancelled.json()["execution"]
        assert body["state"] == "cancelled"
        assert body["jobs_completed"] >= settled["jobs_completed"]
    finally:
        manager.post(f"/executions/{execution}/cancel")  # 409 once it has ended


def test_resume_answers_404_unknown_and_409_finished(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    unknown = f"dist-r2-missing-{uuid.uuid4().hex[:8]}"
    missing = manager.post(f"/executions/{unknown}/resume")
    assert missing.status_code == 404, missing.text
    assert missing.json()["detail"] == f"Execution '{unknown}' not found"

    execution = manager.run("dist_r2_counters", params(jobs=3))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3])

    finished = manager.post(f"/executions/{execution}/resume")
    assert finished.status_code == 409, finished.text
    assert finished.json()["detail"] == f"Execution '{execution}' is not paused"
    row = _listed(manager, execution)
    assert (row["jobs_completed"], row["jobs_failed"]) == (3, 0), row


# --------------------------------------------------------------------------------
# 7. + 8. the API's accept log and its logger's name
# --------------------------------------------------------------------------------


def test_the_api_logs_a_run_as_accepted_under_its_module_logger(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    with httpx.Client(base_url=API_URL, timeout=60.0) as api:
        try:
            listed = api.get("/pipelines").json()["pipelines"]
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        run_path = next(p["run_path"] for p in listed if p["name"] == "dist_r2_counters")
        response = api.post(run_path, params=params(jobs=1))

    assert response.status_code == 200, response.text
    execution = str(response.json()["execution_id"])
    line = _log_line("run_finished", execution)
    assert line["message"].startswith(f"Execution {execution} accepted (state="), line
    assert line["logger"] == "reflowfy.api.routes", line
    assert manager.wait(execution, states=TERMINAL, timeout=120)["state"] == "completed"
    assert_exactly_once(sink, channel, [1])

    # A module's get_logger(__name__) is that name: it was
    # reflowfy.reflowfy.reflow_manager.rate_limiter, so a level set on
    # reflowfy.reflow_manager missed it. One job a minute keeps the run open to change.
    slow = manager.run("dist_r2_counters", params(jobs=3), rate_limit=1)
    changed = manager.http.patch(f"/executions/{slow}/rate-limit", json={"rate_limit": 600})
    assert changed.status_code == 200, changed.text
    rate_line = _log_line("rate_limit_changed", slow)
    assert rate_line["logger"] == "reflowfy.reflow_manager.rate_limiter", rate_line
    assert manager.wait(slow, states=TERMINAL, timeout=120)["state"] == "completed"
