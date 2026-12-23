"""E2E: the round-2 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round2_fixes_pipelines.py``. They send to the mock
API's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. ``sql_source`` split by ``id_column``: rows with a NULL id get a job of their own
   (they were read by no job), sparse ids are windowed with ``ROW_NUMBER()`` (ids 1 and
   10**9 planned 250 million windows), ``batch_size=0``, a text ``id_column`` and a value
   inside ``$$ … $$`` fail the run at planning, and the ``| ident`` error hides the value;
2. ``retry_on=(KeyError,)`` retries a ``KeyError``, as a step retry and as a job retry;
3. an ``auth_type`` with an empty token (or ``basic`` without ``:``) fails the job before
   any request;
4. ``id_based_api_source`` in batch mode: a JSON object answer with no ``response_key``,
   or one naming a key it does not have, fails the job naming the keys it has;
5. a URL with a credential in its query is masked in the rows the manager returns and in
   its access log;
6. ``GET /executions`` and the pause/resume/cancel answers carry live job counters;
   resume answers 404 for an unknown execution and 409 for one not paused;
7. the API logs a run it handed to the manager as "accepted", not "completed";
8. reflowfy's loggers are named ``reflowfy.<module>`` (not ``reflowfy.reflowfy.…``).

7 and 8 read the services' logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``); 5 reads the manager's access log with ``docker logs``.
"""

import os
import shutil
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
# The stack's Postgres as the tests reach it (the pipelines reach it as postgres:5432).
DATABASE_URL = (
    os.getenv("E2E_DATABASE_URL")
    or os.getenv("SQL_CONNECTION_URL")
    or "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
MANAGER_CONTAINER = os.getenv("E2E_MANAGER_CONTAINER", "reflofy-e2e-reflow-manager")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
TABLE = f"e2e_r2_sql_{uuid.uuid4().hex[:8]}"


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        assert http.get("/health").status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any], **extra: Any) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params, **extra})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _log_line(event: str, execution_id: str, timeout: float = 40) -> Dict[str, Any]:
    """The first log line with ``event.action == event`` for the execution, as shipped to
    the stack's Elasticsearch (the handler ships in batches, so it is polled)."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {ELASTICSEARCH_URL}"
    return dict(hits[0]["_source"])


# ---------------------------------------------------------------------------
# 1. sql_source: NULL ids, sparse ids, planning errors
# ---------------------------------------------------------------------------

# tag -> id: ten dense ids, two far apart, three NULL.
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


class TestSqlSplit:
    def test_every_row_arrives_once_null_ids_included_in_few_jobs(
        self, manager: httpx.Client, sql_table: str
    ) -> None:
        run = _run_key("sql")

        execution_id = _start(manager, "e2e_r2_sql", {"run": run, "table": sql_table})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        # ids 1..10, 10**6, 10**9 in windows of four by ROW_NUMBER (edges 1, 5, 9), and
        # one job for the NULL ids. Stepping by batch_size planned 250 million windows.
        assert stats["total_jobs"] == 4, stats
        assert stats["jobs_completed"] == 4, stats
        tags = [r["body"]["data"]["tag"] for r in _gaps(run, "sql")]
        assert sorted(tags) == sorted(SQL_ROWS), tags  # each row once, n1..n3 too
        per_job = sorted(j["stats"]["records_input"] for j in _jobs(manager, execution_id))
        assert per_job == [3, 4, 4, 4], per_job  # the three NULL rows, then 4 + 4 + 4

        windows = _log_line("sql_windows_planned", execution_id)
        assert (windows["method"], windows["windows"]) == ("row_number", 3), windows
        nulls = _log_line("sql_null_ids_planned", execution_id)
        assert nulls["null_rows"] == 3, nulls
        # 8: the module's own logger name, not reflowfy.reflowfy.sources.sql.
        assert windows["logger"] == "reflowfy.sources.sql", windows
        assert nulls["logger"] == "reflowfy.sources.sql", nulls

    @pytest.mark.parametrize(
        "params,expected",
        [
            ({"batch_size": 0}, "sql_source: batch_size must be an int >= 1, got 0"),
            ({"id_column": "tag"}, "id_column 'tag' must hold integers"),
            ({"scenario": "dollar"}, "-quoted string: values are bound as parameters"),
        ],
        ids=["batch_size_0", "text_id_column", "dollar_quoted_value"],
    )
    def test_a_bad_split_fails_the_run_at_planning(
        self, manager: httpx.Client, sql_table: str, params: Dict[str, Any], expected: str
    ) -> None:
        run = _run_key("sqlbad")

        execution_id = _start(manager, "e2e_r2_sql", {"run": run, "table": sql_table, **params})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        assert expected in (stats.get("error_message") or ""), stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "sql") == []

    def test_the_ident_error_does_not_show_the_value(self, manager: httpx.Client) -> None:
        run = _run_key("sqlident")
        value = f"no such table R2VALUE{uuid.uuid4().hex[:6]}"

        execution_id = _start(manager, "e2e_r2_sql", {"run": run, "table": value})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert f"got a str of {len(value)} characters that is not an identifier" in message
        assert "R2VALUE" not in message, message


# ---------------------------------------------------------------------------
# 2. retry_on=(KeyError,)
# ---------------------------------------------------------------------------


class TestRetryOnKeyError:
    def test_a_step_retry_named_for_key_error_retries_it(self, manager: httpx.Client) -> None:
        run = _run_key("kstep")

        execution_id = _start(manager, "e2e_r2_keyerror_step", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert [c["status"] for c in _gaps(run, "probe")] == [503, 200]
        (job,) = _jobs(manager, execution_id)
        assert job["stats"]["step_retries"] == {"e2e_r2_keyerror_step": 1}, job
        assert "retry_count" not in job["stats"], job  # the job itself ran once
        assert sorted(r["body"]["id"] for r in _gaps(run, "out")) == [1, 2]

    def test_a_job_retry_named_for_key_error_retries_the_job(self, manager: httpx.Client) -> None:
        run = _run_key("kjob")

        execution_id = _start(manager, "e2e_r2_keyerror_job", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        calls = _gaps(run, "probe")
        assert [c["status"] for c in calls] == [503, 200]
        assert calls[1]["at"] - calls[0]["at"] >= 0.9  # backoff_seconds=1
        (job,) = _jobs(manager, execution_id)
        assert job["state"] == "completed", job
        assert job["stats"]["retry_count"] == 1, job
        assert len(job["stats"]["error_history"]) == 1, job
        # When it failed (the console's retry timeline): the database's clock, naive UTC.
        (entry,) = job["stats"]["error_history"]
        failed_at = datetime.fromisoformat(entry["at"])
        assert abs(datetime.now(timezone.utc).replace(tzinfo=None) - failed_at) < timedelta(
            minutes=10
        ), entry
        assert sorted(r["body"]["id"] for r in _gaps(run, "out")) == [1, 2]


# ---------------------------------------------------------------------------
# 3. auth_type with no token
# ---------------------------------------------------------------------------


class TestAuthWithoutToken:
    @pytest.mark.parametrize(
        "scenario,expected",
        [
            ("bearer_empty", "auth_type 'bearer' is set but auth_token is empty"),
            ("basic_no_colon", "auth_type 'basic' needs auth_token as 'username:password'"),
        ],
    )
    def test_the_job_fails_before_any_request(
        self, manager: httpx.Client, scenario: str, expected: str
    ) -> None:
        run = _run_key("auth")

        execution_id = _start(manager, "e2e_r2_auth", {"run": run, "scenario": scenario})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        errors = manager.get(f"/executions/{execution_id}/errors").json()
        assert len(errors) == 1, errors
        assert expected in errors[0]["error_message"], errors
        (job,) = _jobs(manager, execution_id)
        assert job["attempts"] == 1, job  # a ValueError: not run again
        assert _gaps(run, "auth") == []

    def test_an_api_source_with_an_empty_token_fails_its_job(self, manager: httpx.Client) -> None:
        run = _run_key("authsrc")

        execution_id = _start(manager, "e2e_r2_api_source", {"run": run, "scenario": "empty_token"})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        assert "auth_type 'apikey' is set but auth_token is empty" in job["error_message"], job
        assert _gaps(run, "src") == []


# ---------------------------------------------------------------------------
# 4. id_based_api_source: a JSON object and response_key
# ---------------------------------------------------------------------------


class TestApiSourceResponseKey:
    def test_the_right_response_key_reads_the_records(self, manager: httpx.Client) -> None:
        run = _run_key("srcok")

        stats = _wait(manager, _start(manager, "e2e_r2_api_source", {"run": run}))

        assert stats["state"] == "completed", stats
        assert sorted(r["body"]["data"]["id"] for r in _gaps(run, "src")) == [1, 2, 3]

    def test_a_limited_and_an_unlimited_run_deliver_the_same_records(
        self, manager: httpx.Client
    ) -> None:
        for label, options, rate in (("lim", {"rate_limit": 600}, 600), ("unl", {}, None)):
            run = _run_key(label)

            execution_id = _start(manager, "e2e_r2_api_source", {"run": run}, **options)
            stats = _wait(manager, execution_id)

            assert stats["state"] == "completed", stats
            assert stats["rate_limit"] == rate, stats
            # The body names the ids, and is sent once: each record arrives once.
            assert sorted(r["body"]["data"]["id"] for r in _gaps(run, "src")) == [1, 2, 3]

    @pytest.mark.parametrize(
        "scenario,expected",
        [
            ("no_key", "set response_key to the key that holds the records (keys: users, count)"),
            (
                "missing_key",
                "response_key 'data': the response has no key 'data' (keys: users, count)",
            ),
        ],
    )
    def test_a_response_key_that_does_not_fit_fails_the_job_naming_the_keys(
        self, manager: httpx.Client, scenario: str, expected: str
    ) -> None:
        run = _run_key("srcbad")

        execution_id = _start(manager, "e2e_r2_api_source", {"run": run, "scenario": scenario})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats  # it used to complete with 0 records
        (job,) = _jobs(manager, execution_id)
        assert expected in job["error_message"], job
        assert job["attempts"] == 1, job
        assert "User 1" not in job["error_message"]  # keys only, never a value
        assert _gaps(run, "src") == []


# ---------------------------------------------------------------------------
# 5. credentials in a URL's query
# ---------------------------------------------------------------------------


class TestQueryCredentialsMasked:
    def test_stored_rows_hide_query_credentials(self, manager: httpx.Client) -> None:
        run = _run_key("mask")
        secret = f"R2SEKRET{uuid.uuid4().hex[:8]}"
        url = f"https://x.example/in?api_key={secret}1&v=1&sig={secret}2&key={secret}3"
        masked = "https://x.example/in?api_key=***&v=1&sig=***&key=***"

        execution_id = _start(manager, "e2e_r2_masked", {"run": run, "callback_url": url})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert stats["runtime_params"]["callback_url"] == masked, stats
        jobs = manager.get(f"/executions/{execution_id}/jobs")
        assert secret not in jobs.text
        assert masked in jobs.text
        stats_text = manager.get(f"/executions/{execution_id}/stats").text
        assert secret not in stats_text
        assert len(_gaps(run, "masked")) == 1  # the run itself is unaffected

    def test_query_credentials_stay_out_of_the_managers_access_log(
        self, manager: httpx.Client
    ) -> None:
        assert shutil.which("docker"), "docker is needed to read the manager's access log"
        probe = uuid.uuid4().hex
        secret = f"R2SEKRET{uuid.uuid4().hex}"

        response = manager.get(
            "/executions", params={"probe": probe, "key": secret, "sig": secret, "limit": 1}
        )

        assert response.status_code == 200, response.text
        marker = f"probe={probe}&key=***&sig=***"
        deadline = time.time() + 15
        output = ""
        while time.time() < deadline:
            result = subprocess.run(
                ["docker", "logs", "--since", "10m", MANAGER_CONTAINER],
                capture_output=True,
                text=True,
                timeout=30,
            )
            assert result.returncode == 0, result.stderr
            output = result.stdout + result.stderr
            if marker in output:
                break
            time.sleep(POLL_INTERVAL)
        assert marker in output, "no access line for the request in the manager's output"
        assert secret not in output


# ---------------------------------------------------------------------------
# 6. live job counters; resume's 404 / 409
# ---------------------------------------------------------------------------


def _listed(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    rows = manager.get("/executions", params={"pipeline": "e2e_r2_counters", "limit": 500})
    assert rows.status_code == 200, rows.text
    return dict(next(r for r in rows.json() if r["execution_id"] == execution_id))


def _settled(manager: httpx.Client, execution_id: str, timeout: float = 60) -> Dict[str, Any]:
    """Stats once no job is dispatched or running (a pause lets those finish)."""
    time.sleep(2)  # the loop checks the state about once a second
    deadline = time.time() + timeout
    states: List[str] = []
    while time.time() < deadline:
        states = [j["state"] for j in _jobs(manager, execution_id)]
        if "dispatched" not in states and "running" not in states:
            return _stats(manager, execution_id)
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"jobs still in flight after {timeout}s: {states}")


class TestLiveCounters:
    def test_a_paused_run_keeps_its_backlog_pending_and_resume_delivers_it_once(
        self, manager: httpx.Client
    ) -> None:
        # No job of a paused run is left dispatched (it waited out the hour-long
        # dispatch lease after /resume), and resuming sends the rest, each record once.
        run = _run_key("backlog")
        execution_id = _start(manager, "e2e_r2_counters", {"run": run, "jobs": 8}, rate_limit=60)
        try:
            deadline = time.time() + 60
            stats = _stats(manager, execution_id)
            while stats["jobs_completed"] < 2 and time.time() < deadline:
                time.sleep(POLL_INTERVAL)
                stats = _stats(manager, execution_id)
            paused = manager.post(f"/executions/{execution_id}/pause")
            assert paused.status_code == 200, paused.text

            settled = _settled(manager, execution_id)
            states = [j["state"] for j in _jobs(manager, execution_id)]
            assert settled["state"] == "paused", settled
            assert set(states) <= {"completed", "pending"}, states
            assert "pending" in states, states  # the pause stopped the run
            time.sleep(3)  # paused: nothing more is sent
            assert _stats(manager, execution_id)["jobs_completed"] == settled["jobs_completed"]

            resumed = manager.post(f"/executions/{execution_id}/resume")
            assert resumed.status_code == 200, resumed.text
            manager.patch(f"/executions/{execution_id}/rate-limit", json={"rate_limit": 0})
            done = _wait(manager, execution_id)
        finally:
            manager.post(f"/executions/{execution_id}/cancel")  # 409 once finished

        assert done["state"] == "completed", done
        assert done["jobs_completed"] == 8, done
        ids = sorted(
            r["body"].get("id", r["body"].get("data", {}).get("id")) for r in _gaps(run, "counters")
        )
        assert ids == list(range(8)), ids

    def test_listing_pause_resume_and_cancel_answer_with_live_counts(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("counters")
        execution_id = _start(manager, "e2e_r2_counters", {"run": run}, rate_limit=60)
        try:
            deadline = time.time() + 60
            before = _stats(manager, execution_id)
            while before["jobs_completed"] < 2 and time.time() < deadline:
                time.sleep(POLL_INTERVAL)
                before = _stats(manager, execution_id)
            assert before["state"] == "running" and before["jobs_completed"] >= 2, before

            row = _listed(manager, execution_id)
            after = _stats(manager, execution_id)

            # The row's own counters are written at drive-loop checkpoints only: a running
            # execution used to list 0 jobs completed.
            assert row["state"] == "running", row
            assert before["jobs_completed"] <= row["jobs_completed"] <= after["jobs_completed"]

            paused = manager.post(f"/executions/{execution_id}/pause")
            assert paused.status_code == 200, paused.text
            answer = paused.json()["execution"]
            assert answer["state"] == "paused"
            assert answer["jobs_completed"] >= after["jobs_completed"], answer

            settled = _settled(manager, execution_id)
            assert settled["state"] == "paused", settled
            assert answer["jobs_completed"] <= settled["jobs_completed"]
            assert settled["jobs_completed"] < 30, settled  # the pause stopped the run
            row = _listed(manager, execution_id)
            assert row["jobs_completed"] == settled["jobs_completed"], (row, settled)
            assert row["jobs_failed"] == 0

            resumed = manager.post(f"/executions/{execution_id}/resume")
            assert resumed.status_code == 200, resumed.text
            assert resumed.json()["execution"]["state"] == "running"
            assert resumed.json()["execution"]["jobs_completed"] >= settled["jobs_completed"]
            again = manager.post(f"/executions/{execution_id}/resume")
            assert again.status_code == 409, again.text
            assert again.json()["detail"] == f"Execution '{execution_id}' is not paused"

            cancelled = manager.post(f"/executions/{execution_id}/cancel")
            assert cancelled.status_code == 200, cancelled.text
            body = cancelled.json()
            assert body["execution"]["state"] == "cancelled"
            assert body["execution"]["jobs_completed"] >= settled["jobs_completed"]
        finally:
            manager.post(f"/executions/{execution_id}/cancel")  # 409 once finished

    def test_resume_answers_404_for_an_unknown_execution(self, manager: httpx.Client) -> None:
        unknown = f"e2e-r2-missing-{uuid.uuid4().hex[:8]}"

        response = manager.post(f"/executions/{unknown}/resume")

        assert response.status_code == 404, response.text
        assert response.json()["detail"] == f"Execution '{unknown}' not found"

    def test_resume_answers_409_for_a_finished_execution(self, manager: httpx.Client) -> None:
        run = _run_key("finished")
        execution_id = _start(manager, "e2e_r2_counters", {"run": run, "jobs": 2})
        stats = _wait(manager, execution_id)
        assert stats["state"] == "completed", stats

        response = manager.post(f"/executions/{execution_id}/resume")

        assert response.status_code == 409, response.text
        assert response.json()["detail"] == f"Execution '{execution_id}' is not paused"
        row = _listed(manager, execution_id)
        assert (row["jobs_completed"], row["jobs_failed"]) == (2, 0), row


# ---------------------------------------------------------------------------
# 7 + 8. the API's accept log and logger names
# ---------------------------------------------------------------------------


def test_the_api_logs_a_run_as_accepted_under_its_module_logger(
    manager: httpx.Client, api: httpx.Client
) -> None:
    run = _run_key("apilog")
    listed = api.get("/pipelines").json()["pipelines"]
    run_path = next(p["run_path"] for p in listed if p["name"] == "e2e_r2_counters")

    response = api.post(run_path, params={"run": run, "jobs": 1})

    assert response.status_code == 200, response.text
    execution_id = str(response.json()["execution_id"])
    line = _log_line("run_finished", execution_id)
    assert line["message"].startswith(f"Execution {execution_id} accepted (state="), line
    assert line["logger"] == "reflowfy.api.routes", line
    assert _wait(manager, execution_id)["state"] == "completed"

    # A module's get_logger(__name__) is that name: it was
    # reflowfy.reflowfy.reflow_manager.rate_limiter, so a level set on
    # reflowfy.reflow_manager missed it. One job a minute keeps the run open to change.
    slow = manager.post(
        "/run",
        json={
            "pipeline_name": "e2e_r2_counters",
            "runtime_params": {"run": _run_key("apilog-rate"), "jobs": 3},
            "rate_limit": 1,
        },
    )
    assert slow.status_code == 202, slow.text
    slow_id = str(slow.json()["execution_id"])
    changed = manager.patch(f"/executions/{slow_id}/rate-limit", json={"rate_limit": 600})
    assert changed.status_code == 200, changed.text
    rate_line = _log_line("rate_limit_changed", slow_id)
    assert rate_line["logger"] == "reflowfy.reflow_manager.rate_limiter", rate_line
    assert _wait(manager, slow_id)["state"] == "completed"
