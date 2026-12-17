"""E2E: review fixes, part A, on a running stack.

Pipelines: ``tests/e2e/test_pipelines/review_a_pipelines.py``. They send to the mock HTTP
server's ``/gaps/{run}/{name}`` under per-test keys, so no test here reads ``/webhook``.

1. a per-record ``api_destination`` whose ``params_field`` no record of the job has (it
   is nested under ``data``, as built-in sources give records) logs
   ``api_params_field_unmatched`` once for the job, and sends the records unchanged; a
   ``params_field`` the records do have is taken off the body and logs nothing;
2. a job error raised through ``run_coroutine_sync`` (a sync step calling an async
   step's ``apply``) has no ``RuntimeError: no running event loop`` chained into its
   stored traceback;
3. the send fails where ``reflowfy test --dry-run`` does: a per-record API URL or a
   Kafka key template with no field on record 2 fails the job naming it, before the
   first request (the CLI side is ``tests/e2e/cli/test_review_cli_a.py``);
4. ``DATABASE_URL`` holding the chart's raw ``DATABASE_PASSWORD`` (``@``, ``:`` and
   ``/`` in it) connects through the manager's own database module, against the stack's
   Postgres, with a role made for the test; the same URL without ``DATABASE_PASSWORD``
   does not.

1 reads the services' logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round9_fixes.py`` does.
"""

import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from tests.e2e.conftest import ELASTICSEARCH_URL, REFLOW_MANAGER_URL, SQL_CONNECTION_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params}
    resp = manager.post("/run", json=body)
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        response = manager.get(f"/executions/{execution_id}/stats")
        assert response.status_code == 200, response.text
        stats = dict(response.json())
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {MAX_WAIT}s: {stats}")


def _one_job(
    manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str
) -> Tuple[str, Dict[str, Any]]:
    """Run a one-job pipeline; its execution id and job row, the job in ``state``."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == state, stats
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    (job,) = response.json()
    assert job["state"] == state, job
    return execution_id, dict(job)


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _log_hits(event: str, **match: str) -> List[Dict[str, Any]]:
    """Every shipped log line with ``event.action == event`` and the given fields."""
    filters: List[Dict[str, Any]] = [{"match_phrase": {"event.action": event}}]
    filters += [{"match_phrase": {key: value}} for key, value in match.items()]
    httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
    body = {"query": {"bool": {"filter": filters}}, "size": 10}
    response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
    if response.status_code != 200:
        return []
    return [dict(hit["_source"]) for hit in response.json()["hits"]["hits"]]


def _log_lines(event: str, timeout: float = 40, **match: str) -> List[Dict[str, Any]]:
    """The lines of ``event`` matching the fields, once at least one has been shipped (the
    handler ships in batches, so it is polled)."""
    deadline = time.time() + timeout
    while True:
        hits = _log_hits(event, **match)
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log matching {match} at {ELASTICSEARCH_URL}"
    return hits


# ---------------------------------------------------------------------------
# 1. a params_field no record has is reported
# ---------------------------------------------------------------------------


class TestParamsFieldUnmatched:
    def test_a_params_field_nested_under_data_is_logged_once_for_the_job(
        self, manager: httpx.Client
    ) -> None:
        top_run, nested_run = _run_key("pftop"), _run_key("pfnested")

        # First the records that have the field, then the ones that do not: once the
        # second run's line is shipped, a line of the first would be too.
        top, _ = _one_job(
            manager, "e2e_rva_params_field", {"run": top_run, "scenario": "top"}, "completed"
        )
        nested, _ = _one_job(
            manager, "e2e_rva_params_field", {"run": nested_run, "scenario": "nested"}, "completed"
        )

        # The field is request metadata: taken off the body when the records have it.
        assert [r["body"] for r in _gaps(top_run, "pf")] == [{"id": 1}, {"id": 2}]
        # Nested under "data" it is not a top-level key: nothing was taken from it.
        bodies = [r["body"] for r in _gaps(nested_run, "pf")]
        assert bodies == [
            {"data": {"id": 1, "query": {"tag": "a"}}},
            {"data": {"id": 2, "query": {"tag": "b"}}},
        ], bodies
        # It was ignored without a word.
        (line,) = _log_lines("api_params_field_unmatched", execution_id=nested)
        assert "params_field 'query' is on none of the 2 records" in line["message"], line
        assert "it is a top-level key, not a path" in line["message"], line
        assert line["records"] == 2, line
        assert _log_hits("api_params_field_unmatched", execution_id=top) == []


# ---------------------------------------------------------------------------
# 2. no "no running event loop" chained to a job's error
# ---------------------------------------------------------------------------


class TestNoLoopProbeContext:
    def test_an_error_through_run_coroutine_sync_has_no_loop_probe_in_its_traceback(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("inner")

        _, job = _one_job(manager, "e2e_rva_async_inner", {"run": run}, "failed")

        traceback = job.get("error_traceback") or ""
        assert "e2e rva inner async step failed" in traceback, job
        assert "run_coroutine_sync" in traceback, traceback  # it went through it
        # Every such traceback began with this, read as a framework bug.
        assert "no running event loop" not in traceback, traceback
        assert _gaps(run, "inner") == []


# ---------------------------------------------------------------------------
# 3. the send fails where the dry run does
# ---------------------------------------------------------------------------


class TestSendFailsWhereTheDryRunDoes:
    @pytest.mark.parametrize(
        "to,expected",
        [
            ("api", "api_destination: url placeholder {tenant} has no matching field"),
            ("kafka_key", "kafka_destination: key placeholder {tenant} has no matching field"),
        ],
        ids=["api", "kafka_key"],
    )
    def test_a_template_with_no_field_on_record_two_fails_before_any_send(
        self, manager: httpx.Client, to: str, expected: str
    ) -> None:
        run = _run_key(f"dry{to}")

        _, job = _one_job(manager, "e2e_rva_dry", {"run": run, "to": to}, "failed")

        message = job["error_message"] or ""
        assert f"{expected} on record 2 of 2" in message, job
        assert _gaps(run, "a") == []  # every record's URL is built before the first send

    def test_each_record_is_sent_to_its_own_url(self, manager: httpx.Client) -> None:
        run = _run_key("dryok")

        _one_job(manager, "e2e_rva_dry", {"run": run, "to": "api", "complete": "yes"}, "completed")

        assert [r["body"]["id"] for r in _gaps(run, "a")] == [1]
        assert [r["body"]["id"] for r in _gaps(run, "b")] == [2]


# ---------------------------------------------------------------------------
# 4. DATABASE_PASSWORD percent-encoded into DATABASE_URL
# ---------------------------------------------------------------------------

#: Connects as the manager does (its module builds the engine from database_url()) and
#: prints the host it reached and the role it is; never the URL.
CONNECT = (
    "from sqlalchemy import text\n"
    "from reflowfy.reflow_manager.database import engine\n"
    "with engine.connect() as connection:\n"
    "    user = connection.execute(text('select current_user')).scalar()\n"
    "print(engine.url.host, user)\n"
    "engine.dispose()\n"
)


@pytest.fixture
def role_with_url_characters() -> Iterator[Tuple[str, str]]:
    """A login role on the stack's Postgres whose password holds '@', ':' and '/'."""
    admin = create_engine(SQL_CONNECTION_URL, isolation_level="AUTOCOMMIT")
    role = f"rva_{uuid.uuid4().hex[:10]}"
    password = f"rva@{uuid.uuid4().hex[:8]}:p/w"
    with admin.connect() as connection:
        # Not text(): it reads ":p" in the password as a bind parameter.
        connection.exec_driver_sql(f"CREATE ROLE {role} LOGIN PASSWORD '{password}'")
    try:
        yield role, password
    finally:
        with admin.connect() as connection:
            connection.exec_driver_sql(f"DROP ROLE IF EXISTS {role}")
        admin.dispose()


def _connect_as_the_manager(
    url: str, password: Optional[str]
) -> "subprocess.CompletedProcess[str]":
    env = {k: v for k, v in os.environ.items() if k not in ("DATABASE_URL", "DATABASE_PASSWORD")}
    env["DATABASE_URL"] = url
    if password is not None:
        env["DATABASE_PASSWORD"] = password
    return subprocess.run(
        [sys.executable, "-c", CONNECT],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


class TestDatabasePassword:
    def test_the_charts_raw_password_in_the_url_connects(
        self, role_with_url_characters: Tuple[str, str]
    ) -> None:
        role, password = role_with_url_characters
        admin = make_url(SQL_CONNECTION_URL)
        # As the chart builds it: postgresql://user:$(DATABASE_PASSWORD)@host…, verbatim.
        url = f"postgresql://{role}:{password}@{admin.host}:{admin.port}/{admin.database}"

        connected = _connect_as_the_manager(url, password)
        without = _connect_as_the_manager(url, None)

        output = (connected.stdout + connected.stderr).replace(password, "<password>")
        assert connected.returncode == 0, output
        assert connected.stdout.split() == [str(admin.host), role], output
        # The '@' in the password moved the host: the same URL, not encoded, fails.
        assert without.returncode != 0, "the raw URL connected without DATABASE_PASSWORD"
