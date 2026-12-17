"""E2E: the round-7 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round7_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. a per-record ``api_destination`` whose endpoint answers 503 once: its retry sends only
   the records the failed attempt did not write — every record arrives exactly once, the
   job completes with one ``step_retries`` and logs ``destination_retry_resumed`` (57de9bb);
2. a job whose transformations drop every record sends nothing: no request, no health
   probe (the probe answers 503), the job completes and logs ``job_sent_nothing``
   (184aede);
3. an unreachable ``api_destination`` fails its job naming ``scheme://host:port``, never
   the URL's credentials, path or query, in the send error and in the health check's
   (5fe9292);
4. ``GET /executions/{id}/jobs?state=bogus`` is a 422 naming the states (e99a0cb);
5. a declared list parameter sent in the API run route's query string is a 422 saying it
   goes in the JSON body (0375d1d);
6. a ``dedup_key`` function raising ``KeyError`` fails the job naming the function and
   the key (7b7d7cd);
7. ``sql_source``: an empty list bound in the template fails the run with
   ``SqlTemplateError``; a database error at planning is "Failed to plan jobs" without the
   bound value; ``FROM`` inside ``EXTRACT`` and ``IS DISTINCT FROM`` take a value (d5f8292);
8. ``job_retry``: the ``job_retry_exhausted`` log names the rule that refused the retry
   (275f99d);
9. this round's pipelines load with no problem reported.

Not here: a ``mode=distributed`` run on a stack whose ``KAFKA_BOOTSTRAP_SERVERS`` is the
scaffold's ``ignored:9092`` placeholder (bc23759) — this stack's compose file is rewritten
to a real Kafka (``scripts/e2e_lib.sh``), so the refusal cannot happen here; the unit tests
in ``tests/unit/test_manager_app_routes.py`` cover it. A ``kafka_destination`` retry that
resumes after a partly acknowledged batch (57de9bb) needs a broker that refuses one
message of a batch, which the stack's Kafka cannot be told to do; unit-tested in
``tests/unit/test_kafka_destination_send.py``.

1, 2 and 8 read the services' logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round6_fixes.py`` does.
"""

import os
import re
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
R7_PIPELINES = (
    "e2e_r7_resume",
    "e2e_r7_sent_nothing",
    "e2e_r7_unreachable",
    "e2e_r7_body_param",
    "e2e_r7_dedup_key",
    "e2e_r7_sql",
    "e2e_r7_retry_rule",
)
#: ``scheme://host:1`` as the unreachable destination's errors must show it.
ORIGIN = re.compile(r"\(to http://[A-Za-z0-9.-]+:1\)")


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


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any], **options: Any) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params, **options}
    resp = manager.post("/run", json=body)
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


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


def _one_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline; its execution id and job row, the job in ``state``."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == state, stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == state, job
    return execution_id, job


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
# 1. a destination retry does not re-send what the failed attempt wrote
# ---------------------------------------------------------------------------


class TestDestinationRetryResumes:
    def test_a_per_record_api_retry_sends_each_record_once(self, manager: httpx.Client) -> None:
        run = _run_key("resume")
        size = 40

        execution_id, job = _one_job(
            manager, "e2e_r7_resume", {"run": run, "size": size}, "completed"
        )

        requests = _gaps(run, "resume")
        failed = [r for r in requests if r["status"] != 200]
        delivered = sorted(r["body"]["id"] for r in requests if r["status"] == 200)
        # The retry re-sent the whole job: the records the first attempt had written
        # arrived twice, and the job said completed.
        assert len(failed) == 1, failed
        assert failed[0]["status"] == 503, failed
        assert delivered == list(range(size)), delivered
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["step_retries"] == {"destination:ApiDestination": 1}, stats
        assert stats["records_output"] == size, stats
        line = _log_line("destination_retry_resumed", execution_id)
        assert line["destination"] == "api_destination", line
        assert line["records_already_written"] >= 1, line
        assert line["records_resent"] + line["records_already_written"] == size, line
        # The failed record is among those the retry sent: it arrived after the failure.
        retried = failed[0]["body"]["id"]
        assert any(r["body"]["id"] == retried and r["at"] > failed[0]["at"] for r in requests)


# ---------------------------------------------------------------------------
# 2. a job whose transformations dropped every record sends nothing
# ---------------------------------------------------------------------------


class TestNothingLeftToSend:
    def test_a_job_with_every_record_dropped_sends_and_probes_nothing(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("nothing")

        execution_id, job = _one_job(
            manager, "e2e_r7_sent_nothing", {"run": run, "scenario": "drop"}, "completed"
        )

        # The destination's health probe answers 503: probing it failed the job, and a
        # healthy one got a POST of a body built from no records.
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["records_input"] == 3 and stats["records_output"] == 0, stats
        assert _gaps(run, "nothing") == []
        line = _log_line("job_sent_nothing", execution_id)
        assert line["records_in"] == 3, line
        assert "the transformations dropped all 3 records" in line["message"], line

    def test_the_same_job_with_records_left_does_probe_the_destination(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("something")

        _, job = _one_job(
            manager, "e2e_r7_sent_nothing", {"run": run, "scenario": "keep"}, "failed"
        )

        # The control: with records to send, the 503 probe fails the job.
        assert (job["error_message"] or "").startswith("Destination health check failed"), job
        assert _gaps(run, "nothing") == []


# ---------------------------------------------------------------------------
# 3. an unreachable API destination names its host, nothing more
# ---------------------------------------------------------------------------


class TestUnreachableDestination:
    def test_the_send_error_names_scheme_host_and_port_only(self, manager: httpx.Client) -> None:
        run = _run_key("unreach")

        _, job = _one_job(manager, "e2e_r7_unreachable", {"run": run}, "failed")

        # It was "ConnectError: All connection attempts failed", naming nothing.
        stats: Dict[str, Any] = job["stats"] or {}
        message = job["error_message"] or ""
        assert "Request failed: ConnectError" in message, job
        assert ORIGIN.search(message), job
        for secret in ("r7user", "r7secret", "r7tok", "/r7/private"):
            assert secret not in message, (secret, job)
            assert secret not in str(stats.get("error")), (secret, job)

    def test_the_health_check_names_scheme_host_and_port_only(self, manager: httpx.Client) -> None:
        run = _run_key("unreachh")

        _, job = _one_job(
            manager, "e2e_r7_unreachable", {"run": run, "scenario": "health"}, "failed"
        )

        message = job["error_message"] or ""
        assert message.startswith("Destination health check failed: "), job
        assert re.search(r"API destination http://[A-Za-z0-9.-]+:1\b", message), job
        for secret in ("r7user", "r7secret", "r7tok", "/r7/private"):
            assert secret not in message, (secret, job)


# ---------------------------------------------------------------------------
# 4. an unknown job state on /executions/{id}/jobs
# ---------------------------------------------------------------------------


class TestJobsStateFilter:
    def test_an_unknown_state_is_422_naming_the_states(self, manager: httpx.Client) -> None:
        run = _run_key("states")
        execution_id, _ = _one_job(
            manager, "e2e_r7_sent_nothing", {"run": run, "scenario": "drop"}, "completed"
        )

        response = manager.get(f"/executions/{execution_id}/jobs", params={"state": "complete"})

        # It answered 200 with [], as if the execution had no such jobs.
        assert response.status_code == 422, response.text
        detail = response.json()["detail"]
        assert detail.startswith("Unknown job state 'complete': one of "), detail
        for state in ("pending", "dispatched", "running", "completed", "failed"):
            assert state in detail, detail
        listed = manager.get(f"/executions/{execution_id}/jobs", params={"state": "completed"})
        assert listed.status_code == 200, listed.text
        assert len(listed.json()) == 1


# ---------------------------------------------------------------------------
# 5. a list parameter sent in the API run route's query string
# ---------------------------------------------------------------------------


class TestBodyParameterInTheQueryString:
    def test_a_list_parameter_in_the_query_string_says_it_goes_in_the_body(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("inquery")

        response = api.post(_run_path(api, "e2e_r7_body_param"), params={"run": run, "tags": "a"})

        # It was "unknown query parameter(s) ['tags']" while declared_parameters listed it.
        assert response.status_code == 422, response.text
        detail = response.json()["detail"]
        assert "go in the JSON request body, not the query string" in detail["error"], detail
        assert "'tags'" in detail["error"], detail
        assert "unknown" not in detail["error"], detail
        assert "tags" in detail["declared_parameters"], detail
        time.sleep(2)
        assert _gaps(run, "body") == []

    def test_the_same_parameter_in_the_body_runs(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("inbody")

        response = api.post(
            _run_path(api, "e2e_r7_body_param"), params={"run": run}, json={"tags": ["a", "b"]}
        )

        assert response.status_code == 200, response.text
        stats = _wait(manager, str(response.json()["execution_id"]))
        assert stats["state"] == "completed", stats
        assert sorted(r["body"]["tag"] for r in _gaps(run, "body")) == ["a", "b"]


# ---------------------------------------------------------------------------
# 6. a dedup_key function that raises KeyError
# ---------------------------------------------------------------------------


class TestDedupKeyFunction:
    def test_a_key_function_missing_a_key_names_the_function_and_the_key(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("dkmiss")

        _, job = _one_job(
            manager, "e2e_r7_dedup_key", {"run": run, "scenario": "missing"}, "failed"
        )

        # It failed with a bare "'order_id'".
        message = job["error_message"] or ""
        expected = "dedup_key r7_order_key: KeyError 'order_id' (a record or the params lack"
        assert expected in message, job
        assert job["attempts"] == 1, job  # a KeyError: not retried
        assert _gaps(run, "dedup") == []

    def test_records_with_the_key_are_sent(self, manager: httpx.Client) -> None:
        run = _run_key("dkok")

        _one_job(manager, "e2e_r7_dedup_key", {"run": run}, "completed")

        assert sorted(r["body"]["order_id"] for r in _gaps(run, "dedup")) == [
            f"{run}-1",
            f"{run}-2",
        ]


# ---------------------------------------------------------------------------
# 7. sql_source: an empty list, a value the database refuses, FROM taking a value
# ---------------------------------------------------------------------------


class TestSqlSource:
    def test_an_empty_list_is_refused_at_planning(
        self, manager: httpx.Client, check_postgres: None
    ) -> None:
        run = _run_key("sqlempty")

        execution_id = _start(
            manager, "e2e_r7_sql", {"run": run, "scenario": "empty_list", "statuses": []}
        )
        stats = _wait(manager, execution_id)

        # It became CAST(NULL AS INTEGER): "operator does not exist: character varying = integer".
        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert "is an empty list" in message, stats
        assert "{% if ids %}" in message, stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "sql") == []

    def test_a_database_error_at_planning_does_not_show_the_bound_value(
        self, manager: httpx.Client, check_postgres: None
    ) -> None:
        run = _run_key("sqlbad")
        value = "r7-secret@example.com"

        execution_id = _start(
            manager, "e2e_r7_sql", {"run": run, "scenario": "bad_value", "since": value}
        )
        stats = _wait(manager, execution_id)

        # It escaped as SQLAlchemy's own DataError, "[parameters: {'reflowfy_p0': '…'}]" and
        # PostgreSQL's quote of the value included.
        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert "Failed to plan jobs" in message, stats
        assert "invalid input syntax for type timestamp" in message, stats
        # The run's own params are shown as given (runtime_params); the error is not.
        assert value not in message, stats
        assert value not in str(_jobs(manager, execution_id))
        assert "[parameters:" not in message, stats
        assert _jobs(manager, execution_id) == []

    def test_from_inside_extract_and_is_distinct_from_take_a_value(
        self, manager: httpx.Client, check_postgres: None
    ) -> None:
        run = _run_key("sqlextract")

        execution_id = _start(
            manager, "e2e_r7_sql", {"run": run, "scenario": "extract", "since": "2026-01-01"}
        )
        stats = _wait(manager, execution_id)

        # Both were refused as an "identifier position" at planning.
        assert stats["state"] == "completed", stats
        assert len(_gaps(run, "sql")) == 5


# ---------------------------------------------------------------------------
# 8. job_retry: the "not retried" log names the rule
# ---------------------------------------------------------------------------


class TestJobRetryRule:
    @pytest.mark.parametrize(
        "scenario,reason",
        [
            ("never", "not retried: R7Bad, a ValueError, is in never_retry"),
            ("unlisted", "R7Unlisted is in retry_on"),
        ],
    )
    def test_the_not_retried_log_names_the_rule(
        self, manager: httpx.Client, scenario: str, reason: str
    ) -> None:
        run = _run_key(f"rule-{scenario}")

        execution_id, job = _one_job(
            manager, "e2e_r7_retry_rule", {"run": run, "scenario": scenario}, "failed"
        )

        assert job["attempts"] == 1, job
        stats: Dict[str, Any] = job["stats"] or {}
        assert not stats.get("retry_scheduled"), stats
        assert not stats.get("retry_count"), stats
        line = _log_line("job_retry_exhausted", execution_id)
        # It said "not retried: error is not retried" for both rules.
        assert reason in line["message"], line
        assert "error is not retried" not in line["message"], line
        if scenario == "unlisted":
            assert re.search(r"not retried: none of .*R7Unlisted is in retry_on$", line["message"])
        assert _gaps(run, "retry_rule") == []


# ---------------------------------------------------------------------------
# 9. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R7_PIPELINES) <= names, sorted(set(R7_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round7_fixes" in line or "e2e_r7" in line]
    assert problems == [], problems
