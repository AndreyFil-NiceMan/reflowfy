"""E2E: claims of docs/features/user-testing-fixes.toml checked on the running stack
(review 32, part B).

Pipelines: ``tests/e2e/test_pipelines/review32_b_pipelines.py`` (and ``e2e_gb_kafka`` of
``gaps_b_pipelines.py``). In local mode the manager runs the jobs, so what a worker prints
is in the manager container's output (``docker logs``) and what it logs is shipped to the
stack's Elasticsearch (``reflowfy-logs-*``, ``LOG_DESTINATION=elastic``).

1. ``console_destination`` prints the job's runtime params as metadata with the credentials
   hidden: an ``api_token`` as ``***``, a URL's password as ``u:***@``;
2. a health probe httpx refuses to build (a newline in a header) fails the job with the
   value withheld from the error and from the ``health_check_failed`` log; a timeout (an
   error with no message) names its type and ``scheme://host:port``; an
   ``id_based_api_source`` whose header httpx refuses names the type only;
3. an unknown ``auth_type`` on an ``id_based_api_source`` fails the run when the manager
   plans, before any request;
4. a ``kafka_destination`` record that is not JSON fails the job naming its type, not its
   value;
5. ``kafka_destination``: the producer refuses the third of three messages on hand-over;
   the retries send only that one (the first two arrive once each, and the
   ``destination_retry_resumed`` log says 2 already written); a per-record
   ``api_destination`` whose first record fails lets the three requests in flight finish
   (the retry does not send them again) and starts no new one;
6. a ``RecordDestination`` whose instance sets ``concurrency = 0`` fails the job;
7. the ``job_failed`` log line of a job whose error quotes a database URL, and the
   exception logged with it, have the password masked.
"""

import asyncio
import json
import os
import re
import shutil
import subprocess
import time
import uuid
from typing import Any, Dict, Iterator, List, Optional

import httpx
import pytest

from tests.e2e.conftest import ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MANAGER_CONTAINER = os.getenv("E2E_MANAGER_CONTAINER", "reflofy-e2e-reflow-manager")
KAFKA_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "localhost:9095")
KAFKA_SASL: Dict[str, Any] = {
    "security_protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
    "sasl_mechanism": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
    "sasl_plain_username": os.getenv("KAFKA_SASL_USERNAME", "admin"),
    "sasl_plain_password": os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
}
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


def _run_key(name: str) -> str:
    return f"r32b-{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        response = manager.get(f"/executions/{execution_id}/stats")
        assert response.status_code == 200, response.text
        stats = dict(response.json())
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _one_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline; its execution id and job row, the job in ``state``."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == state, stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == state, job
    return execution_id, job


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _items(run: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/items/{run}", timeout=10).json()["received"])


def _log_docs(
    execution_id: str, event: Optional[str] = None, timeout: float = 40
) -> List[Dict[str, Any]]:
    """The log lines shipped to Elasticsearch for the execution (``event`` lines only, if
    given), waiting until at least one is there (the handler ships in batches)."""
    filters: List[Dict[str, Any]] = [{"match_phrase": {"execution_id": execution_id}}]
    if event is not None:
        filters.append({"match_phrase": {"event.action": event}})
    body = {"query": {"bool": {"filter": filters}}, "size": 500}
    deadline = time.time() + timeout
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event or 'log'} line for {execution_id} at {ELASTICSEARCH_URL}"
    return [dict(hit["_source"]) for hit in hits]


def _manager_output(marker: str, timeout: float = 20) -> str:
    """The manager container's recent output, once it holds ``marker``."""
    assert shutil.which("docker"), "docker is needed to read the manager's output"
    deadline = time.time() + timeout
    output = ""
    while True:
        result = subprocess.run(
            ["docker", "logs", "--since", "10m", MANAGER_CONTAINER],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr
        output = result.stdout + result.stderr
        if marker in output or time.time() > deadline:
            return output
        time.sleep(POLL_INTERVAL)


# ---------------------------------------------------------------------------
# 1. console_destination hides the credentials of its metadata
# ---------------------------------------------------------------------------


def test_console_destination_hides_the_runs_credentials_in_its_metadata(
    manager: httpx.Client,
) -> None:
    run = _run_key("console")
    token = f"R32BTOKEN{uuid.uuid4().hex}"
    password = f"R32BPW{uuid.uuid4().hex}"
    params = {"run": run, "api_token": token, "dsn": f"postgresql://u:{password}@db-{run}/x"}

    _one_job(manager, "e2e_r32b_console", params, "completed")

    output = _manager_output(f'"dsn": "postgresql://u:***@db-{run}/x"')
    # The worker passes the job's runtime params as the send's metadata: printed in clear.
    assert f'"run": "{run}"' in output, "the console did not print this run's metadata"
    assert f'"dsn": "postgresql://u:***@db-{run}/x"' in output
    assert '"api_token": "***"' in output
    assert token not in output
    assert password not in output


# ---------------------------------------------------------------------------
# 2. httpx refusing a request; an error with no message
# ---------------------------------------------------------------------------


def test_a_health_probe_httpx_refuses_withholds_the_header_value(manager: httpx.Client) -> None:
    run = _run_key("hhdr")
    hidden = f"R32BHIDDEN{uuid.uuid4().hex}"

    execution_id, job = _one_job(
        manager, "e2e_r32b_health_header", {"run": run, "hidden": hidden}, "failed"
    )

    message = job["error_message"] or ""
    assert message.startswith("Destination health check failed: API destination http"), job
    assert "LocalProtocolError: (message withheld: it can quote a header value)" in message, job
    assert hidden not in message and hidden not in (job.get("error_traceback") or ""), job
    lines = _log_docs(execution_id, "health_check_failed")
    assert any("(message withheld: it can quote a header value)" in d["message"] for d in lines)
    assert hidden not in json.dumps(lines)
    assert _gaps(run, "health") == []  # nothing sent


def test_a_timeout_with_no_message_names_its_type_and_host(manager: httpx.Client) -> None:
    run = _run_key("timeout")

    _, job = _one_job(manager, "e2e_r32b_timeout", {"run": run}, "failed")

    # The message was "Request failed: " and nothing else.
    message = job["error_message"] or ""
    assert re.search(r"Request failed: ReadTimeout \(to http://[^\s/()]+\)", message), job
    assert "ReadTimeout: " not in message, job
    assert f"/items/{run}" not in message, job  # the host only, never the path


def test_an_api_sources_header_httpx_refuses_is_named_by_type_only(
    manager: httpx.Client,
) -> None:
    run = _run_key("srchdr")
    hidden = f"R32BHIDDEN{uuid.uuid4().hex}"

    execution_id, job = _one_job(
        manager,
        "e2e_r32b_source_header",
        {"run": run, "scenario": "header", "hidden": hidden},
        "failed",
    )

    message = job["error_message"] or ""
    assert "Request failed for id 1: LocalProtocolError" in message, job
    assert hidden not in message, job
    # httpx's error (quoting the value) is not chained into the stored traceback.
    assert hidden not in (job.get("error_traceback") or ""), job
    assert hidden not in manager.get(f"/executions/{execution_id}/errors").text
    assert _gaps(run, "src") == []


# ---------------------------------------------------------------------------
# 3. an unknown auth_type on an id_based_api_source
# ---------------------------------------------------------------------------


def test_an_unknown_auth_type_on_an_api_source_fails_the_run_at_planning(
    manager: httpx.Client,
) -> None:
    run = _run_key("srcauth")

    execution_id = _start(manager, "e2e_r32b_source_header", {"run": run, "scenario": "auth"})
    stats = _wait(manager, execution_id)

    # It used to plan and send every request without credentials.
    assert stats["state"] == "failed", stats
    expected = "unknown auth_type 'digest': use 'bearer', 'apikey' or 'basic'"
    assert expected in (stats.get("error_message") or ""), stats
    assert _jobs(manager, execution_id) == []
    assert _gaps(run, "src") == []


# ---------------------------------------------------------------------------
# 4. a Kafka record that is not JSON
# ---------------------------------------------------------------------------


def test_a_kafka_record_that_is_not_json_names_its_type_not_its_value(
    manager: httpx.Client,
) -> None:
    run = _run_key("notjson")

    _, job = _one_job(manager, "e2e_gb_kafka", {"run": run, "scenario": "set"}, "failed")

    message = job["error_message"] or ""
    expected = (
        "record 1 of 2 is not JSON serializable: a set value (convert it to a str, "
        "number, list or dict)"
    )
    assert expected in message, job
    assert "'x'" not in message and "'y'" not in message, job  # the type, not the value
    assert job["attempts"] == 1, job


# ---------------------------------------------------------------------------
# 5. a retry does not re-send what the failed attempt wrote
# ---------------------------------------------------------------------------


async def _resume_topic_values(run: str, expected: int) -> List[int]:
    """The ``n`` of every message of ``run`` on the resume topic (waits for
    ``expected`` of them, then a few seconds more so a duplicate would show)."""
    from aiokafka import AIOKafkaConsumer

    from tests.e2e.test_pipelines.review32_b_pipelines import RESUME_TOPIC

    consumer = AIOKafkaConsumer(
        RESUME_TOPIC,
        bootstrap_servers=KAFKA_SERVERS,
        group_id=f"e2e-r32b-resume-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        **KAFKA_SASL,
    )
    await consumer.start()
    found: List[int] = []
    try:
        deadline = time.time() + 30
        settle: Optional[float] = None
        while time.time() < deadline and (settle is None or time.time() < settle):
            batch = await consumer.getmany(timeout_ms=1000)
            for messages in batch.values():
                for message in messages:
                    value = json.loads(message.value.decode("utf-8"))
                    if value.get("run") == run:
                        found.append(int(value["n"]))
            if settle is None and len(found) >= expected:
                settle = time.time() + 3
    finally:
        await consumer.stop()
    return found


async def test_a_kafka_retry_sends_only_the_message_not_acknowledged(
    manager: httpx.Client,
) -> None:
    run = _run_key("kresume")

    execution_id, job = await asyncio.to_thread(
        _one_job, manager, "e2e_r32b_kafka_resume", {"run": run}, "failed"
    )

    message = job["error_message"] or ""
    assert "record 3 of 3" in message and "MessageSizeTooLarge" in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["step_retries"] == {"destination:KafkaDestination": 2}, stats
    # Each retry sent the whole job again: the two acknowledged messages arrived 3 times.
    assert sorted(await _resume_topic_values(run, expected=2)) == [0, 1]
    lines = await asyncio.to_thread(_log_docs, execution_id, "destination_retry_resumed")
    assert len(lines) == 2, lines  # both retries
    for line in lines:
        assert line["destination"] == "kafka_destination", line
        assert line["records_already_written"] == 2, line
        assert line["records_resent"] == 1, line
        assert "kafka_destination retry sends 1 of 3 records (2 already written)" in (
            line["message"]
        ), line


def test_a_per_record_failure_lets_requests_in_flight_finish_and_starts_no_more(
    manager: httpx.Client,
) -> None:
    run = _run_key("inflight")

    execution_id, job = _one_job(manager, "e2e_r32b_in_flight", {"run": run}, "failed")

    # Four at a time: item 0 fails at once while 1-3 are held 1.5 s. Those three finish
    # (cancelling them would leave them unmarked, and the retry would send them again),
    # no new request starts; the retry sends 0 and 4-6 the same way, then gives up.
    assert "record 1 of 12" in (job["error_message"] or ""), job
    received = sorted(int(r["item_id"]) for r in _items(run))
    assert received == [1, 2, 3, 4, 5, 6], received
    (line,) = _log_docs(execution_id, "destination_retry_resumed")
    assert line["destination"] == "api_destination", line
    assert line["records_already_written"] == 3, line
    assert line["records_resent"] == 9, line


# ---------------------------------------------------------------------------
# 6. a RecordDestination with no concurrency
# ---------------------------------------------------------------------------


def test_a_record_destination_with_concurrency_zero_fails_the_job(manager: httpx.Client) -> None:
    run = _run_key("badrouter")

    _, job = _one_job(manager, "e2e_r32b_bad_router", {"run": run}, "failed")

    # It made a request budget no request could ever acquire: the job hung.
    assert job["stats"]["error_type"] == "ValueError", job["stats"]
    message = job["error_message"] or ""
    assert "E2ER32bBadRouter.concurrency: concurrency must be an integer >= 1" in message, job
    time.sleep(1)
    assert _gaps(run, "badrouter") == []


# ---------------------------------------------------------------------------
# 7. URL passwords in log lines and logged exceptions
# ---------------------------------------------------------------------------


def test_the_job_failed_line_and_its_exception_hide_the_url_password(
    manager: httpx.Client,
) -> None:
    run = _run_key("urllog")
    password = f"R32BPW{uuid.uuid4().hex}"
    masked = f"postgresql://u:***@db-{run}/x"

    execution_id, _ = _one_job(
        manager,
        "e2e_r32b_url_error",
        {"run": run, "dsn": f"postgresql://u:{password}@db-{run}/x"},
        "failed",
    )

    (line,) = _log_docs(execution_id, "job_failed")
    assert line["message"].startswith("Job failed: "), line
    assert f"could not connect to {masked}" in line["message"], line
    assert f"could not connect to {masked}" in line["error.message"], line
    assert f"RuntimeError: could not connect to {masked}" in line["error.stack_trace"], line
    # No line of the execution carries the password.
    assert password not in json.dumps(_log_docs(execution_id))
