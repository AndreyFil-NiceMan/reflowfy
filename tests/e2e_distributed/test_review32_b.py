"""Review 32 B: claims of docs/features/user-testing-fixes.toml over Kafka and real workers.

Pipelines: ``pipelines/dist_review32_b_pipelines.py`` (and ``dist_r6_health`` of
``dist_round6_fixes_pipelines.py``). The workers log to stdout in text format (``LOG_JSON=
false``) and print there; their output is read with ``E2E_DIST_WORKER_LOGS_CMD`` (every
``reflofy-e2e-worker*`` container's by default).

1. ``console_destination`` on a worker prints the job's runtime params as metadata with the
   credentials hidden;
2. a health probe httpx refuses to build fails the worker's job with the header value
   withheld from the error and the ``health_check_failed`` line; a timeout names its type
   and ``scheme://host:port``; an ``id_based_api_source`` whose header httpx refuses names
   the type only; a server answering HEAD with 501 is healthy and the records arrive;
3. an unknown ``auth_type`` on an ``id_based_api_source`` fails the run at planning;
4. a ``kafka_destination`` record that is not JSON fails the worker's job naming its type;
5. ``kafka_destination`` retries send only the message the producer refused (the worker logs
   ``2 already written``); a per-record ``api_destination`` whose record 0 fails lets the
   requests in flight finish, so no record arrives twice, and the retry sends only the rest;
6. a ``RecordDestination`` whose instance sets ``concurrency = 0`` fails the worker's job;
7. the worker's ``Job failed`` line and the exception it logs mask a database URL's
   password.
"""

import os
import re
import subprocess
import time
import uuid
from typing import Any, Callable, Dict, List

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

TERMINAL = ("completed", "failed", "cancelled")
WORKER_LOGS_CMD = os.getenv(
    "E2E_DIST_WORKER_LOGS_CMD",
    "for c in $(docker ps --format '{{.Names}}' | grep reflofy-e2e-worker); "
    'do docker logs --since 10m "$c" 2>&1; done',
)

Params = Callable[..., Dict[str, Any]]


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline on the workers; its execution id and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, job


def _worker_output(marker: str, timeout: float = 30) -> str:
    """The workers' recent output, once it holds ``marker``."""
    deadline = time.time() + timeout
    while True:
        output = subprocess.run(
            WORKER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
        ).stdout
        if marker in output:
            return output
        assert time.time() < deadline, f"{marker!r} is not in the workers' output"
        time.sleep(1)


def _worker_lines(event: str, execution_id: str, timeout: float = 30) -> List[str]:
    """Every worker output line tagged with ``event`` and the execution."""
    tags = (f"event={event}", f"execution_id={execution_id}")
    deadline = time.time() + timeout
    while True:
        output = _worker_output(f"execution_id={execution_id}", timeout)
        lines = [line for line in output.splitlines() if all(t in line for t in tags)]
        if lines:
            return lines
        assert time.time() < deadline, f"no {event} line for {execution_id} in the workers' output"
        time.sleep(1)


# --------------------------------------------------------------------------------
# 1. console_destination on a worker
# --------------------------------------------------------------------------------


def test_console_destination_on_a_worker_hides_the_runs_credentials(
    manager: Manager, channel: str, params: Params
) -> None:
    token = f"R32BTOKEN{uuid.uuid4().hex}"
    password = f"R32BPW{uuid.uuid4().hex}"
    dsn = f"postgresql://u:{password}@db-{channel}/x"

    _one_job(manager, "dist_r32b_console", params(api_token=token, dsn=dsn), "completed")

    output = _worker_output(f'"dsn": "postgresql://u:***@db-{channel}/x"')
    # The worker passes the job's runtime params as the send's metadata: printed in clear.
    assert f'"run": "{channel}"' in output
    assert '"api_token": "***"' in output
    assert token not in output
    assert password not in output


# --------------------------------------------------------------------------------
# 2. httpx refusing a request; an error with no message; a 501 to HEAD
# --------------------------------------------------------------------------------


def test_a_health_probe_httpx_refuses_withholds_the_header_value_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    hidden = f"R32BHIDDEN{uuid.uuid4().hex}"

    execution, job = _one_job(manager, "dist_r32b_health_header", params(hidden=hidden), "failed")

    message = job["error_message"] or ""
    assert message.startswith("Destination health check failed: API destination http"), job
    assert "LocalProtocolError: (message withheld: it can quote a header value)" in message, job
    assert hidden not in message and hidden not in (job.get("error_traceback") or ""), job
    lines = _worker_lines("health_check_failed", execution)
    assert all("(message withheld: it can quote a header value)" in line for line in lines)
    assert hidden not in _worker_output(f"execution_id={execution}")
    assert sink.ids(channel) == []


def test_a_timeout_with_no_message_names_its_type_and_host_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    sink.rules(channel, record_slow_ms=3000)

    _, job = _one_job(manager, "dist_r32b_timeout", params(), "failed")

    # The message was "Request failed: " and nothing else.
    message = job["error_message"] or ""
    assert re.search(r"Request failed: ReadTimeout \(to http://[^\s/()]+\)", message), job
    assert "ReadTimeout: " not in message, job
    assert f"/record/{channel}" not in message, job  # the host only, never the path


def test_an_api_sources_header_httpx_refuses_is_named_by_type_only_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    hidden = f"R32BHIDDEN{uuid.uuid4().hex}"

    execution, job = _one_job(
        manager, "dist_r32b_source", params(scenario="header", hidden=hidden), "failed"
    )

    message = job["error_message"] or ""
    assert "Request failed for id 1: LocalProtocolError" in message, job
    assert hidden not in message, job
    # httpx's error (quoting the value) is not chained into the stored traceback.
    assert hidden not in (job.get("error_traceback") or ""), job
    assert hidden not in manager.http.get(f"/executions/{execution}/errors").text
    assert sink.ids(channel) == []


def test_a_server_answering_head_with_501_is_healthy_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # A stub server with no HEAD handler answers 501: it is up. It failed every job.
    execution = manager.run("dist_r6_health", params(head_status=501))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2])


# --------------------------------------------------------------------------------
# 3. an unknown auth_type on an id_based_api_source
# --------------------------------------------------------------------------------


def test_an_unknown_auth_type_on_an_api_source_fails_the_run_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r32b_source", params(scenario="auth"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    # It used to plan, and every worker sent its requests without credentials.
    assert stats["state"] == "failed", stats
    expected = "unknown auth_type 'digest': use 'bearer', 'apikey' or 'basic'"
    assert expected in (stats.get("error_message") or ""), stats
    assert manager.jobs(execution) == []
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. a Kafka record that is not JSON
# --------------------------------------------------------------------------------


def test_a_kafka_record_that_is_not_json_names_its_type_on_a_worker(
    manager: Manager, params: Params
) -> None:
    hidden = f"R32BHIDDEN{uuid.uuid4().hex}"

    _, job = _one_job(manager, "dist_r32b_not_json", params(hidden=hidden), "failed")

    message = job["error_message"] or ""
    expected = (
        "record 1 of 2 is not JSON serializable: a set value (convert it to a str, "
        "number, list or dict)"
    )
    assert expected in message, job
    assert hidden not in message and hidden not in (job.get("error_traceback") or ""), job
    assert job["attempts"] == 1, job  # a ValueError: not retried


# --------------------------------------------------------------------------------
# 5. a retry does not re-send what the failed attempt wrote
# --------------------------------------------------------------------------------


def test_a_kafka_retry_on_a_worker_sends_only_the_message_not_acknowledged(
    manager: Manager, params: Params
) -> None:
    execution, job = _one_job(manager, "dist_r32b_kafka_resume", params(), "failed")

    message = job["error_message"] or ""
    assert "record 3 of 3" in message and "MessageSizeTooLarge" in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["step_retries"] == {"destination:KafkaDestination": 2}, stats
    lines = _worker_lines("destination_retry_resumed", execution)
    # Each retry sent the whole job again: the two acknowledged messages three times.
    assert len(lines) == 2, lines
    for line in lines:
        assert "kafka_destination retry sends 1 of 3 records (2 already written)" in line, line


def test_a_per_record_failure_on_a_worker_lets_requests_in_flight_finish(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # Every request is held a second; id 0 is refused (503) after it, every time.
    sink.rules(channel, record_slow_ms=1000, record_fail_ids=[0])

    execution, job = _one_job(manager, "dist_r32b_in_flight", params(), "failed")

    assert "record 1 of 12" in (job["error_message"] or ""), job
    report = sink.report(channel)
    # A request cancelled after the sink got it was left unmarked, and the retry sent
    # that record again.
    assert report["duplicate_ids"] == 0, report
    received = sorted(int(i) for i in sink.ids(channel))
    assert 0 not in received, received
    (line,) = _worker_lines("destination_retry_resumed", execution)
    found = re.search(r"api_destination retry sends (\d+) of 12 records \((\d+) already", line)
    assert found, line
    resent, written = int(found.group(1)), int(found.group(2))
    # Records 1-3 were in flight with 0 when it failed: all three finished and count.
    assert written >= 3 and resent + written == 12, line


# --------------------------------------------------------------------------------
# 6. a RecordDestination with no concurrency
# --------------------------------------------------------------------------------


def test_a_record_destination_with_concurrency_zero_fails_the_workers_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, job = _one_job(manager, "dist_r32b_bad_router", params(), "failed")

    # It made a request budget no request could ever acquire: the job hung.
    assert job["stats"]["error_type"] == "ValueError", job["stats"]
    message = job["error_message"] or ""
    expected = "DistR32bBadRouterDestination.concurrency: concurrency must be an integer >= 1"
    assert expected in message, job
    time.sleep(1)
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 7. URL passwords in the worker's log lines and logged exceptions
# --------------------------------------------------------------------------------


def test_the_workers_job_failed_line_and_exception_hide_the_url_password(
    manager: Manager, channel: str, params: Params
) -> None:
    password = f"R32BPW{uuid.uuid4().hex}"
    masked = f"postgresql://u:***@db-{channel}/x"

    execution, _ = _one_job(
        manager,
        "dist_r32b_url_error",
        params(dsn=f"postgresql://u:{password}@db-{channel}/x"),
        "failed",
    )

    output = _worker_output(f"execution_id={execution}")
    lines = output.splitlines()
    assert any(
        "Job failed: " in line and f"could not connect to {masked}" in line for line in lines
    )
    # The exception logged with it: its chain holds the step's RuntimeError, and the text
    # format puts the context tags after the traceback, on its last line.
    assert any(f"RuntimeError: could not connect to {masked}" in line for line in lines)
    assert any(
        f"could not connect to {masked}" in line
        and "event=job_failed" in line
        and f"execution_id={execution}" in line
        for line in lines
    ), "the logged exception's last line, masked, was not found"
    assert password not in output
