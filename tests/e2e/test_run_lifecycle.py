"""E2E: how a run is retried, resumed and ended, on a running stack.

Pipelines: ``tests/e2e/test_pipelines/run_lifecycle_pipelines.py``.

1. ``/retry-failed?error_type=`` requeues the jobs that error group counts, and with content
   dedup the retry leaves out the records already acknowledged, by each destination of a list
   on its own, and ends ``completed`` when another run has sent the rest; ``GET
   /executions/{id}/jobs/{job_id}`` is the job's row of the compact list;
2. a run resumed while its job is still running sends each record once, at the rate its
   plan saved;
3. a run that failed while planning leaves no job pending;
4. a run whose jobs were all deduplicated shows its checkpoint as completed;
5. a skip reason or an error holding text Postgres cannot store breaks no later read;
6. an ``api_destination`` without a body warns that the records are not sent, once;
7. a run whose resume raises ends ``failed``;
8. a schedule that was gone from the code and is declared again counts from now;
9. a cancel in the last moment of planning leaves no job behind, a database error in a
   dispatch loop is waited out, and a loop standing by does not hold a manager's stop.
"""

import asyncio
import json
import re
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from sqlalchemy import create_engine, text

from tests.e2e.conftest import (
    API_URL,
    ELASTICSEARCH_URL,
    KAFKA_BOOTSTRAP_SERVERS,
    MOCK_HTTP_URL,
    REFLOW_MANAGER_URL,
)
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_history_housekeeping import _line_since, _restart_manager
from tests.e2e.test_reflow_manager import DATABASE_URL
from tests.e2e.test_round2_fixes import _log_line

TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        assert http.get("/health").status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


@pytest.fixture
def run() -> str:
    return f"lifecycle-{uuid.uuid4().hex[:8]}"


def _start(api: httpx.Client, pipeline: str, **params: Any) -> str:
    (path,) = [
        p["run_path"] for p in api.get("/pipelines").json()["pipelines"] if p["name"] == pipeline
    ]
    response = api.post(path, params=params)
    assert response.status_code == 200, response.text
    return str(response.json()["execution_id"])


def _stats(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = api.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + 120
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(api, execution_id)
        if stats["state"] in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish: {stats}")


def _answers(run: str, record_id: int | str) -> List[int]:
    log = httpx.get(f"{MOCK_HTTP_URL}/gaps/{run}/{record_id}", timeout=10).json()["requests"]
    return [request["status"] for request in log]


def test_a_retry_by_error_type_sends_only_what_was_not_acknowledged(
    api: httpx.Client, run: str
) -> None:
    execution_id = _start(api, "e2e_run_dedup", run=run, refuse_once=3)
    assert _wait(api, execution_id)["state"] == "failed"
    assert [_answers(run, i) for i in range(1, 6)] == [[200], [200], [503], [], []]

    (group,) = api.get(f"/executions/{execution_id}/errors", params={"group": "error_type"}).json()
    assert group["count"] == 1
    (row,) = api.get(f"/executions/{execution_id}/jobs", params={"compact": "true"}).json()
    one = api.get(f"/executions/{execution_id}/jobs/{row['job_id']}")
    assert (one.status_code, one.json()) == (200, row)
    assert api.get(f"/executions/{execution_id}/jobs/{uuid.uuid4()}").status_code == 404

    retry = f"/executions/{execution_id}/retry-failed"
    for other in ("NoSuchError", ""):  # "": the jobs without a type
        assert api.post(retry, params={"error_type": other}).json()["requeued"] == 0
    # force: the retry must not wait for the history sync, which is not what is tested here
    answer = api.post(retry, params={"error_type": group["error_type"], "force": "true"})
    assert answer.json()["requeued"] == 1, answer.text

    assert _wait(api, execution_id)["state"] == "completed"
    # Records 1 and 2 were sent a second time.
    assert [_answers(run, i) for i in range(1, 6)] == [[200], [200], [503, 200], [200], [200]]
    job = api.get(f"/executions/{execution_id}/jobs/{row['job_id']}").json()
    assert (job["stats"]["records_output"], job["stats"]["records_deduplicated"]) == (3, 2)


def _on_topic(run: str) -> List[int]:
    """The ids ``run`` wrote to the topic of ``e2e_run_fan_out``, from its start to its end now."""

    async def read() -> List[int]:
        consumer = AIOKafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            enable_auto_commit=False,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username="admin",
            sasl_plain_password="admin-secret",
        )
        await consumer.start()
        try:
            partition = TopicPartition("e2e-run-lifecycle", 0)
            consumer.assign([partition])
            end = (await consumer.end_offsets([partition]))[partition]
            await consumer.seek_to_beginning(partition)
            ids: List[int] = []
            while await consumer.position(partition) < end:
                message = await asyncio.wait_for(consumer.getone(), 30)
                value = json.loads(message.value)
                if value["run"] == run:
                    ids.append(value["id"])
            return ids
        finally:
            await consumer.stop()

    return asyncio.run(read())


def test_a_retry_leaves_out_what_each_destination_acknowledged(api: httpx.Client, run: str) -> None:
    """Kafka, then a webhook (one request a job), then one request a record, which fails at
    record 3. Record 1 is over Kafka's default ``max_request_size``."""
    execution_id = _start(api, "e2e_run_fan_out", run=run, refuse_once=3)
    assert _wait(api, execution_id)["state"] == "failed"
    assert _on_topic(run) == [1, 2, 3, 4, 5]
    assert _answers(run, "told") == [200]
    assert [_answers(run, i) for i in range(1, 6)] == [[200], [200], [503], [], []]

    answer = api.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
    assert answer.json()["requeued"] == 1, answer.text

    assert _wait(api, execution_id)["state"] == "completed"
    assert [_answers(run, i) for i in range(1, 6)] == [[200], [200], [503, 200], [200], [200]]
    assert _on_topic(run) == [1, 2, 3, 4, 5]
    assert _answers(run, "told") == [200]


def test_a_retry_with_nothing_left_to_send_is_completed(api: httpx.Client, run: str) -> None:
    """Another run has sent the rest since: the job did send records, so it is no duplicate."""
    failed = _start(api, "e2e_run_dedup", run=run, refuse_once=3)
    assert _wait(api, failed)["state"] == "failed"
    other = _wait(api, _start(api, "e2e_run_dedup", run=run, refuse_once=3))
    assert (other["state"], other["records_out"]) == ("completed", 3), other
    sent = [[200], [200], [503, 200], [200], [200]]
    assert [_answers(run, i) for i in range(1, 6)] == sent

    answer = api.post(f"/executions/{failed}/retry-failed", params={"force": "true"})
    assert answer.json()["requeued"] == 1, answer.text

    stats = _wait(api, failed)
    assert (stats["state"], stats["deduplicated_jobs"]) == ("completed", 0), stats
    (job,) = api.get(f"/executions/{failed}/jobs").json()
    assert (job["state"], job["stats"]["records_deduplicated"]) == ("completed", 5), job
    assert [_answers(run, i) for i in range(1, 6)] == sent


def _wait_for_a_running_job(api: httpx.Client, execution_id: str) -> None:
    deadline = time.time() + 60
    while _stats(api, execution_id)["jobs_running"] == 0:
        assert time.time() < deadline, "no job started"
        time.sleep(0.2)


def test_a_run_resumed_while_its_job_runs_sends_each_record_once(
    api: httpx.Client, run: str
) -> None:
    execution_id = _start(api, "e2e_run_slow", run=run, jobs=3, seconds=4)
    _wait_for_a_running_job(api, execution_id)

    assert api.post(f"/executions/{execution_id}/pause").status_code == 200
    assert api.post(f"/executions/{execution_id}/resume").status_code == 200

    # define_rate_limit cannot be asked again: the resume failed on it.
    stats = _wait(api, execution_id)
    assert stats["state"] == "completed", stats
    assert stats["rate_limit"] == 6000, stats
    assert [_answers(run, i) for i in range(1, 4)] == [[200], [200], [200]]


def _on_database(statement: str, **values: Any) -> int:
    """Run one statement; how many rows it changed."""
    engine = create_engine(DATABASE_URL)
    try:
        with engine.begin() as connection:
            return connection.execute(text(statement), values).rowcount
    finally:
        engine.dispose()


@contextmanager
def _lease_writes_refused(execution_id: str) -> Iterator[None]:
    """PostgreSQL refuses every write of this run's dispatch lease, and nothing else."""
    name = f"e2e_refuse_{uuid.uuid4().hex[:8]}"
    _on_database(
        f"CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS "
        "$$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$"
    )
    try:
        _on_database(
            f"CREATE TRIGGER {name} BEFORE UPDATE OF driver_id, driver_heartbeat_at ON executions "
            f"FOR EACH ROW WHEN (NEW.execution_id = '{execution_id}') EXECUTE FUNCTION {name}()"
        )
        yield
    finally:
        _on_database(f"DROP FUNCTION {name}() CASCADE")


def _paused_with_a_resume_that_raises(api: httpx.Client, run: str) -> str:
    """A paused run made to look planned before its rate was saved, so the resume asks
    define_rate_limit, which cannot answer then."""
    execution_id = _start(api, "e2e_run_slow", run=run, jobs=3, seconds=4)
    _wait_for_a_running_job(api, execution_id)
    assert api.post(f"/executions/{execution_id}/pause").status_code == 200
    deadline = time.time() + 60
    while _stats(api, execution_id)["jobs_running"]:  # the job in hand finishes
        assert time.time() < deadline, "the job did not finish"
        time.sleep(0.2)
    # Its loop gives the lease back after that: held, it is another loop's run to the resume.
    free = "UPDATE executions SET state = state WHERE execution_id = :id AND driver_id IS NULL"
    while not _on_database(free, id=execution_id):
        assert time.time() < deadline, "the paused loop kept its lease"
        time.sleep(0.2)
    old = "UPDATE executions SET rate_limit = NULL, mode = NULL, records_count = NULL"
    assert _on_database(f"{old} WHERE execution_id = :id", id=execution_id) == 1
    return execution_id


def test_a_run_whose_resume_raises_ends_failed(api: httpx.Client, run: str) -> None:
    """It stayed ``running`` with nothing driving it."""
    execution_id = _paused_with_a_resume_that_raises(api, run)

    assert api.post(f"/executions/{execution_id}/resume").status_code == 200

    stats = _wait(api, execution_id)
    assert stats["state"] == "failed", stats
    assert "define_rate_limit of pipeline 'e2e_run_slow' raised" in stats["error_message"], stats
    assert stats["jobs_pending"] == 0, stats
    _log_line("resume_failed", execution_id)


def test_a_failed_resume_that_cannot_be_recorded_is_logged(api: httpx.Client, run: str) -> None:
    """Its lease cannot be taken, so whether another loop drives it is not known: the run is
    left open, not failed, and the log says so."""
    execution_id = _paused_with_a_resume_that_raises(api, run)
    with _lease_writes_refused(execution_id):
        assert api.post(f"/executions/{execution_id}/resume").status_code == 200
        _log_line("execution_mark_failed_error", execution_id)
        assert _stats(api, execution_id)["state"] == "running"
    assert api.post(f"/executions/{execution_id}/cancel").status_code == 200


def test_a_database_error_in_the_dispatch_loop_is_waited_out(api: httpx.Client, run: str) -> None:
    execution_id = _start(api, "e2e_run_slow", run=run, jobs=3, seconds=3)
    _wait_for_a_running_job(api, execution_id)
    with _lease_writes_refused(execution_id):
        _log_line("dispatch_db_error", execution_id)

    stats = _wait(api, execution_id)

    assert (stats["state"], stats["jobs_completed"]) == ("completed", 3), stats
    assert [_answers(run, i) for i in range(1, 4)] == [[200], [200], [200]]


def test_a_cancel_after_the_last_job_was_planned_cancels_them_all(
    api: httpx.Client, run: str
) -> None:
    """The jobs saved after the planner's last look at the run stayed ``pending``."""
    execution_id = _start(api, "e2e_run_slow_plan_end", run=run, jobs=2, seconds=4)
    deadline = time.time() + 60
    while not _answers(run, "planned"):
        assert time.time() < deadline, "define_jobs did not get to its end"
        time.sleep(0.1)
    assert api.post(f"/executions/{execution_id}/cancel").status_code == 200

    assert _log_line("plan_aborted", execution_id)["jobs_cancelled"] == 2
    stats = _stats(api, execution_id)
    assert (stats["state"], stats["jobs_pending"], stats["jobs_cancelled"]) == ("cancelled", 0, 2)
    assert [_answers(run, i) for i in (1, 2)] == [[], []]


@pytest.mark.serial
def test_a_loop_standing_by_does_not_hold_a_managers_stop(api: httpx.Client, run: str) -> None:
    """It waits for the lease of another manager, which this one's stop need not wait for.
    The other manager is its lease, written here. Restarts the manager: serial."""
    execution_id = _start(api, "e2e_run_slow", run=run, jobs=3, seconds=3)
    _wait_for_a_running_job(api, execution_id)
    assert api.post(f"/executions/{execution_id}/pause").status_code == 200
    deadline = time.time() + 60
    free = "SELECT 1 FROM executions WHERE execution_id = :id AND driver_id IS NULL"
    while not _on_database(free, id=execution_id):
        assert time.time() < deadline, "the paused loop kept its lease"
        time.sleep(0.2)
    held = (
        "UPDATE executions SET driver_id = :driver, "
        "driver_heartbeat_at = timezone('UTC', now()) + interval '1 hour' WHERE execution_id = :id"
    )
    assert _on_database(held, driver="another-manager:e2e", id=execution_id) == 1
    assert api.post(f"/executions/{execution_id}/resume").status_code == 200
    _log_line("driver_standby", execution_id)

    try:
        _restart_manager()
        _log_line("dispatch_handed_over", execution_id)
        assert _on_database(f"{free[:-7]}= 'another-manager:e2e'", id=execution_id) == 1
    finally:
        assert api.post(f"/executions/{execution_id}/cancel").status_code == 200


@pytest.mark.serial
def test_a_schedule_declared_again_counts_from_now(api: httpx.Client) -> None:
    """Its cron time that passed while the code did not declare it fired at once. The row is
    left as a manager without the declaration leaves it. Restarts the manager: serial."""
    pipeline = "e2e_scheduled_slow_test"
    (before,) = api.get(f"/schedules/{pipeline}").json()["schedules"]
    gone = (
        "UPDATE pipeline_schedules SET enabled = 'false', "
        "next_run_at = timezone('UTC', now()) - interval '1 day' WHERE pipeline_name = :name"
    )
    assert _on_database(gone, name=pipeline) == 1
    restarted = datetime.now(timezone.utc)

    _restart_manager()

    line = _line_since("schedule_reenabled", restarted)
    assert line["pipeline_name"] == pipeline, line
    (after,) = api.get(f"/schedules/{pipeline}").json()["schedules"]
    assert after["enabled"] is True, after
    assert datetime.fromisoformat(after["next_run_at"]).replace(tzinfo=timezone.utc) > restarted
    assert after["last_execution_id"] == before["last_execution_id"], after


@pytest.mark.serial
def test_a_schedule_of_an_older_version_moves_to_the_pipelines_clock(api: httpx.Client) -> None:
    """The row is left as 1.3.5 wrote it: no zone, 09:00 in UTC. Restarts the manager: serial."""
    pipeline, where = (
        "e2e_multi_schedule_test",
        "pipeline_name = :name AND schedule_name = 'morning'",
    )
    path = f"/schedules/{pipeline}"

    def morning() -> Dict[str, Any]:
        rows = api.get(path).json()["schedules"]
        return next(row for row in rows if row["schedule_name"] == "morning")

    now = morning()["next_run_at"]
    assert now.endswith("-01-01T07:00:00")
    older = f"UPDATE pipeline_schedules SET timezone = NULL, next_run_at = :then WHERE {where}"
    assert _on_database(older, name=pipeline, then=now.replace("T07", "T09")) == 1
    assert morning()["timezone"] == "UTC"
    restarted = datetime.now(timezone.utc)

    _restart_manager()

    line = _line_since("schedule_updated", restarted)
    assert (line["pipeline_name"], line["timezone"]) == (pipeline, "Asia/Jerusalem"), line
    after = morning()
    assert (after["timezone"], after["next_run_at"]) == ("Asia/Jerusalem", now), after


def test_a_run_that_fails_while_planning_leaves_no_job_pending(api: httpx.Client, run: str) -> None:
    execution_id = _start(api, "e2e_run_broken_plan", run=run)

    stats = _wait(api, execution_id)

    assert stats["state"] == "failed", stats
    assert (stats["jobs_pending"], stats["jobs_cancelled"]) == (0, 1000), stats
    assert _log_line("unstarted_jobs_cancelled", execution_id)["jobs_cancelled"] == 1000


def test_a_deduplicated_run_shows_its_checkpoint_completed(api: httpx.Client, run: str) -> None:
    assert _wait(api, _start(api, "e2e_run_dedup", run=run))["state"] == "completed"

    stats = _wait(api, _start(api, "e2e_run_dedup", run=run))

    assert (stats["state"], stats["deduplicated_jobs"]) == ("completed", 1), stats
    assert [c["state"] for c in stats["checkpoints"]] == ["completed"], stats


def test_text_postgres_cannot_store_breaks_no_later_read(api: httpx.Client, run: str) -> None:
    """Every `->>` on such a job's stats raised: the run could not even be settled."""
    execution_id = _start(api, "e2e_run_odd_text", run=run)

    stats = _wait(api, execution_id)

    assert (stats["state"], stats["jobs_completed"], stats["jobs_failed"]) == ("failed", 1, 1)
    grouped = api.get(f"/executions/{execution_id}/errors", params={"group": "error_type"})
    assert [g["count"] for g in grouped.json()] == [1], grouped.text
    jobs = api.get(f"/executions/{execution_id}/jobs").json()
    (dropped,) = [j for j in jobs if j["state"] == "completed"]
    (failed,) = [j for j in jobs if j["state"] == "failed"]
    assert dropped["stats"]["skip_reason"] == "cut emoji ? and "
    assert "cut emoji ? and " in failed["error_message"]


def test_a_request_without_a_body_is_warned_about_once(api: httpx.Client, run: str) -> None:
    """Two runs PUT and one GETs, all without ``body=``. Only this test uses the mock's name
    ``e2e-mock-http``, and the warning is once per method and host in a manager's life."""
    metrics = httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=30).text
    (started,) = re.findall(r"^process_start_time_seconds (\S+)$", metrics, re.MULTILINE)
    for method in ("PUT", "PUT", "GET"):
        execution_id = _start(api, "e2e_run_no_body", run=run, method=method)
        assert _wait(api, execution_id)["state"] == "completed"
        # Lines are shipped in order: once this one is there, so is any warning of the run.
        _log_line("execution_finished", execution_id)
    requests = httpx.get(f"{MOCK_HTTP_URL}/gaps/{run}/trigger", timeout=10).json()["requests"]
    assert [request["body"] for request in requests] == [None, None]

    since = {"range": {"@timestamp": {"gte": int(float(started) * 1000)}}}
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": "api_request_without_body"}},
                {"match_phrase": {"message": "e2e-mock-http"}},
                since,
            ]
        }
    }
    answer = httpx.post(
        f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json={"query": query}, timeout=10
    )
    (line,) = [hit["_source"] for hit in answer.json()["hits"]["hits"]]
    assert "PUT to http://e2e-mock-http:8091 has no body" in line["message"], line
    assert "2 record(s) are not sent" in line["message"], line
