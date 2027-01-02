"""
E2E tests for ``record_rate_limit``: records per minute, applied by the worker as it sends.

Runs ``e2e_record_rate_test`` (600 records a minute, 10 a second) and checks when the
records arrived: on the mock webhook server (each request is timestamped) and on Kafka
(each message's timestamp). The bucket starts with one token and holds about a second's
worth, so N records cannot arrive in less than (N - 1) / 10 seconds after the bucket was
made. Not after the first record: the bucket fills while the run waits for its first job
(slow on a loaded host), so the first second's records may arrive at once.

Prerequisites:
    - Mock webhook server on localhost:8091 (tests.e2e.destinations.mock_api_server)
    - Kafka on localhost:9095 (docker-compose.e2e-infra.yml)
    - ReflowManager on localhost:8002

Run:
    pytest tests/e2e/test_record_rate_limit.py -v
"""

import asyncio
import json
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

import httpx
import pytest
from aiokafka import AIOKafkaConsumer

from tests.e2e.conftest import SQL_CONNECTION_URL
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.received_traces import attribute, job_traces, root
from tests.e2e.test_pipelines.each_record import each_record

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_API_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091").removesuffix("/webhook")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
TOPIC = os.getenv("E2E_KAFKA_CONCURRENCY_TOPIC", "e2e-kafka-concurrency")
PIPELINE_NAME = "e2e_record_rate_test"
MAX_WAIT = 120
FINISHED = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager():
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


@pytest.fixture
def run_key() -> str:
    return f"record-rate-{uuid.uuid4().hex[:10]}"


def _start(manager: httpx.Client, params: Dict[str, Any], **body: Any) -> str:
    resp = manager.post(
        "/run", json={"pipeline_name": PIPELINE_NAME, "runtime_params": params, **body}
    )
    assert resp.status_code == 202, f"/run failed {resp.status_code}: {resp.text}"
    return resp.json()["execution_id"]


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in FINISHED and not stats.get("jobs_running"):
            break
        time.sleep(POLL_INTERVAL)
    stats["execution_id"] = execution_id
    return stats


def _run_and_wait(manager: httpx.Client, params: Dict[str, Any], **body: Any) -> Dict[str, Any]:
    return _wait(manager, _start(manager, params, **body))


def _items(run_key: str) -> List[Dict[str, Any]]:
    return httpx.get(f"{MOCK_API_URL}/items/{run_key}", timeout=10.0).json()["received"]


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    return manager.get(f"/executions/{execution_id}/jobs").json()


def _span(times: List[float]) -> float:
    return max(times) - min(times)


def _busiest_second(times: List[float]) -> int:
    ordered = sorted(times)
    return max(sum(1 for t in ordered[i:] if t - start < 1.0) for i, start in enumerate(ordered))


@pytest.fixture(scope="module", autouse=True)
def require_mock_server():
    r = httpx.get(f"{MOCK_API_URL}/health", timeout=5.0)
    assert r.status_code == 200, f"Mock API server unhealthy: {r.status_code}"


class TestPerRequestPacing:
    def test_records_arrive_at_the_rate_and_the_jobs_say_they_waited(self, manager, run_key):
        # Jobs of 25: more than the bucket ever holds (10), so each one has to wait.
        stats = _run_and_wait(manager, {"run": run_key, "count": 50, "batch_size": 25})

        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 600
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 51))  # once each
        times = [r["at"] for r in received]
        # The bucket fills from the moment the run starts, so a first job that starts late
        # (a busy machine) finds up to 10 tokens; the other 40 come at 10 a second.
        assert _span(times) >= 3.5, _span(times)
        # A second never holds more than what the bucket holds (one second's worth, 10) plus
        # what accrues in that second (10): the jobs run back to back and spend each lease
        # as they take it, so nothing waits in the worker's hands. A few more than those 20
        # may arrive together when the machine holds some of them up. Sending the 50 at once
        # would break it.
        assert _busiest_second(times) <= 25, _busiest_second(times)
        jobs = _jobs(manager, stats["execution_id"])
        assert sum(j["stats"]["record_rate_tokens"] for j in jobs) == 50
        assert all(j["stats"]["record_rate_limit"] == 600 for j in jobs)
        # Paid per request: one paced send per record. Whether a job also slept depends on
        # how fast it sends (requests slower than the rate leave nothing to wait for), so
        # the wait is checked where it is certain: the batch-paced custom destination.
        assert [j["stats"]["record_rate_sends"] for j in jobs] == [25, 25], jobs

    def test_the_run_override_replaces_the_pipeline_rate(self, manager, run_key):
        # Slower than the pipeline's 600 a minute, so the clock can tell: the manager's other
        # runs share its process and may slow this one down, never speed it up. The bucket
        # holds 2, and the other 6 come at 2 a second; at 600 all 8 take under a second.
        slower = _run_and_wait(
            manager, {"run": run_key, "count": 8, "batch_size": 8}, record_rate_limit=120
        )
        assert (slower["state"], slower["record_rate_limit"]) == ("completed", 120), slower
        times = [r["at"] for r in _items(run_key)]
        assert len(times) == 8
        assert _span(times) >= 2.5, _span(times)

    def test_a_faster_override_leaves_nothing_to_wait_for(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 60, "batch_size": 30}, record_rate_limit=60000
        )

        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 60000
        assert len(_items(run_key)) == 60
        # What the pacer did, not how long the run took: see the test above.
        for ran in _jobs(manager, stats["execution_id"]):
            assert ran["stats"]["record_rate_limit"] == 60000, ran
            assert ran["stats"]["record_rate_wait_seconds"] < 1, ran

    def test_a_run_with_no_record_limit_is_not_paced(self, manager, run_key):
        # record_rate_limit=0 on /run: no bucket is made, the worker builds no pacer and
        # every request goes out unpaced, as for a pipeline with no record limit at all.
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 60, "batch_size": 30}, record_rate_limit=0
        )

        assert stats["state"] == "completed", stats
        assert not stats.get("record_rate_limit"), stats
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 61))
        for job in _jobs(manager, stats["execution_id"]):
            assert "record_rate_tokens" not in job["stats"], job["stats"]
            assert "record_rate_limit" not in job["stats"], job["stats"]

    def test_a_pipeline_with_no_record_limit_makes_no_bucket_and_no_pacer(self, manager, run_key):
        # e2e_large_push declares no record limit: the drive loop makes no record bucket,
        # each job finds none and sends unpaced, and its stats carry no record_rate_* keys.
        resp = manager.post(
            "/run",
            json={
                "pipeline_name": "e2e_large_push",
                "runtime_params": {"run": run_key, "records": [{"id": i} for i in range(40)]},
            },
        )
        assert resp.status_code == 202, resp.text
        stats = _wait(manager, resp.json()["execution_id"])

        assert stats["state"] == "completed", stats
        assert not stats.get("record_rate_limit"), stats
        got = httpx.get(f"{MOCK_API_URL}/gaps/{run_key}/large_push", timeout=30).json()
        assert sum(r["body"]["count"] for r in got["requests"]) == 40, got
        jobs = _jobs(manager, stats["execution_id"])
        assert len(jobs) == 2
        assert all("record_rate_tokens" not in j["stats"] for j in jobs), jobs


class TestThroughTheApi:
    def test_the_public_run_route_forwards_record_rate_limit(self, manager, run_key):
        listed = httpx.get(f"{API_URL}/pipelines", timeout=30).json()["pipelines"]
        (entry,) = [p for p in listed if p["name"] == PIPELINE_NAME]
        assert entry["record_rate_limit"] == 600

        response = httpx.post(
            f"{API_URL}/pipelines/{PIPELINE_NAME}/run",
            params={
                "mode": "local",
                "record_rate_limit": 60000,
                "run": run_key,
                "count": 10,
                "batch_size": 10,
            },
            timeout=30,
        )

        assert response.status_code == 200, response.text
        assert response.json()["record_rate_limit"] == 60000
        stats = _wait(manager, response.json()["execution_id"])
        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 60000
        assert len(_items(run_key)) == 10


class TestOtherDestinations:
    def test_a_destination_of_the_users_own_is_paced_per_record(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 20, "batch_size": 20, "dest": "custom"}
        )

        assert stats["state"] == "completed", stats
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 21))
        # One job: it waits for all 20 tokens, then sends them together. The bucket (10,
        # made with 1 token after the run started) holds the 20th no sooner than 1.9 s
        # after the start, so no record arrives before then.
        started = datetime.fromisoformat(stats["started_at"]).replace(tzinfo=timezone.utc)
        assert min(r["at"] for r in received) - started.timestamp() >= 1.9, received
        (job,) = _jobs(manager, stats["execution_id"])
        assert job["stats"]["record_rate_tokens"] == 20
        assert job["stats"]["record_rate_sends"] == 1  # the default pacing: one batch
        assert job["stats"]["record_rate_wait_seconds"] >= 0.8, job["stats"]
        assert stats["record_rate"]["jobs_waited"] == 1, stats["record_rate"]
        assert stats["record_rate"]["wait_seconds"] >= 0.8, stats["record_rate"]

    def test_the_console_is_sent_in_paced_slices(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 20, "batch_size": 20, "dest": "console"}
        )

        assert stats["state"] == "completed", stats
        (job,) = _jobs(manager, stats["execution_id"])
        assert job["stats"]["record_rate_tokens"] == 20
        # Two slices of a second's worth (10 at 600/min): one paced batch would be 1.
        assert job["stats"]["record_rate_sends"] == 2, job["stats"]
        # 20 tokens, of which a job that starts late finds up to 10 in the bucket.
        assert job["stats"]["record_rate_wait_seconds"] >= 0.8, job["stats"]

    def test_a_jobs_unused_tokens_go_to_the_next_job(self, manager, run_key):
        # 1000 a second: each job leases up to 100 and sends 5, so the jobs after the first
        # mostly send from what the one before left on the worker.
        stats = _run_and_wait(
            manager,
            {"run": run_key, "count": 30, "batch_size": 5, "dest": "console"},
            record_rate_limit=60000,
        )

        assert stats["state"] == "completed", stats
        jobs = _jobs(manager, stats["execution_id"])
        assert len(jobs) == 6
        assert sum(j["stats"]["record_rate_tokens"] for j in jobs) == 30
        assert sum(j["stats"]["record_rate_carried"] for j in jobs) > 0, jobs

    def test_kafka_messages_arrive_once_each_and_paced(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 30, "batch_size": 30, "dest": "kafka"}
        )

        assert stats["state"] == "completed", stats
        messages = asyncio.run(_consume_run(run_key, expected=30))
        assert sorted(i for i, _ in messages) == list(range(1, 31))
        # Slices of 10 (a second's worth), each sent when its tokens are there.
        timestamps = [ts / 1000 for _, ts in messages]
        assert _span(timestamps) >= 1.5, _span(timestamps)
        (job,) = _jobs(manager, stats["execution_id"])
        assert job["stats"]["record_rate_sends"] == 3, job["stats"]

    def test_a_batch_api_destination_is_refused(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 5, "batch_size": 5, "dest": "batch_api"}
        )

        assert stats["state"] == "failed", stats
        errors = manager.get(f"/executions/{stats['execution_id']}/errors").json()
        assert len(errors) == 1
        assert "per_record=True" in errors[0]["error_message"], errors[0]


class TestCancel:
    def test_cancel_stops_a_job_that_is_waiting_for_tokens(self, manager, run_key):
        # 60 records in one job at 600/min: about 6 s of sending.
        execution_id = _start(manager, {"run": run_key, "count": 60, "batch_size": 60})
        deadline = time.time() + MAX_WAIT
        while time.time() < deadline and len(_items(run_key)) < 5:
            time.sleep(POLL_INTERVAL)
        assert len(_items(run_key)) >= 5

        assert manager.post(f"/executions/{execution_id}/cancel").status_code == 200
        stats = _wait(manager, execution_id)

        assert stats["state"] == "cancelled", stats
        (job,) = _jobs(manager, execution_id)
        assert job["state"] == "cancelled", job
        assert "execution ended" in (job["error_message"] or "")
        assert job["stats"]["record_rate_stopped"] is True, job["stats"]
        sent = len(_items(run_key))
        assert sent < 60, sent
        time.sleep(1.5)
        assert len(_items(run_key)) == sent  # nothing more after it stopped


def _wait_for_items(run_key: str, at_least: int) -> None:
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline and len(_items(run_key)) < at_least:
        time.sleep(POLL_INTERVAL)
    assert len(_items(run_key)) >= at_least


def _change(client: httpx.Client, execution_id: str, **rates: Any) -> Dict[str, Any]:
    response = client.patch(f"/executions/{execution_id}/rate-limit", json=rates)
    assert response.status_code == 200, response.text
    return response.json()


class TestChangingTheRateMidRun:
    def test_a_rate_change_while_another_writer_makes_the_bucket_lands(self, manager, run_key):
        """The PATCH creates a missing bucket while another session is inserting it, as
        the drive loop does at its start. Read first, the PATCH found it missing, its
        insert waited on the other and then failed on the primary key: a 500. This test
        is that other session: it holds the insert open until the PATCH waits on it. The
        bucket is the job bucket of a run with no job rate, which only the PATCH makes
        (the loop makes the record bucket of this pipeline, which declares a record
        rate, at its start: holding that one raced the loop)."""
        from concurrent.futures import ThreadPoolExecutor

        from sqlalchemy import create_engine, text

        from tests.e2e.test_reflow_manager import DATABASE_URL

        # One job of 60 records at 600/min: about 6 s of sending, no job rate
        execution_id = _start(manager, {"run": run_key, "count": 60, "batch_size": 60})
        engine = create_engine(DATABASE_URL)
        try:
            with engine.connect() as other, ThreadPoolExecutor(1) as pool:
                insert = other.begin()
                other.execute(
                    text(
                        "INSERT INTO rate_limit_state"
                        " (pipeline_name, tokens, max_tokens, refill_rate, last_update)"
                        " VALUES (:key, 1, 1, 1, now() AT TIME ZONE 'utc')"
                    ),
                    {"key": f"{PIPELINE_NAME}:{execution_id}"},
                )
                patch = pool.submit(
                    manager.patch,
                    f"/executions/{execution_id}/rate-limit",
                    json={"rate_limit": 6000},
                )
                time.sleep(2)  # the PATCH is waiting on this insert's key now
                assert not patch.done(), patch.result().text
                insert.commit()
                answer = patch.result(timeout=30)
        finally:
            engine.dispose()
        assert answer.status_code == 200, answer.text
        stats = _wait(manager, execution_id)
        assert stats["state"] == "completed", stats
        assert stats["rate_limit"] == 6000
        assert len(_items(run_key)) == 60

    def test_raising_the_record_rate_speeds_up_a_job_already_sending(self, manager, run_key):
        # One job of 45 records at 300/min: about 9 s of sending.
        execution_id = _start(
            manager, {"run": run_key, "count": 45, "batch_size": 45}, record_rate_limit=300
        )
        _wait_for_items(run_key, 5)

        changed = _change(manager, execution_id, record_rate_limit=60000)
        stats = _wait(manager, execution_id)

        assert changed["old"]["record_rate_limit"] == 300
        assert changed["new"]["record_rate_limit"] == 60000
        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 60000 and stats["rate_limit_changed_at"]
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 46))
        # The rest wait for nothing: at 300/min the job sleeps 8 to 9 s in all. The sleeps and
        # not the arrivals, which the manager's other runs may slow down.
        (ran,) = _jobs(manager, execution_id)
        assert ran["stats"]["record_rate_wait_seconds"] < 5, ran["stats"]

    def test_a_record_limit_set_on_a_run_without_one_paces_the_jobs_after_it(
        self, manager, run_key
    ):
        # Planned with no record limit, jobs queued out one a second (rate_limit 60): the
        # first may send before the limit arrives, and a worker keeps the rate it read for
        # up to a second, so the second may too; every job after that is paced by it.
        execution_id = _start(
            manager,
            {"run": run_key, "count": 50, "batch_size": 10},
            record_rate_limit=0,
            rate_limit=60,
        )
        _change(manager, execution_id, record_rate_limit=300)  # 5 a second
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert len(_items(run_key)) == 50
        jobs = _jobs(manager, execution_id)
        paced = [j for j in jobs if j["stats"].get("record_rate_limit") == 300]
        assert len(paced) >= 3, jobs
        assert all(j["stats"]["record_rate_tokens"] == 10 for j in paced)
        # The paced records arrive at 5 a second, after at most a second's worth in the bucket
        # (the job rate alone would let all 50 out in about 4 s). Not the jobs' own waits: on a
        # busy machine the sends take so long that the tokens are there already.
        span = _span([r["at"] for r in _items(run_key)])
        assert span >= 0.9 * (10 * len(paced) - 5) / 5, (span, paced)

    def test_raising_the_job_rate_dispatches_the_rest_at_once(self, manager, run_key):
        # At one job a minute the other 7 take 7 minutes, and _wait gives up after 2: that
        # the run completes says the new rate came. Not how fast it did: the manager's other
        # runs share its process.
        execution_id = _start(
            manager,
            {"run": run_key, "count": 40, "batch_size": 5},
            rate_limit=1,
            record_rate_limit=60000,
        )
        _wait_for_items(run_key, 5)

        changed = _change(manager, execution_id, rate_limit=6000)
        stats = _wait(manager, execution_id)

        assert changed["changed"] == ["rate_limit"]
        assert changed["new"]["record_rate_limit"] == 60000  # left out: kept
        assert stats["state"] == "completed", stats
        assert stats["rate_limit"] == 6000
        assert len(_items(run_key)) == 40

    def test_lifting_the_job_rate_through_the_public_api(self, manager, run_key):
        # 5 more minutes at this rate, as above.
        execution_id = _start(
            manager,
            {"run": run_key, "count": 30, "batch_size": 5},
            rate_limit=1,
            record_rate_limit=60000,
        )
        _wait_for_items(run_key, 5)

        response = httpx.patch(
            f"{API_URL}/executions/{execution_id}/rate-limit", json={"rate_limit": 0}, timeout=30
        )
        assert response.status_code == 200, response.text
        assert response.json()["new"]["rate_limit"] is None
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert len(_items(run_key)) == 30
        ended = httpx.patch(
            f"{API_URL}/executions/{execution_id}/rate-limit", json={"rate_limit": 5}, timeout=30
        )
        assert ended.status_code == 409, ended.text
        empty = httpx.patch(f"{API_URL}/executions/{execution_id}/rate-limit", json={}, timeout=30)
        assert empty.status_code == 422, empty.text
        unknown = httpx.patch(
            f"{API_URL}/executions/no-such-run/rate-limit", json={"rate_limit": 5}, timeout=30
        )
        assert unknown.status_code == 404, unknown.text

    def test_lifting_the_record_rate_lets_a_waiting_job_finish(self, manager, run_key):
        # One job of 45 records at 300/min: about 9 s of sending.
        execution_id = _start(
            manager, {"run": run_key, "count": 45, "batch_size": 45}, record_rate_limit=300
        )
        _wait_for_items(run_key, 5)

        _change(manager, execution_id, record_rate_limit=0)
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert stats["record_rate_limit"] == 0
        assert len(_items(run_key)) == 45
        (job,) = _jobs(manager, execution_id)
        # At 300/min the job sleeps 8 to 9 s in all.
        assert job["stats"]["record_rate_wait_seconds"] < 5, job["stats"]
        assert job["state"] == "completed" and job["stats"]["record_rate_tokens"] == 45


async def _consume_run(run: str, expected: int, timeout: float = 60.0) -> List[Any]:
    """(id, timestamp ms) of every message of ``run`` on the topic."""
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"e2e-record-rate-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_plain_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
        sasl_plain_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
    )
    await consumer.start()
    found: List[Any] = []
    try:
        deadline = time.time() + timeout
        while time.time() < deadline and len(found) < expected:
            batch = await consumer.getmany(timeout_ms=1000, max_records=1000)
            for messages in batch.values():
                for msg in messages:
                    value = json.loads(msg.value.decode("utf-8"))
                    if isinstance(value, dict) and value.get("run") == run:
                        found.append((value["id"], msg.timestamp))
    finally:
        await consumer.stop()
    return found


# ----- a record-limited run keeps few jobs in flight, and its logs say what the limit did ---

LOGS_ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")


def _manager_events(execution_id: str, *events: str) -> Dict[str, List[Dict[str, Any]]]:
    """The services' log lines of ``execution_id``, by event, once each event is there.

    As the e2e stack ships them to Elasticsearch (``reflowfy-logs-*``, LOG_DESTINATION
    elastic). In local mode the jobs run in the manager, so the workers' lines are there too.
    """
    query = {
        "bool": {
            "filter": [
                {"terms": {"event.action.keyword": list(events)}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + 30  # the handler ships in batches
    found: Dict[str, List[Dict[str, Any]]] = {}
    while time.time() < deadline:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10.0)
        hits = httpx.post(
            f"{LOGS_ES_URL}/reflowfy-logs-*/_search",
            json={"query": query, "size": 200},
            timeout=10.0,
        ).json()["hits"]["hits"]
        found = {event: [] for event in events}
        for hit in hits:
            found[hit["_source"]["event.action"]].append(hit["_source"])
        if all(found.values()):
            return found
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"not every event of {events} logged for {execution_id}: {found}")


class TestInFlightCapAndLogs:
    def test_the_run_caps_its_jobs_in_flight_and_logs_what_the_limit_did(self, manager, run_key):
        # 3 jobs of 4 records at 120/min: the cap is 2 jobs (per 6000 records/min). The bucket
        # holds 2 records and refills one in half a second, so each job waits. At 10 a second
        # a loaded machine sent them no faster than the bucket refilled, and none did.
        params = {"run": run_key, "count": 12, "batch_size": 4}
        stats = _run_and_wait(manager, params, record_rate_limit=120)

        assert stats["state"] == "completed", stats
        totals = stats["record_rate"]
        assert totals["jobs_limited"] == 3, totals
        assert totals["records"] == 12, totals
        waits = [
            j["stats"]["record_rate_wait_seconds"] for j in _jobs(manager, stats["execution_id"])
        ]
        assert min(waits) > 0 and totals["jobs_waited"] == 3, (totals, waits)
        assert totals["wait_seconds"] == pytest.approx(sum(waits), abs=0.01), (totals, waits)
        assert totals["jobs_stopped"] == 0, totals

        events = _manager_events(
            stats["execution_id"],
            "record_rate_in_flight_capped",
            "record_rate_paced",
            "record_rate_summary",
        )
        # 2 jobs until one finished, then 5 s of 2 records a second in jobs of 4: 3.
        capped = sorted(events["record_rate_in_flight_capped"], key=lambda e: e["@timestamp"])
        assert [c["in_flight_cap"] for c in capped] == [2, 3], capped
        assert all(c["record_rate_limit"] == 120 for c in capped), capped
        assert capped[-1]["records_per_job"] == 4, capped
        paced = events["record_rate_paced"]
        assert all(p["record_rate_limit"] == 120 for p in paced), paced
        assert all(p["records_per_minute"] > 0 and p["send_seconds"] > 0 for p in paced), paced
        (summary,) = events["record_rate_summary"]
        assert summary["record_rate_records"] == 12, summary
        assert summary["record_rate_jobs_limited"] == 3, summary
        assert summary["record_rate_wait_seconds"] == totals["wait_seconds"], summary


class TestReflowfyTest:
    """``reflowfy test`` sends at the record rate too: it used to send unpaced, so a
    pipeline tried locally ran at full speed against the real destination."""

    @staticmethod
    def _preview(params: Dict[str, Any], **options: Any) -> Any:
        from reflowfy.cli.commands.preview_report import TestOptions
        from reflowfy.cli.commands.test import run_pipeline_test
        from reflowfy.core.registry import pipeline_registry
        from tests.e2e.test_pipelines import record_rate_pipeline  # registers it

        assert record_rate_pipeline.E2ERecordRatePipeline.name == PIPELINE_NAME
        pipeline = pipeline_registry.get(PIPELINE_NAME)
        assert pipeline is not None
        [report] = run_pipeline_test(pipeline, params, TestOptions(**options))
        assert report.ok, report.error
        return report

    def test_the_preview_sends_to_the_real_webhook_at_the_rate(self, run_key):
        report = self._preview({"run": run_key, "count": 30, "batch_size": 10})

        assert (report.jobs, report.record_rate_limit, report.record_rate_tokens) == (3, 600, 30)
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 31))
        times = [r["at"] for r in received]
        assert _span(times) >= 2.5, _span(times)  # as on the workers: 29 more at 10 a second
        assert _busiest_second(times) <= 25, _busiest_second(times)

    def test_the_flag_replaces_the_pipelines_rate(self, run_key):
        report = self._preview({"run": run_key, "count": 60}, record_rate_limit=6000)

        assert report.record_rate_limit == 6000
        assert len(_items(run_key)) == 60
        assert report.record_rate_wait_seconds < 2, report  # at 600/min: 5 s

    def test_a_push_preview_to_two_webhooks_pays_per_destination_under_both_limits(self, run_key):
        """A PushPipeline with a jobs limit and a record limit, fanned out to two real
        endpoints: its two jobs share the run's buckets, and a record pays twice."""
        from reflowfy import PushPipeline, RuntimeParams, api_destination, fan_out
        from reflowfy.cli.commands.preview_report import TestOptions
        from reflowfy.cli.commands.test import run_pipeline_test
        from tests.e2e.test_pipelines.record_rate_pipeline import MOCK_BASE_URL, TOKEN

        def to(run: str) -> Any:
            return each_record(
                api_destination(
                    url=f"{MOCK_BASE_URL}/items/{run}/{{id}}",
                    method="PUT",
                    auth_type="bearer",
                    auth_token=TOKEN,
                )
            )

        class PreviewBoth(PushPipeline[RuntimeParams]):
            name = "e2e_record_rate_preview_both"
            records_per_job = 10
            rate_limit = 600
            record_rate_limit = 1200  # 20 tokens a second

            def define_transformations(self, records: Any, params: Any) -> Any:
                return []

            def define_destination(self, records: Any, params: Any) -> Any:
                return fan_out(to(run_key), to(f"{run_key}-b"))

        pushed = [{"id": i} for i in range(1, 21)]
        reports = run_pipeline_test(PreviewBoth(), {"records": pushed}, TestOptions())

        assert [r.ok for r in reports] == [True, True]
        assert [r.to_dict()["record_rate"]["records"] for r in reports] == [20, 20]
        assert reports[0].to_dict()["rate_limit"]["jobs_per_minute"] == 600
        received = _items(run_key) + _items(f"{run_key}-b")
        assert sorted(int(r["item_id"]) for r in received) == sorted(list(range(1, 21)) * 2)
        # 40 tokens at 20 a second, the first one at once: at least 1.9 s.
        assert _span([r["at"] for r in received]) >= 1.5

    def test_the_flag_at_zero_sends_unpaced(self, run_key):
        report = self._preview({"run": run_key, "count": 30}, record_rate_limit=0)

        assert report.record_rate_limit is None
        assert "record_rate" not in report.to_dict()
        assert len(_items(run_key)) == 30


def _job_of(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    (job,) = _jobs(manager, execution_id)
    return job


class TestParking:
    """A job longer than ``RECORD_RATE_PARK_SECONDS`` (10 s in the e2e stack) at its record
    rate limit sends a slice, hands its worker back and is sent again for the next one."""

    def test_a_long_job_is_sent_in_slices_at_the_rate(self, manager, run_key):
        # 25 records in one job at 60/min: slices of 10 (10 s each), parked twice.
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 25, "batch_size": 25}, record_rate_limit=60
        )

        assert stats["state"] == "completed", stats
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 26))  # once each
        # 1 token at the start, then 1 a second: the parks cost the rate nothing visible.
        assert _span([r["at"] for r in received]) >= 20, _span([r["at"] for r in received])
        job = _job_of(manager, stats["execution_id"])
        assert job["state"] == "completed" and job["parked_sent"] is None, job
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["stats"]["records_input"] == job["stats"]["records_output"] == 25
        assert job["stats"]["record_rate_tokens"] == 25
        assert job["processed_records"] == 25
        # The run's totals count the whole job once, not its last slice.
        assert (stats["records_in"], stats["records_out"]) == (25, 25), stats
        # The step the first delivery ran stays on the row after the resumed ones.
        steps = [(s["name"], s["records_in"], s["records_out"]) for s in job["stats"]["steps"]]
        assert ("record_rate_shape", 25, 25) in steps, job["stats"]
        assert stats["record_rate"]["jobs_parked"] == 1, stats["record_rate"]
        assert stats["record_rate"]["parks"] == 2, stats["record_rate"]
        # A trace per delivery; the row names one that was kept (a slice takes over the 5 s
        # that keep a trace), whatever became of the last delivery's.
        spans = job_traces([job])[job["job_id"]]
        assert attribute(root(spans), "outcome") in ("parked", "completed"), root(spans)

    def test_a_job_of_a_thousand_records_at_a_few_a_minute_waits_in_the_queue(
        self, manager, run_key
    ):
        # The case that held a worker for hours: 1000 records in one job, here at 6 a
        # minute (one record a delivery, the next delivery 8 s later).
        execution_id = _start(
            manager, {"run": run_key, "count": 1000, "batch_size": 1000}, record_rate_limit=6
        )
        states: List[str] = []
        deadline = time.time() + MAX_WAIT
        job: Dict[str, Any] = {}
        while time.time() < deadline:
            jobs = _jobs(manager, execution_id)  # none until planning saved it
            job = jobs[0] if jobs else {"state": "planning", "stats": None}
            states.append(job["state"])
            if (job["stats"] or {}).get("record_rate_parks", 0) >= 2:
                break
            time.sleep(POLL_INTERVAL)
        assert job["stats"]["record_rate_parks"] >= 2, job
        # Between its deliveries the job is back in the queue, not on a worker.
        assert "pending" in states, states
        assert job["parked_sent"] >= 2 and job["stats"]["records_left"] <= 998, job

        assert manager.post(f"/executions/{execution_id}/cancel").status_code == 200
        stats = _wait(manager, execution_id)
        assert stats["state"] == "cancelled", stats
        assert _job_of(manager, execution_id)["state"] == "cancelled"
        received = [int(r["item_id"]) for r in _items(run_key)]
        assert received == sorted(set(received)) and len(received) < 10, received

    def test_a_transformation_that_grows_the_records_never_saves_them(
        self, manager, run_key, check_postgres
    ):
        # 25 ids in one job, 400 KB each once transformed: 10 MB, of which PostgreSQL
        # used to hold (and read back for every slice) all. Now it holds the ids.
        from sqlalchemy import create_engine, text

        execution_id = _start(
            manager,
            {"run": run_key, "count": 25, "batch_size": 25, "grow": 400_000},
            record_rate_limit=60,
        )
        saved: List[int] = []
        engine = create_engine(SQL_CONNECTION_URL)
        try:
            deadline = time.time() + MAX_WAIT
            while time.time() < deadline:
                with engine.connect() as db:
                    size = db.execute(
                        text(
                            "SELECT max(octet_length(parked_records::text)) FROM jobs"
                            " WHERE execution_id = :id"
                        ),
                        {"id": execution_id},
                    ).scalar()
                if size:
                    saved.append(size)
                if manager.get(f"/executions/{execution_id}/stats").json()["state"] == "completed":
                    break
                time.sleep(0.3)
        finally:
            engine.dispose()

        assert saved and max(saved) < 10_000, max(saved, default=None)
        received = _items(run_key)
        assert sorted(int(r["item_id"]) for r in received) == list(range(1, 26))  # once each
        job = _job_of(manager, execution_id)
        assert job["state"] == "completed", job
        assert job["stats"]["transformed_per_slice"] is True, job["stats"]
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["stats"]["records_input"] == job["stats"]["records_output"] == 25

    def test_a_fan_out_slices_by_tokens_and_reaches_both_destinations(self, manager, run_key):
        # 30 records to two destinations at 120 tokens/min (2 a second): 60 tokens, slices
        # of 20 tokens (10 records), parked twice. A resumed delivery looks at a slice's
        # worth of records (20) and sends the 10 its tokens pay for.
        stats = _run_and_wait(
            manager,
            {"run": run_key, "count": 30, "batch_size": 30, "dest": "fan_out"},
            record_rate_limit=120,
        )

        assert stats["state"] == "completed", stats
        for run in (run_key, f"{run_key}-b"):
            received = _items(run)
            assert sorted(int(r["item_id"]) for r in received) == list(range(1, 31)), run
        job = _job_of(manager, stats["execution_id"])
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["stats"]["record_rate_tokens"] == 60

    def test_a_destination_that_cannot_be_paced_is_not_parked(self, manager, run_key):
        # A batch api_destination cannot follow a record limit at all: the job is not
        # parked, and fails as before.
        stats = _run_and_wait(
            manager,
            {"run": run_key, "count": 25, "batch_size": 25, "dest": "batch_api"},
            record_rate_limit=60,
        )

        assert stats["state"] == "failed", stats
        job = _job_of(manager, stats["execution_id"])
        assert job["state"] == "failed" and job["parked_sent"] is None, job
        assert "record_rate_parks" not in job["stats"], job["stats"]
