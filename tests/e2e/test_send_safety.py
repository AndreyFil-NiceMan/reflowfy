"""E2E: a destination does not lose, repeat or misplace records when a send goes wrong.

Pipelines: ``tests/e2e/test_pipelines/send_safety_pipelines.py``. The API one sends to the
mock server's ``/safety/{run}/out/{id}``, which logs every request under the test's own
``run``; the Kafka one to the stack's broker. The last tests need no service: a raw server
in this process answers in ways the mock server (uvicorn) cannot.

1. a cookie one record's answer sets is not sent with the next record;
2. a 200 whose body is cut off or never ends counts as written: every record arrives once,
   the job completes and logs ``api_response_body_error``;
3. eight records of one job that each fail once are retried on their own, waiting at least
   ``min_wait_seconds`` though the server says ``Retry-After: 0``;
4. a record JSON cannot encode, or whose URL value is ``..`` or None, fails the job before
   any record is sent;
5. a URL whose host is a placeholder passes the health check and is sent;
6. a None Kafka key is no key, not the text ``None``.

A Kafka message over ``max_request_size`` is ``test_review32_b.py`` and
``destinations/test_cov_c_kafka.py``.
"""

import asyncio
import json
import os
import time
import uuid
from typing import Any, Awaitable, Callable, Dict, Iterator, List, Optional

import httpx
import pytest
from aiokafka import AIOKafkaConsumer

from reflowfy import DestinationError, RetryConfig, api_destination
from reflowfy.destinations.pool import loop_pool_scope
from tests.e2e.conftest import ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
KAFKA_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
TOPIC = "e2e-send-safety"
MAX_WAIT = 120


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30) as client:
        yield client


def _run(manager: httpx.Client, pipeline: str, state: str, **params: Any) -> Any:
    """Run a one-job pipeline to ``state``; its run key, execution id and job row."""
    run = f"safety-{uuid.uuid4().hex[:8]}"
    body = {"pipeline_name": pipeline, "runtime_params": {"run": run, **params}}
    response = manager.post("/run", json=body)
    assert response.status_code == 202, response.text
    execution_id = str(response.json()["execution_id"])
    deadline = time.time() + MAX_WAIT
    while True:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed", "cancelled"):
            break
        assert time.time() < deadline, stats
        time.sleep(POLL_INTERVAL)
    (job,) = manager.get(f"/executions/{execution_id}/jobs").json()
    assert stats["state"] == job["state"] == state, job
    return run, execution_id, job


def _requests(run: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/safety/{run}/out", timeout=10).json()["requests"])


def _ids(run: str) -> List[int]:
    return sorted(int(r["item_id"]) for r in _requests(run))


def _log_lines(event: str, execution_id: str, timeout: float = 40) -> List[Dict[str, Any]]:
    """The execution's log lines with this event, shipped to the stack's Elasticsearch."""
    filters = [
        {"match_phrase": {"event.action": event}},
        {"match_phrase": {"execution_id": execution_id}},
    ]
    body = {"query": {"bool": {"filter": filters}}, "size": 50}
    deadline = time.time() + timeout
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        found = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        hits = found.json()["hits"]["hits"] if found.status_code == 200 else []
        if hits:
            return [dict(hit["_source"]) for hit in hits]
        assert time.time() < deadline, f"no {event} log for {execution_id}"
        time.sleep(1)


def test_a_cookie_is_not_sent_with_the_next_record(manager: httpx.Client) -> None:
    # More records than requests at once (16), so most follow an answer that set a cookie.
    run, _, _ = _run(manager, "e2e_safety_api", "completed", size=60)

    requests = _requests(run)
    assert _ids(run) == list(range(60))
    assert [r["cookie"] for r in requests if r["cookie"]] == []
    assert {r["content_type"] for r in requests} == {"application/json"}


@pytest.mark.parametrize("scenario", ["cut", "trickle"])
def test_a_200_whose_body_cannot_be_read_is_written_once(
    manager: httpx.Client, scenario: str
) -> None:
    started = time.time()
    run, execution_id, job = _run(manager, "e2e_safety_api", "completed", scenario=scenario)

    # It was three writes of each record, then a failed job; a body that kept trickling
    # held the job for as long as it did (a minute here).
    assert _ids(run) == [0, 1, 2, 3, 4]
    assert time.time() - started < 45
    assert "step_retries" not in job["stats"], job["stats"]
    (line,) = _log_lines("api_response_body_error", execution_id)  # one per job
    assert line["status_code"] == 200, line


def test_one_off_errors_of_many_records_do_not_fail_the_job(manager: httpx.Client) -> None:
    run, execution_id, job = _run(
        manager, "e2e_safety_api", "completed", scenario="one_off_errors", size=40
    )

    requests = _requests(run)
    # Three attempts were shared by all 40 records, so the third error failed the job.
    assert sorted(int(r["item_id"]) for r in requests if r["status"] == 200) == list(range(40))
    failed = {r["item_id"]: r["at"] for r in requests if r["status"] == 503}
    assert sorted(failed, key=int) == [str(i) for i in range(0, 40, 5)]
    assert job["stats"]["step_retries"] == {"destination:ApiDestination": 8}, job["stats"]
    waits = [
        r["at"] - failed[r["item_id"]]
        for r in requests
        if r["status"] == 200 and r["item_id"] in failed
    ]
    assert min(waits) >= 0.45, waits  # min_wait_seconds=0.5, "Retry-After: 0"
    (line,) = _log_lines("api_requests_retried", execution_id)
    assert (line["requests"], line["requests_retried"]) == (40, 8), line


@pytest.mark.parametrize(
    "scenario, message",
    [
        ("not_json", "record 5 of 5 is not JSON serializable: a set value"),
        ("dots", "url path segment {id} is '..' on record 5 of 5"),
        ("none", "url placeholder {id} is None on record 5 of 5"),
    ],
)
def test_a_record_that_cannot_be_sent_fails_the_job_before_any_is(
    manager: httpx.Client, scenario: str, message: str
) -> None:
    run, _, job = _run(manager, "e2e_safety_api", "failed", scenario=scenario)

    assert message in (job["error_message"] or ""), job
    assert _requests(run) == []


def test_a_host_filled_from_the_record_passes_the_health_check(manager: httpx.Client) -> None:
    run, _, _ = _run(manager, "e2e_safety_api", "completed", scenario="host")

    # "Destination health check failed": it probed a host named "{host}".
    assert _ids(run) == [0, 1, 2, 3, 4]


async def test_a_none_kafka_key_is_no_key(manager: httpx.Client) -> None:
    run, _, _ = await asyncio.to_thread(_run, manager, "e2e_safety_kafka", "completed")

    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_SERVERS,
        group_id=f"e2e-safety-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_plain_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
        sasl_plain_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
    )
    keys: Dict[int, Optional[bytes]] = {}
    await consumer.start()
    try:
        deadline = time.time() + 60
        while len(keys) < 4 and time.time() < deadline:
            for messages in (await consumer.getmany(timeout_ms=1000)).values():
                for message in messages:
                    value = json.loads(message.value)
                    if value["run"] == run:
                        keys[value["id"]] = message.key
    finally:
        await consumer.stop()
    assert keys == {0: b"ann", 1: None, 2: b"None", 3: None}


# ---------------------------------------------------------------------------
# In this process, against a raw server
# ---------------------------------------------------------------------------

Answer = Callable[[asyncio.StreamWriter], Awaitable[None]]


class RawServer:
    """Reads one request per connection, then lets ``answer`` write what it likes."""

    def __init__(self, answer: Answer) -> None:
        self.answer = answer
        self.requests = 0

    async def __aenter__(self) -> "RawServer":
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self._server.sockets[0].getsockname()[1]}"
        return self

    async def __aexit__(self, *_: Any) -> None:
        self._server.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            if head.startswith(b"PUT"):
                self.requests += 1
            await self.answer(writer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


async def test_an_answer_whose_headers_trickle_ends_at_the_deadline() -> None:
    async def trickle(writer: asyncio.StreamWriter) -> None:
        writer.write(b"HTTP/1.1 200 OK\r\n")
        for i in range(100):
            writer.write(f"X-{i}: 1\r\n".encode())
            await writer.drain()
            await asyncio.sleep(0.1)

    async with RawServer(trickle) as server:
        dest = api_destination(
            url=f"{server.url}/{{id}}", method="PUT", timeout=0.3
        ).for_each_record()
        started = time.perf_counter()
        with pytest.raises(DestinationError, match="ReadTimeout: no complete answer within 1.5s"):
            await dest.send([{"id": 1}])
        took = time.perf_counter() - started
        await dest.close()
    # Each line arrives within the 0.3 s a read may take, so nothing ended it.
    assert 1.4 < took < 4


async def test_a_broken_connection_drops_the_cached_healthy_result() -> None:
    down = False

    async def answer(writer: asyncio.StreamWriter) -> None:
        if not down:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()

    retry = RetryConfig(max_attempts=2, min_wait_seconds=0.01, max_wait_seconds=0.02)
    async with RawServer(answer) as server, loop_pool_scope():
        dest = api_destination(
            url=f"{server.url}/{{id}}", method="PUT", retry_config=retry
        ).for_each_record()
        dest.health_retry_delay = 0
        assert await dest.health_check()
        down = True
        with pytest.raises(DestinationError, match="record 1 of 1"):
            await dest.send_with_retry([{"id": 1}])
        assert server.requests == 2
        assert not await dest.health_check()  # it stayed "healthy" for 30 s
        await dest.close()


async def test_a_send_cancelled_from_outside_stops() -> None:
    async def never(writer: asyncio.StreamWriter) -> None:
        await asyncio.sleep(5)

    async with RawServer(never) as server:
        dest = api_destination(url=f"{server.url}/{{id}}", method="PUT").for_each_record()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(dest.send_with_retry([{"id": 1}, {"id": 2}]), 0.5)
        await dest.close()
    assert server.requests == 2
