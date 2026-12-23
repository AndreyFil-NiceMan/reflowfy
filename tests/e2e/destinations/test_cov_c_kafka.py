"""
E2E tests for ``kafka_destination`` keys, values and headers, against a real broker.

Runs ``e2e_cov_c_kafka`` (tests/e2e/test_pipelines/cov_c_kafka_pipeline.py) and reads
topic ``cov_c_kafka``: each test's messages carry its ``run``.

Prerequisites:
    - Kafka on localhost:9095 (SASL_PLAINTEXT, from docker-compose.e2e-infra.yml)
    - ReflowManager on localhost:8002
"""

import asyncio
import json
import os
import time
import uuid
from typing import Any, Dict, List, NamedTuple, Optional

import httpx
import pytest
from aiokafka import AIOKafkaConsumer

from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
TOPIC = "cov_c_kafka"
PIPELINE_NAME = "e2e_cov_c_kafka"
MAX_WAIT = 120


class Message(NamedTuple):
    key: Optional[bytes]
    value: Dict[str, Any]
    headers: Dict[str, Optional[bytes]]


@pytest.fixture(scope="module")
def manager():
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


def _run_and_wait(manager: httpx.Client, params: Dict[str, Any]) -> Dict[str, Any]:
    resp = manager.post("/run", json={"pipeline_name": PIPELINE_NAME, "runtime_params": params})
    assert resp.status_code == 202, f"/run failed {resp.status_code}: {resp.text}"
    execution_id = resp.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed"):
            stats["execution_id"] = execution_id
            return stats
        time.sleep(POLL_INTERVAL)
    return stats


def _errors(manager: httpx.Client, execution_id: str) -> List[str]:
    body = manager.get(f"/executions/{execution_id}/jobs", params={"limit": 1000}).json()
    jobs = body["jobs"] if isinstance(body, dict) else body
    return [str(j.get("error_message") or "") for j in jobs]


async def _consume_run(run: str, expected: int, timeout: float = 60.0) -> List[Message]:
    """Every message of ``run`` on the topic, read from the beginning."""
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=f"e2e-cov-c-{uuid.uuid4().hex}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_plain_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
        sasl_plain_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
    )
    await consumer.start()
    found: List[Message] = []
    try:
        deadline = time.time() + timeout
        quiet_since: Optional[float] = None
        while time.time() < deadline:
            batch = await consumer.getmany(timeout_ms=1000, max_records=1000)
            got_any = False
            for messages in batch.values():
                for msg in messages:
                    value = json.loads(msg.value.decode("utf-8"))
                    if isinstance(value, dict) and value.get("run") == run:
                        found.append(Message(msg.key, value, dict(msg.headers or ())))
                        got_any = True
            # Read a little past the expected count, so a duplicate shows up;
            # expected=0 reads until the topic has been quiet for a while.
            if len(found) >= expected:
                quiet_since = quiet_since or time.time()
                if not got_any and time.time() - quiet_since > 3:
                    break
            await asyncio.sleep(0)
    finally:
        await consumer.stop()
    return found


def _new_run(label: str) -> str:
    return f"cov-c-{label}-{uuid.uuid4().hex[:8]}"


async def test_nested_key_template_value_field_and_header_templates(manager):
    run = _new_run("tpl")
    stats = _run_and_wait(manager, {"run": run, "scenario": "templates", "count": 6})

    assert stats.get("state") == "completed", stats
    assert (stats["total_jobs"], stats["jobs_completed"]) == (2, 2), stats
    found = await _consume_run(run, expected=6)
    assert sorted(m.value["id"] for m in found) == list(range(1, 7))
    for message in found:
        region = "eu" if message.value["id"] % 2 else "us"
        # value_field="data": the message is the record's "data", not the record.
        assert message.value == {"id": message.value["id"], "run": run, "region": region}
        assert message.key == f"{region}-{message.value['id']}".encode()
        assert message.headers["region"] == region.encode()
        assert message.headers["static"] == b"cov-c"


async def test_key_and_header_functions(manager):
    run = _new_run("fn")
    stats = _run_and_wait(manager, {"run": run, "scenario": "functions", "count": 6})

    assert stats.get("state") == "completed", stats
    found = await _consume_run(run, expected=6)
    assert sorted(m.value["id"] for m in found) == list(range(1, 7))
    for message in found:
        record_id = message.value["id"]
        assert message.value["data"]["id"] == record_id  # no value_field: the whole record
        expected_key = {0: None, 1: f"k{record_id}".encode(), 2: f"b{record_id}".encode()}
        assert message.key == expected_key[record_id % 3]
        if record_id % 2:
            assert "h" not in message.headers
        else:
            assert message.headers["h"] == b"v"
            assert message.headers["raw"] == b"\x01"
            assert "empty" in message.headers and message.headers["empty"] is None


async def test_lag_health_check_under_the_threshold_lets_the_job_write(manager):
    run = _new_run("lag-ok")
    stats = _run_and_wait(manager, {"run": run, "scenario": "lag_ok", "count": 3, "per_job": 3})

    assert stats.get("state") == "completed", stats
    found = await _consume_run(run, expected=3)
    assert sorted(m.value["id"] for m in found) == [1, 2, 3]


async def test_lag_health_check_over_the_threshold_fails_the_job(manager):
    run = _new_run("lag-high")
    stats = _run_and_wait(manager, {"run": run, "scenario": "lag_high", "count": 3, "per_job": 3})

    assert stats["jobs_failed"] == stats["total_jobs"] == 1, stats
    assert any("health check failed" in e for e in _errors(manager, stats["execution_id"]))
    assert await _consume_run(run, expected=0, timeout=10.0) == []


@pytest.mark.parametrize(
    "scenario, message",
    [
        ("key_type", "keys must be str, bytes or None"),
        ("key_raises", "key function failed on record 1 of 3: LookupError"),
        ("key_missing", "key placeholder {data.missing} has no matching field on record 1"),
        ("headers_not_mapping", "headers function returned list for record 1 of 3"),
        ("header_name", "header name int on record 1 of 3"),
        ("header_value", "header 'h' on record 1 of 3 is int"),
        ("headers_raises", "headers function failed on record 1 of 3: LookupError"),
        ("not_json", "record 1 of 3 is not JSON serializable: a set value"),
        ("too_large", "bytes as a message for topic 'cov_c_kafka', over max_request_size"),
    ],
)
async def test_a_record_that_cannot_become_a_message_fails_the_job(manager, scenario, message):
    run = _new_run(scenario.replace("_", "-"))
    stats = _run_and_wait(manager, {"run": run, "scenario": scenario, "count": 6})

    assert stats["jobs_failed"] == stats["total_jobs"] == 2, stats
    errors = _errors(manager, stats["execution_id"])
    assert all(message in e for e in errors), errors
    assert await _consume_run(run, expected=0, timeout=8.0) == []
