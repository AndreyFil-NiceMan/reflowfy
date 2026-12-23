"""
E2E Tests: Kafka Destination Lag Health Check.

Two scenarios:
  1. High lag  → job IS dispatched (worker-side sourcing always dispatches the
     planned slice); the worker's destination.health_check() fails and the
     job is marked failed. No pre-dispatch manager gate and no DLQ entry
     exist anymore — see docs/superpowers/specs/2026-06-24-worker-side-
     sourcing-design.md ("Lag backpressure" / pre-dispatch lag check removed).
  2. Low lag   → execution completes, jobs are dispatched normally.

Prerequisites:
  - Kafka running on localhost:9094 (PLAINTEXT, no SASL)
  - ReflowManager running on localhost:8002

Run with:
    pytest tests/e2e/destinations/test_kafka_lag_health_check.py -v
"""

import os
import time
from typing import Any, Dict

import httpx
import pytest
from aiokafka import AIOKafkaProducer
from tests.e2e.polling import POLL_INTERVAL

# ── Configuration ─────────────────────────────────────────────────────────────

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")
KAFKA_SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "admin")
KAFKA_SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "admin-secret")
LAG_TEST_TOPIC = os.getenv("E2E_LAG_TEST_TOPIC", "e2e-lag-health-check")
# Fixed group that never commits — so lag always equals end-offset of the topic.
LAG_TEST_GROUP = os.getenv("E2E_LAG_TEST_GROUP", "e2e-lag-test-consumer-group")

TIMEOUT = 90.0


# ── Shared aiokafka connection kwargs ─────────────────────────────────────────

_KAFKA_CONN: Dict[str, Any] = {
    "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
    "security_protocol": KAFKA_SECURITY_PROTOCOL,
    "sasl_mechanism": KAFKA_SASL_MECHANISM,
    "sasl_plain_username": KAFKA_SASL_USERNAME,
    "sasl_plain_password": KAFKA_SASL_PASSWORD,
}


# ── Helpers ────────────────────────────────────────────────────────────────────


def poll_until_terminal(client: httpx.Client, execution_id: str, timeout: int = 90) -> str:
    """Poll execution stats until state is terminal. Returns final state string."""
    start = time.time()
    while time.time() - start < timeout:
        stats = client.get(f"/executions/{execution_id}/stats").json()
        state = stats.get("state")
        if state in ("completed", "failed"):
            return state
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"Execution {execution_id} did not reach terminal state within {timeout}s")


# ── Fixtures ───────────────────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def client():
    """HTTP client for ReflowManager."""
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=TIMEOUT) as c:
        yield c


@pytest.fixture(scope="module")
async def ensure_lag_test_topic():
    """
    Create the lag-test topic if it doesn't exist yet.

    Uses AIOKafkaAdminClient so no extra dependency is needed.
    Topic-already-exists errors are silently ignored.
    """
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    admin = AIOKafkaAdminClient(**_KAFKA_CONN)
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(name=LAG_TEST_TOPIC, num_partitions=1, replication_factor=1)]
        )
        print(f"✅ Created topic: {LAG_TEST_TOPIC}")
    except Exception as exc:
        # TopicAlreadyExistsError or similar — perfectly fine
        print(f"ℹ️  Topic setup: {exc}")
    finally:
        await admin.close()


@pytest.fixture
async def kafka_producer(ensure_lag_test_topic):
    """Temporary producer for flooding the lag-test topic."""
    producer = AIOKafkaProducer(**_KAFKA_CONN)
    await producer.start()
    try:
        yield producer
    finally:
        await producer.stop()


# ── Tests ──────────────────────────────────────────────────────────────────────


class TestKafkaLagHealthCheck:
    """End-to-end tests for Kafka destination lag health check."""

    def test_reflow_manager_health(self, client):
        """Verify ReflowManager is accessible."""
        resp = client.get("/health")
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_high_lag_fails_job_after_dispatch(self, client, kafka_producer):
        """
        Jobs ARE dispatched (worker-side sourcing has no pre-dispatch manager
        gate), but the worker's destination.health_check() fails when lag
        exceeds the threshold, so the job is marked failed.

        Strategy:
          - LAG_TEST_GROUP never commits offsets to LAG_TEST_TOPIC, so
            measured lag == current end-offset of the topic.
          - Produce 10 000 messages → end-offset grows to ≥ 10 000.
          - Run pipeline with lag_threshold=100 (100 << 10 000) → job dispatches
            but fails worker-side health check.
        """
        # 1. Flood the topic — LAG_TEST_GROUP has no committed offsets,
        #    so lag = end_offset of the topic after flooding.
        flood_count = 10_000
        for _ in range(flood_count):
            await kafka_producer.send_and_wait(LAG_TEST_TOPIC, b'{"x":1}')
        await kafka_producer.flush()

        # 2. Trigger pipeline with a very low threshold
        resp = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_kafka_lag_health_check",
                "runtime_params": {"lag_threshold": 100},
            },
        )
        assert resp.status_code == 202, resp.text
        execution_id = resp.json()["execution_id"]

        # 3. Wait for terminal state
        final_state = poll_until_terminal(client, execution_id, timeout=60)

        # 4. Assertions — v2: the job IS dispatched (no manager-side pre-dispatch
        # gate anymore), the worker's health check fails it, and the execution
        # ends up failed via the normal job-failure path (no DLQ entry — the
        # manager-side DLQ-reschedule-on-lag mechanism was removed; see
        # docs/superpowers/specs/2026-06-24-worker-side-sourcing-design.md).
        stats = client.get(f"/executions/{execution_id}/stats").json()
        assert final_state == "failed", f"Expected 'failed', got '{final_state}'. Stats: {stats}"
        assert stats["jobs_dispatched"] >= 1, (
            f"Expected >=1 dispatched job (worker-side health check, not a "
            f"pre-dispatch gate), got {stats['jobs_dispatched']}"
        )
        assert stats["jobs_failed"] >= 1, f"Expected >=1 failed job, got {stats['jobs_failed']}"

        print(
            f"✅ High-lag test passed: state={final_state}, "
            f"dispatched={stats['jobs_dispatched']}, failed={stats['jobs_failed']}"
        )

    @pytest.mark.asyncio
    async def test_low_lag_allows_dispatch(self, client, ensure_lag_test_topic):
        """
        Jobs SHOULD be dispatched when consumer lag is below the threshold.

        lag_threshold=999_999 ensures the check always passes regardless of
        how many messages accumulated in the topic during the high-lag test.
        """
        resp = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_kafka_lag_health_check",
                "runtime_params": {"lag_threshold": 999_999},
            },
        )
        assert resp.status_code == 202, resp.text
        execution_id = resp.json()["execution_id"]

        final_state = poll_until_terminal(client, execution_id, timeout=120)

        stats = client.get(f"/executions/{execution_id}/stats").json()
        assert (
            final_state == "completed"
        ), f"Expected 'completed', got '{final_state}'. Stats: {stats}"
        assert stats["jobs_dispatched"] > 0, "Expected at least one dispatched job"
        assert stats["jobs_failed"] == 0, f"Expected 0 failed jobs, got {stats['jobs_failed']}"

        print(
            f"✅ Low-lag test passed: state={final_state}, "
            f"dispatched={stats['jobs_dispatched']}, failed={stats['jobs_failed']}"
        )

    @pytest.mark.asyncio
    async def test_a_topic_with_no_partitions_yet_counts_no_lag(self, client):
        """The lag check runs before the job's first send. On a topic that does not exist
        yet it waits once for metadata, finds no partitions and counts no lag, so even a
        threshold of 0 passes; the send then creates the topic and writes the records."""
        import uuid

        from aiokafka import AIOKafkaConsumer
        from aiokafka.structs import TopicPartition

        topic = f"e2e-lag-new-{uuid.uuid4().hex[:8]}"
        resp = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_kafka_lag_health_check",
                "runtime_params": {"lag_threshold": 0, "lag_topic": topic},
            },
        )
        assert resp.status_code == 202, resp.text
        execution_id = resp.json()["execution_id"]

        final_state = poll_until_terminal(client, execution_id, timeout=120)
        stats = client.get(f"/executions/{execution_id}/stats").json()
        assert final_state == "completed", stats
        assert stats["jobs_failed"] == 0, stats

        consumer = AIOKafkaConsumer(**_KAFKA_CONN)
        await consumer.start()
        try:
            partitions = consumer.partitions_for_topic(topic) or set()
            if not partitions:
                await consumer.topics()  # refresh the metadata
                partitions = consumer.partitions_for_topic(topic) or set()
            ends = await consumer.end_offsets([TopicPartition(topic, p) for p in partitions])
        finally:
            await consumer.stop()
        assert sum(ends.values()) == 10  # the pipeline's ten records, in the new topic


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
