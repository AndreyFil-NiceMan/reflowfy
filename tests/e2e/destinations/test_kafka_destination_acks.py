"""
E2E tests for the ``acks`` of ``kafka_destination``, and what a refusal says, against a real broker.

The stack has one broker, so a topic that asks for two in-sync replicas has too few of them: the
broker refuses a write that waits for every replica, and takes one that waits for the leader
alone. That tells which of the two a destination asked for.

Prerequisites:
    - Kafka on localhost:9095 (SASL_PLAINTEXT, from docker-compose.e2e-infra.yml)
"""

import os
import uuid
from typing import Any

import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from reflowfy import RetryConfig, kafka_destination
from reflowfy.core.exceptions import DestinationError

KAFKA_BOOTSTRAP_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")


def _destination(topic: str, **config: Any) -> Any:
    return kafka_destination(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=topic,
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
        sasl_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
        retry_config=RetryConfig(max_attempts=1),
        request_timeout_ms=3000,
        **config,
    )


async def test_a_write_waits_for_every_replica_unless_acks_says_otherwise() -> None:
    topic = f"e2e-kafka-acks-{uuid.uuid4().hex[:8]}"
    admin = AIOKafkaAdminClient(**_destination(topic)._build_connection_kwargs())
    await admin.start()
    try:
        await admin.create_topics(
            [NewTopic(topic, 1, 1, topic_configs={"min.insync.replicas": "2"})]
        )
        await _destination(topic, acks=1).send_with_retry([{"id": 1}])
        # More than one batch of the producer: its later messages only time out waiting.
        job = [{"id": n, "text": "x" * 1000} for n in range(100)]
        with pytest.raises(DestinationError, match="NotEnoughReplicas"):
            await _destination(topic, compression_type=None).send_with_retry(job)
    finally:
        await admin.delete_topics([topic])
        await admin.close()


async def test_a_message_the_producer_does_not_take_is_named_and_the_next_send_is_well() -> None:
    destination = _destination(f"e2e-kafka-closed-{uuid.uuid4().hex[:8]}")
    await destination.send_with_retry([{"id": 0}])
    # The simplest way to have a message refused before the broker sees it.
    await (await destination._connection()).stop()
    with pytest.raises(DestinationError, match="record 1 of 2: ProducerClosed"):
        await destination.send_with_retry([{"id": 1}, {"id": 2}])
    await destination.send_with_retry([{"id": 1}, {"id": 2}])
    await destination.close()
