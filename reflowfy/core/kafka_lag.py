# aiokafka ships no stubs — see reflowfy/destinations/kafka.py for the rationale.
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""How far a consumer group is behind on a topic, partition by partition.

The one implementation: the Kafka destination's lag health check sums it, and the
manager's ``GET /system/health`` reports it for the workers' group on ``reflow.jobs``.
"""

import asyncio
from typing import Any, Dict


async def partition_lags(conn_kwargs: Dict[str, Any], topic: str, group_id: str) -> Dict[int, int]:
    """``{partition: end offset - the group's committed offset}`` for every partition of
    ``topic``; empty when the topic has none (or is not there).

    A temporary consumer (no group, no commits) reads the end offsets and the admin
    client the group's committed offsets. A group with nothing committed yet is behind
    by the whole topic.
    """
    # Imported here, from the modules, so a test can stand in for them.
    from aiokafka import AIOKafkaConsumer
    from aiokafka.admin import AIOKafkaAdminClient
    from aiokafka.structs import TopicPartition

    consumer = AIOKafkaConsumer(enable_auto_commit=False, **conn_kwargs)
    await consumer.start()
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            # Give metadata a moment to propagate
            await asyncio.sleep(0.5)
            partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return {}
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        consumer.assign(tps)
        end_offsets = await consumer.end_offsets(tps)
    finally:
        await consumer.stop()

    admin = AIOKafkaAdminClient(**conn_kwargs)
    await admin.start()
    try:
        committed = await admin.list_consumer_group_offsets(group_id)
    except Exception:
        # Group doesn't exist or has no committed offsets yet — treat as offset=0
        # so that lag correctly equals the full end_offset of the topic.
        committed = {}
    finally:
        await admin.close()

    lags: Dict[int, int] = {}
    for tp in tps:
        meta = committed.get(tp)
        lags[tp.partition] = max(0, end_offsets.get(tp, 0) - (meta.offset if meta else 0))
    return lags
