"""Kafka topic chores for the E2E runners, in one process instead of a JVM per call.

Every `kafka-topics` call through `docker exec` starts a JVM (~2 s); the dev stack's
reset needed a dozen of them (~11 s). This talks to the broker's SASL listener on the
host (localhost:9095, the one the host-side tests use) with aiokafka's admin client.

    python scripts/e2e_kafka.py wait [--timeout 120]
    python scripts/e2e_kafka.py create TOPIC...      # if missing; TOPIC or TOPIC:PARTITIONS
                                                     # (default 1)
    python scripts/e2e_kafka.py reset TOPIC...       # delete every non-internal topic,
                                                     # wait until gone, create TOPIC...

Exit 0 on success, 1 with a message on stderr otherwise.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import time
from typing import Any, Dict, List, Set

from aiokafka.admin import AIOKafkaAdminClient, NewPartitions, NewTopic
from aiokafka.errors import (
    KafkaError,
    TopicAlreadyExistsError,
)

BOOTSTRAP = os.getenv("E2E_KAFKA_SERVERS", "localhost:9095")


def _client() -> Any:
    return AIOKafkaAdminClient(
        bootstrap_servers=BOOTSTRAP,
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_plain_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
        sasl_plain_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
        request_timeout_ms=10000,
    )


async def _user_topics(admin: Any) -> Set[str]:
    return {t for t in await admin.list_topics() if not t.startswith("_")}


def _parse(specs: List[str]) -> Dict[str, int]:
    """`name` or `name:partitions` -> {name: partitions}."""
    topics: Dict[str, int] = {}
    for spec in specs:
        name, _, count = spec.partition(":")
        topics[name] = int(count) if count else 1
    return topics


async def _create(admin: Any, specs: List[str]) -> None:
    # Creation is asynchronous on the broker, and a topic still being deleted (right
    # after a reset) refuses to be created yet: retry the missing ones until listed.
    topics = _parse(specs)
    deadline = time.monotonic() + 30
    left = set(topics)
    while time.monotonic() < deadline:
        left = set(topics) - set(await admin.list_topics())
        if not left:
            await _grow(admin, topics)
            return
        try:
            await admin.create_topics(
                [
                    NewTopic(name=t, num_partitions=topics[t], replication_factor=1)
                    for t in sorted(left)
                ]
            )
        except (TopicAlreadyExistsError, KafkaError):
            pass
        await asyncio.sleep(0.3)
    raise RuntimeError(f"topics not created: {sorted(left)}")


async def _grow(admin: Any, topics: Dict[str, int]) -> None:
    """Give a topic that exists with too few partitions the ones asked for.

    A service started before the topics were created (the worker subscribes to
    reflow.jobs at startup) makes the broker auto-create it with one partition, and
    create then found it present: all six workers of the distributed stack shared that
    one partition, so one of them ran every job and the others sat idle.
    """
    wanted = {name: n for name, n in topics.items() if n > 1}
    if not wanted:
        return
    have = {t["topic"]: len(t["partitions"]) for t in await admin.describe_topics(sorted(wanted))}
    grow = {name: NewPartitions(n) for name, n in wanted.items() if have.get(name, n) < n}
    if grow:
        await admin.create_partitions(grow)
        print(f"e2e_kafka.py: added partitions to {sorted(grow)}", file=sys.stderr)


async def _delete_all(admin: Any) -> None:
    topics = await _user_topics(admin)
    if topics:
        await admin.delete_topics(sorted(topics))
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        left = await _user_topics(admin)
        if not left:
            return
        await asyncio.sleep(0.2)
    raise RuntimeError(f"topics still present after delete: {sorted(left)}")


async def _wait(timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        admin = _client()
        try:
            await admin.start()
            await admin.list_topics()
            return
        except (KafkaError, OSError) as exc:
            last = exc
        finally:
            await admin.close()
        await asyncio.sleep(1)
    raise RuntimeError(f"Kafka not reachable at {BOOTSTRAP} after {timeout:.0f}s: {last!r}")


async def _run(args: argparse.Namespace) -> None:
    if args.command == "wait":
        await _wait(args.timeout)
        return
    admin = _client()
    await admin.start()
    try:
        if args.command == "reset":
            await _delete_all(admin)
        await _create(admin, args.topics)
    finally:
        await admin.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    wait = sub.add_parser("wait")
    wait.add_argument("--timeout", type=float, default=120)
    for name in ("create", "reset"):
        sub.add_parser(name).add_argument("topics", nargs="+")
    args = parser.parse_args()
    # aiokafka warns about PLAIN over plaintext on every connection; this is a test broker.
    logging.getLogger("aiokafka").setLevel(logging.ERROR)
    try:
        asyncio.run(_run(args))
    except Exception as exc:  # report, don't trace: this runs inside a shell script
        print(f"e2e_kafka.py {args.command}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
