# aiokafka ships no stubs — see reflowfy/destinations/kafka.py for the rationale.
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Async Kafka consumer for job processing."""

import asyncio
import contextlib
import json
import logging
import os
import time
from typing import Any, List, Optional, Union

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import CommitFailedError, KafkaError

from reflowfy import __version__
from reflowfy.core.kafka_settings import connection_kwargs
from reflowfy.destinations.pool import close_loop_pool, open_loop_pool
from reflowfy.observability import metrics
from reflowfy.store.job_reference import REFERENCE_SCHEMA_VERSION, resolve_reference
from reflowfy.worker import job_timeout
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.presence import WorkerPresence
from reflowfy.worker.job_store import ClaimAbandoned

logger = logging.getLogger(__name__)


class _InvalidPayload(Exception):
    """A message that can never be a job (not UTF-8, not JSON, not an object)."""


class KafkaJobConsumer:
    """
    Async Kafka consumer that processes Reflowfy jobs.

    Consumes jobs from the reflow.jobs topic and executes them asynchronously.
    """

    def __init__(
        self,
        bootstrap_servers: Union[str, List[str]],
        topic: str,
        group_id: str = "reflowfy-workers",
        auto_offset_reset: str = "earliest",
        database_url: Optional[str] = None,
        # SASL Authentication
        security_protocol: Optional[str] = None,
        sasl_mechanism: Optional[str] = None,
        sasl_username: Optional[str] = None,
        sasl_password: Optional[str] = None,
    ):
        """
        Initialize async Kafka consumer.

        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Topic to consume from
            group_id: Consumer group ID
            auto_offset_reset: Offset reset strategy
            database_url: PostgreSQL connection URL for job status updates
            security_protocol: Security protocol (e.g., SASL_PLAINTEXT)
            sasl_mechanism: SASL mechanism (e.g., SCRAM-SHA-256)
            sasl_username: SASL username
            sasl_password: SASL password
        """
        # Handle comma-separated string for bootstrap_servers
        if isinstance(bootstrap_servers, str) and "," in bootstrap_servers:
            self.bootstrap_servers: Union[str, List[str]] = [
                s.strip() for s in bootstrap_servers.split(",") if s.strip()
            ]
        else:
            self.bootstrap_servers = bootstrap_servers

        self.topic = topic
        self.group_id = group_id
        self.auto_offset_reset = auto_offset_reset

        # SASL config
        self.security_protocol = security_protocol
        self.sasl_mechanism = sasl_mechanism
        self.sasl_username = sasl_username
        self.sasl_password = sasl_password

        self.consumer: Optional[AIOKafkaConsumer] = None
        self.executor = WorkerExecutor(database_url=database_url)
        self.presence = WorkerPresence(self.executor.sessions, __version__)
        self.executor.on_outcome = self.presence.count
        self._running = False
        self._stopping = asyncio.Event()
        self._stop_requested = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._stuck = False

    async def start(self) -> None:
        """Start consuming and processing jobs asynchronously."""
        self._loop = asyncio.get_running_loop()
        consumer_kwargs: dict[str, Any] = {
            "bootstrap_servers": self.bootstrap_servers,
            "group_id": self.group_id,
            "auto_offset_reset": self.auto_offset_reset,
            "enable_auto_commit": False,  # Manual commit for reliability
            "retry_backoff_ms": 500,
            "metadata_max_age_ms": 30000,
            # A job is processed inline between polls, so one big job must fit in this
            # window or the broker evicts us from the group. Default 5 min is too short.
            "max_poll_interval_ms": int(os.getenv("KAFKA_MAX_POLL_INTERVAL_MS", "3600000")),
            # How long the broker waits on a worker that stopped heartbeating (killed, no
            # clean leave) before it rebalances that worker's partitions to the others.
            # aiokafka's defaults (10 s, heartbeat every 3 s) unless set.
            "session_timeout_ms": int(os.getenv("KAFKA_SESSION_TIMEOUT_MS", "10000")),
            "heartbeat_interval_ms": int(os.getenv("KAFKA_HEARTBEAT_INTERVAL_MS", "3000")),
            "max_poll_records": 1,
        }

        consumer_kwargs.update(
            connection_kwargs(
                self.bootstrap_servers,
                security_protocol=self.security_protocol,
                sasl_mechanism=self.sasl_mechanism,
                sasl_username=self.sasl_username,
                sasl_password=self.sasl_password,
            )
        )
        if self.sasl_username and self.sasl_password:
            consumer_kwargs["client_id"] = self.sasl_username

        self.consumer = AIOKafkaConsumer(self.topic, **consumer_kwargs)

        # Retry starting consumer with backoff (handle GroupCoordinatorNotAvailableError)
        max_retries = 10
        for attempt in range(max_retries):
            if self.stop_requested:
                # Asked to stop while still connecting: no job to drain, exit cleanly.
                logger.info("Stopped before connecting", extra={"event": "consumer_stopped"})
                return
            try:
                await self.consumer.start()
                logger.info("Kafka consumer connected", extra={"event": "consumer_connected"})
                break
            except KafkaError as e:
                if attempt < max_retries - 1:
                    wait_time = 2**attempt  # Exponential backoff
                    logger.warning(
                        "Failed to start consumer (attempt %d/%d): %s; retrying in %ds",
                        attempt + 1,
                        max_retries,
                        e,
                        wait_time,
                        extra={
                            "event": "consumer_start_retry",
                            "attempt": attempt + 1,
                            "retry_in_s": wait_time,
                        },
                    )
                    await self._wait_unless_stopping(wait_time)
                else:
                    logger.error(
                        "Failed to start consumer after %d attempts",
                        max_retries,
                        extra={"event": "consumer_start_failed"},
                    )
                    raise

        if self.stop_requested:
            await self.consumer.stop()
            return
        self._running = True
        # One pool of destination connections for the worker's life: every job,
        # execution and pipeline writing to the same cluster or host reuses them.
        open_loop_pool()
        beating = asyncio.create_task(self.presence.run(self.partitions))

        try:
            await self._consume_until_stopped()
        finally:
            beating.cancel()
            await asyncio.gather(beating, return_exceptions=True)
            if self._stuck:
                closing = asyncio.ensure_future(self._close(self.consumer))
                await asyncio.wait({closing}, timeout=job_timeout.CANCEL_GRACE_SECONDS)
                job_timeout.exit_process()
            else:
                await self._close(self.consumer)

    async def _close(self, consumer: AIOKafkaConsumer) -> None:
        # Leaves the group cleanly, so the partitions move to another worker
        # right away instead of after the session timeout.
        await consumer.stop()
        await self.presence.stop()
        await self.executor.close()
        # Drained: no job is sending any more, so every pooled connection closes.
        await close_loop_pool()

    async def _consume_until_stopped(self) -> None:
        """Process messages one at a time until :meth:`request_stop`.

        Polls with a 1s timeout so a stop request is noticed while idle, and only
        between messages, so a job in progress always finishes and commits first.
        """
        assert self.consumer is not None  # set by start()
        while self._running:
            batch = await self.consumer.getmany(timeout_ms=1000, max_records=1)
            for messages in batch.values():
                for msg in messages:
                    await self._process_message(msg)
                    if await self.executor.is_stuck():
                        logger.error(
                            "Code of a job that timed out is still running and cannot be "
                            "stopped; restarting this worker",
                            extra={"event": "worker_stuck_exit"},
                        )
                        self._stuck = True
                        self.request_stop()

    async def _process_message(self, msg: Any) -> None:
        """Decode, execute, and commit a single Kafka message."""
        assert self.consumer is not None  # only called from start() after connect
        log_ctx: dict[str, Any] = {}
        try:
            if msg.value is None:
                # Null-value record (e.g. tombstone) carries no job; skip it.
                logger.warning(
                    "Received message with empty value, skipping",
                    extra={
                        "event": "message_empty",
                        "kafka_partition": getattr(msg, "partition", None),
                        "kafka_offset": getattr(msg, "offset", None),
                    },
                )
                await self.consumer.commit()
                return

            try:
                job_payload = json.loads(msg.value.decode("utf-8"))
            except UnicodeDecodeError as e:
                raise _InvalidPayload(f"not UTF-8: {e}") from e
            except json.JSONDecodeError as e:
                raise _InvalidPayload(str(e)) from e
            if not isinstance(job_payload, dict):
                raise _InvalidPayload(f"expected a JSON object, got {type(job_payload).__name__}")

            job_id = job_payload.get("job_id", "unknown")
            log_ctx = {
                "job_id": job_id,
                "execution_id": job_payload.get("execution_id"),
                "pipeline_name": job_payload.get("pipeline_name"),
            }

            load_ms: Optional[int] = None
            if job_payload.get("schema_version") == REFERENCE_SCHEMA_VERSION:
                # Too large for Kafka: the message only refers to the job's row.
                execution_id = job_payload.get("execution_id")
                if not isinstance(job_id, str) or not isinstance(execution_id, str):
                    raise _InvalidPayload("a job reference without its job_id or execution_id")
                started = time.monotonic()
                saved = await self.executor.load_payload(execution_id, job_id)
                if saved is None:
                    # The run was deleted: nothing to run, and no row to fail.
                    logger.error(
                        "Job has no row to read its data from; skipping",
                        extra={**log_ctx, "event": "job_payload_missing"},
                    )
                    metrics.count_job(
                        job_payload.get("pipeline_name") or "unknown", metrics.JobOutcome.INVALID
                    )
                    await self.consumer.commit()
                    return
                job_payload = resolve_reference(job_payload, saved)
                load_ms = round((time.monotonic() - started) * 1000)

            version = job_payload.get("schema_version")
            if version != 2:
                logger.error(
                    "Unsupported job schema_version=%r; skipping",
                    version,
                    extra={
                        **log_ctx,
                        "event": "message_bad_schema",
                        "schema_version": str(version),
                    },
                )
                await self.consumer.commit()
                return

            logger.info(
                "Received job",
                extra={
                    **log_ctx,
                    "event": "job_received",
                    "kafka_partition": getattr(msg, "partition", None),
                    "kafka_offset": getattr(msg, "offset", None),
                    **({} if load_ms is None else {"payload_load_ms": load_ms}),
                },
            )

            # Execute job asynchronously. execute_job durably records the outcome
            # (completed/failed/deduplicated) in Postgres before returning.
            self.presence.job_started(str(job_id), log_ctx["execution_id"])
            try:
                success = await self.executor.execute_job(job_payload)
            finally:
                self.presence.job_ended()

            # Commit whether the job succeeded or failed. Kafka does not own
            # retries here — the failure is already recorded in Postgres, and a
            # re-run is the pipeline's job_retry (scheduled by this worker) or
            # POST /executions/{id}/retry-failed. Not committing would not
            # actually retry: arg-less commit() advances the whole partition, so
            # the next successful message commits past this offset regardless,
            # while risking a duplicate reprocess of a deterministic failure on
            # restart. A crash *before* this line leaves the offset uncommitted,
            # preserving at-least-once reprocessing.
            if not success:
                logger.warning(
                    "Job failed; recorded to DB", extra={**log_ctx, "event": "job_failed_recorded"}
                )
            await self.consumer.commit()

        except _InvalidPayload as e:
            # Malformed for good: redelivery cannot fix it, so commit past it — and
            # count it, so dropped messages show on the dashboards, not just in logs.
            logger.error(
                "Invalid job payload: %s",
                e,
                extra={
                    "event": "message_invalid",
                    "kafka_partition": getattr(msg, "partition", None),
                    "kafka_offset": getattr(msg, "offset", None),
                },
            )
            metrics.count_job("unknown", metrics.JobOutcome.INVALID)
            # Commit anyway to skip bad message
            await self.consumer.commit()

        except ClaimAbandoned as e:
            # Not committed: the worker leaves the group next, and another one gets it.
            logger.warning(
                "Job not started (%s); its message is left for another worker",
                e,
                extra={**log_ctx, "event": "job_claim_abandoned"},
            )

        except CommitFailedError:
            # Group rebalanced mid-job. The outcome is already in Postgres; the message
            # will be redelivered, so a duplicate run is possible (enable_duplicate_records=False
            # dedups by content).
            logger.warning(
                "Offset commit failed: group rebalanced; message will be redelivered",
                extra={"event": "commit_failed_rebalance"},
            )

        except Exception:
            logger.exception("Job processing error", extra={**log_ctx, "event": "message_error"})
            # Not committed, but not retried either: the next message's commit()
            # advances the whole partition past it (see above). Only a restart before
            # that redelivers it.

    def partitions(self) -> List[int]:
        """The partitions the consumer group gave this worker, sorted."""
        if self.consumer is None:
            return []
        return sorted(tp.partition for tp in self.consumer.assignment())

    async def _wait_unless_stopping(self, seconds: float) -> None:
        """Not a plain sleep: a SIGTERM waited the backoff out, up to 256 s."""
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), seconds)

    def request_stop(self) -> None:
        """Ask the loop to exit after the current job (safe from a signal handler)."""
        self._stop_requested = True
        if self._loop is not None:
            # A plain set() from a signal handler does not wake a loop that waits.
            self._loop.call_soon_threadsafe(self._stopping.set)
        self._running = False
        self.executor.stopping = True

    @property
    def stop_requested(self) -> bool:
        """True once :meth:`request_stop` was called (a second signal then forces exit)."""
        return self._stop_requested
