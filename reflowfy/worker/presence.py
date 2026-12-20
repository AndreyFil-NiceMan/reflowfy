"""The worker's row in ``worker_processes``: who it is and what it holds, beaten every
``WORKER_HEARTBEAT_SECONDS`` (10) while it runs, so ``GET /system/health`` can say which
workers are online, which partitions they hold and which job each is running.

The beat is a task on the worker's event loop. A job's user code runs in threads, so
the loop is free and the beat goes on during a job. A failed beat (Postgres down) is
logged once per outage and never stops the worker: the jobs do not depend on it.
"""

import asyncio
import os
import socket
import uuid
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Optional, Tuple

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from reflowfy.observability.logging import get_logger
from reflowfy.observability.metrics import JobOutcome
from reflowfy.store.db_clock import utc_now
from reflowfy.store.models import WorkerProcess

logger = get_logger(__name__)

#: Rows not beaten for this long are deleted when a worker starts.
ROW_RETENTION = timedelta(hours=24)


def heartbeat_seconds() -> float:
    """``WORKER_HEARTBEAT_SECONDS``, default 10."""
    return float(os.getenv("WORKER_HEARTBEAT_SECONDS", "10"))


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class WorkerPresence:
    """One worker process's row, and the counts it reports."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession], version: str) -> None:
        self._sessions = sessions
        self.version = version
        self.hostname = socket.gethostname()
        self.pid = os.getpid()
        # A restarted container keeps its hostname, and often its pid (1): the suffix
        # keeps the old process's row apart from the new one's.
        self.worker_id = f"{self.hostname}:{self.pid}:{uuid.uuid4().hex[:8]}"
        self.interval = heartbeat_seconds()
        self.started_at = _now()  # until register reads the database's clock
        self.current: Optional[Tuple[str, Optional[str]]] = None
        # Deliveries by outcome, the labels of ``reflowfy_jobs_processed_total``: a
        # redelivered or superseded delivery is not a job this worker completed.
        self.job_outcomes: Dict[str, int] = {}
        self._failing = False

    def job_started(self, job_id: str, execution_id: Optional[str]) -> None:
        self.current = (job_id, execution_id)

    def job_ended(self) -> None:
        self.current = None

    def count(self, outcome: JobOutcome) -> None:
        """Count one finished delivery (the executor's ``on_outcome``)."""
        self.job_outcomes[outcome.value] = self.job_outcomes.get(outcome.value, 0) + 1

    async def register(self, partitions: List[int]) -> None:
        """Delete the rows of workers long gone, then write this process's own."""
        async with self._sessions() as db:
            # The database's clock, like the beats: the manager judges them by it too.
            now: datetime = (await db.execute(select(utc_now()))).scalar_one()
            self.started_at = now
            await db.execute(
                delete(WorkerProcess).where(WorkerProcess.heartbeat_at < now - ROW_RETENTION)
            )
            await db.commit()
        await self.beat(partitions)
        logger.info(
            "Worker %s registered (heartbeat every %ss)",
            self.worker_id,
            self.interval,
            extra={"event": "worker_registered", "worker_id": self.worker_id},
        )

    async def beat(self, partitions: List[int], stopped: bool = False) -> None:
        """Write what this worker holds now; ``stopped`` marks it drained.

        The row is written whether or not it is there: the first beat creates it, and so
        does a beat after the row went (a database reset while the worker runs), which an
        update alone would miss on every beat after.
        """
        job_id, execution_id = self.current or (None, None)
        values = {
            # Stamped by the database: a worker whose clock runs behind would look stale.
            "heartbeat_at": utc_now(),
            "stopped_at": utc_now() if stopped else None,
            "partitions": [] if stopped else partitions,
            "current_job_id": job_id,
            "current_execution_id": execution_id,
            "job_outcomes": dict(self.job_outcomes),
        }
        async with self._sessions() as db:
            written = await db.execute(
                update(WorkerProcess)
                .where(WorkerProcess.worker_id == self.worker_id)
                .values(**values)
            )
            if not getattr(written, "rowcount", 0):
                db.add(
                    WorkerProcess(
                        worker_id=self.worker_id,
                        hostname=self.hostname,
                        pid=self.pid,
                        version=self.version,
                        heartbeat_seconds=self.interval,
                        started_at=self.started_at,
                        **values,
                    )
                )
            await db.commit()

    async def run(self, partitions: Callable[[], List[int]]) -> None:
        """Beat every ``interval`` seconds until cancelled; registers first."""
        registered = False
        while True:
            try:
                if registered:
                    await self.beat(partitions())
                else:
                    await self.register(partitions())
                    registered = True
                if self._failing:
                    self._failing = False
                    logger.info(
                        "Worker heartbeat written again",
                        extra={"event": "worker_heartbeat_restored", "worker_id": self.worker_id},
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._failing:
                    self._failing = True
                    logger.warning(
                        "Worker heartbeat not written (%s); /system/health will show this "
                        "worker as stale until it is",
                        type(exc).__name__,
                        extra={
                            "event": "worker_heartbeat_failed",
                            "worker_id": self.worker_id,
                            "error_type": type(exc).__name__,
                        },
                    )
            await asyncio.sleep(self.interval)

    async def stop(self) -> None:
        """Mark this worker stopped (it drained); logged, never raised."""
        try:
            await self.beat([], stopped=True)
        except Exception as exc:
            logger.warning(
                "Could not mark worker %s stopped (%s)",
                self.worker_id,
                type(exc).__name__,
                extra={
                    "event": "worker_stop_not_recorded",
                    "worker_id": self.worker_id,
                    "error_type": type(exc).__name__,
                },
            )
            return
        logger.info(
            "Worker %s stopped",
            self.worker_id,
            extra={"event": "worker_stopped", "worker_id": self.worker_id},
        )
