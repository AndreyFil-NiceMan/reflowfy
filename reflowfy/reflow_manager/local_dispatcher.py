"""Local job dispatcher for ReflowManager."""

import logging
import threading
from typing import TYPE_CHECKING, Dict, Any, List, Optional


from reflowfy.destinations.pool import close_loop_pool, open_loop_pool
from reflowfy.reflow_manager.dispatcher import (
    TOKEN_WAIT_SECONDS,
    BaseDispatcher,
    OnSent,
    ShouldStop,
)
from reflowfy.reflow_manager.rate_limiter import RateLimiter

if TYPE_CHECKING:
    from reflowfy.worker.executor import WorkerExecutor

logger = logging.getLogger(__name__)

# Local runs executing jobs at once in this process; the others wait their turn. Each has
# a database pool of its own, and every open run has a thread, however many there are.
LOCAL_RUNS_EXECUTING = 40
_executing = threading.BoundedSemaphore(LOCAL_RUNS_EXECUTING)


class LocalDispatcher(BaseDispatcher):
    """
    Dispatches jobs locally by running them in-process.

    Creates a fresh WorkerExecutor for each batch to avoid asyncpg
    connection issues across event loop boundaries (each batch runs
    in its own asyncio.run() via _run_async).

    Supports rate limiting via the same token-bucket RateLimiter
    used by KafkaDispatcher.

    Destination connections are pooled per event loop — the loop that drives one
    execution — and closed by :meth:`close` at the end of it: a Kafka producer
    belongs to the loop that started it.
    """

    def __init__(self, rate_limiter: RateLimiter, db_session: Any = None):
        super().__init__(rate_limiter)

    def _create_executor(self) -> "WorkerExecutor":
        """Create a fresh WorkerExecutor instance."""
        from reflowfy.worker.executor import WorkerExecutor

        return WorkerExecutor()

    async def dispatch_jobs_batch(
        self,
        jobs: List[Dict[str, Any]],
        pipeline_name: str,
        rate_limit: Optional[float] = None,
        on_sent: Optional[OnSent] = None,
        should_stop: Optional[ShouldStop] = None,
        on_unsendable: Optional[Any] = None,  # nothing is serialized locally: never unsendable
    ) -> int:
        """Dispatch batch locally with rate limiting and a fresh executor."""
        while not _executing.acquire(timeout=1):
            if should_stop and should_stop():
                return 0
        try:
            return await self._execute(jobs, pipeline_name, rate_limit, on_sent, should_stop)
        finally:
            _executing.release()

    async def _execute(
        self,
        jobs: List[Dict[str, Any]],
        pipeline_name: str,
        rate_limit: Optional[float],
        on_sent: Optional[OnSent],
        should_stop: Optional[ShouldStop],
    ) -> int:
        executor = self._create_executor()
        open_loop_pool()  # kept across this execution's batches; close() closes it
        dispatched = 0

        try:
            for job in jobs:
                if should_stop and should_stop():
                    break
                # Rate limit: acquire a token before each job (same as KafkaDispatcher)
                if rate_limit is not None:
                    acquired = self.rate_limiter.acquire_token(
                        pipeline_name, rate_limit, max_wait=TOKEN_WAIT_SECONDS
                    )
                    if not acquired:
                        logger.debug(
                            "No rate-limit token yet after %d jobs; returning",
                            dispatched,
                            extra={"event": "rate_limit_wait", "jobs_dispatched": dispatched},
                        )
                        break

                try:
                    await executor.execute_job(job)
                except Exception:
                    logger.error(
                        "Local job execution failed",
                        exc_info=True,
                        extra={"event": "local_dispatch_error", "job_id": job.get("job_id")},
                    )
                # Counted whatever the outcome: the executor already recorded it on the
                # job row, and the caller needs "first N handled" to stay true.
                dispatched += 1
                if on_sent:
                    on_sent(job)
        finally:
            await executor.close()

        return dispatched

    async def close(self) -> None:
        """Close the destination connections pooled in this (execution's) loop."""
        await close_loop_pool()
