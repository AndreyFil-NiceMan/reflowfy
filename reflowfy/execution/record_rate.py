"""The worker side of a pipeline's record rate limit: one :class:`JobPacer` per job.

Every worker of an execution takes tokens from one bucket row in ``rate_limit_state``
(:func:`~reflowfy.store.token_bucket.record_bucket_key`), created by the manager before the first dispatch and
deleted when the execution ends. A pacer takes about a second's worth at a time and
keeps the rest for the job's next send, so a busy worker locks the row about once a
second, not once per record. Over any window T the records sent stay under
``rate·T + capacity + workers × lease``.

The rate is the bucket's, read back on every take: ``PATCH /executions/{id}/rate-limit``
changes it in place and the jobs already sending follow it within about a second. A rate
of 0 means the limit was lifted mid-run; the pacer then takes ``LEASE_MAX`` at a time, so
putting a limit back applies again within a hundred records.

A missing bucket means the execution was cancelled or failed while the job ran:
:class:`~reflowfy.core.record_rate.RecordRateStopped`, and the job stops sending. A
database error is waited out (with backoff): the limit is never exceeded.
"""

import asyncio
import os
import time
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

from reflowfy.core.record_rate import RecordRateStopped
from reflowfy.observability.logging import get_logger
from reflowfy.store import token_bucket

logger = get_logger("worker.record_rate")

# Takes up to n tokens from a bucket: how many it gave and the bucket's rate (tokens/s,
# 0 = no limit now), or None if the bucket is gone.
Take = Callable[[str, int], Awaitable[Optional[Tuple[int, float]]]]
# The bucket's rate in tokens/s (0 = no limit now), or None if there is no bucket.
RateOf = Callable[[str], Awaitable[Optional[float]]]

LEASE_MAX = 100  # tokens taken per request, at most (about a second's worth below 6000/min)
MAX_SLEEP_SECONDS = 5.0  # between two asks while waiting (so an ended run is noticed)
DB_BACKOFF_MAX_SECONDS = 30.0
RATE_CACHE_SECONDS = 1.0  # how long a worker reuses a run's rate before reading it again
RATE_CACHE_PRUNE_SIZE = 256  # runs remembered before expired entries are dropped


def database_take(session_factory: Callable[[], Any]) -> Take:
    """A :data:`Take` that uses a session from ``session_factory`` per call."""

    async def take(key: str, want: int) -> Optional[Tuple[int, float]]:
        async with session_factory() as session:
            return await token_bucket.take(session, key, want)

    return take


def database_rate_of(session_factory: Callable[[], Any]) -> RateOf:
    """A :data:`RateOf` that uses a session from ``session_factory`` per call."""

    async def rate_of(key: str) -> Optional[float]:
        async with session_factory() as session:
            return await token_bucket.rate_of(session, key)

    return rate_of


def cached_rate_of(
    rate_of: RateOf,
    seconds: float = RATE_CACHE_SECONDS,
    clock: Callable[[], float] = time.monotonic,
) -> RateOf:
    """``rate_of`` read at most once per ``seconds`` per bucket; "no bucket" is kept too.

    The worker asks before every job, and a session per ask cost about 0.7 ms (pool
    ping, BEGIN, SELECT, ROLLBACK): a fifth of a short job's time on every pipeline,
    including the ones that never have a record limit. A rate changed mid-run now
    reaches new jobs within ``seconds``, the delay the manager's dispatch loop already
    has. Jobs already sending follow the rate each take returns, uncached, and a take
    still finds a deleted bucket at once. A failed read is not kept.
    """
    cache: Dict[str, Tuple[float, Optional[float]]] = {}

    async def cached(key: str) -> Optional[float]:
        now = clock()
        hit = cache.get(key)
        if hit is not None and now - hit[0] < seconds:
            return hit[1]
        rate = await rate_of(key)
        if len(cache) >= RATE_CACHE_PRUNE_SIZE:
            for stale in [k for k, (at, _) in cache.items() if now - at >= seconds]:
                del cache[stale]
        cache[key] = (now, rate)
        return rate

    return cached


def max_poll_seconds() -> float:
    """How long a worker may spend on one Kafka message before the broker evicts it."""
    return int(os.getenv("KAFKA_MAX_POLL_INTERVAL_MS", "3600000")) / 1000


class JobPacer:
    """Record tokens for one job, from its execution's shared bucket.

    ``expected`` is how many records the job is about to send: the pacer never takes
    more than that ahead, so tokens a job leaves unused stay small (a 1-record job does
    not lease 100).
    """

    def __init__(
        self,
        key: str,
        rate_per_minute: float,
        take: Take,
        expected: int,
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.key = key
        self.rate_per_second = 0.0
        self._lease = LEASE_MAX
        self._follow(rate_per_minute / 60.0)
        self._take = take
        self._expected = expected
        self._sleep = sleep
        self._held = 0
        self._lock = asyncio.Lock()
        # What the job used: tokens handed out, and seconds slept waiting for them.
        self.tokens = 0
        self.wait_seconds = 0.0

    def _follow(self, rate_per_second: float) -> None:
        """Take on the bucket's rate (it may change mid-run); 0 means no limit now."""
        self.rate_per_second = rate_per_second
        limited = rate_per_second > 0
        self._lease = max(1, min(LEASE_MAX, int(rate_per_second))) if limited else LEASE_MAX

    @property
    def slice_size(self) -> int:
        """Records a sliceable destination sends per :meth:`acquire` (about a second's worth)."""
        return self._lease

    def expected_seconds(self) -> float:
        """How long sending the expected records takes at this rate (0: no limit now)."""
        if self.rate_per_second <= 0:
            return 0.0
        return self._expected / self.rate_per_second

    async def acquire(self, n: int) -> None:
        """Return once ``n`` tokens are held; the job's coroutines are served in order."""
        if n <= 0:
            return
        async with self._lock:
            backoff = 0.0
            while self._held < n:
                missing = n - self._held
                # Ahead of this send, only what the job will still ask for.
                ahead = max(0, self._expected - self.tokens - n)
                want = max(missing, min(self._lease, missing + ahead))
                try:
                    got = await self._take(self.key, want)
                except Exception:
                    backoff = min(max(backoff * 2, 1.0), DB_BACKOFF_MAX_SECONDS)
                    logger.warning(
                        "Could not take record-rate tokens (database error); retrying in %.0fs",
                        backoff,
                        exc_info=True,
                        extra={"event": "record_rate_db_error", "retry_in_seconds": backoff},
                    )
                    await self._wait(backoff)
                    continue
                backoff = 0.0
                if got is None:
                    raise RecordRateStopped(
                        "The execution ended while this job waited for its record rate limit; "
                        "the rest of its records were not sent"
                    )
                granted, rate = got
                self._follow(rate)
                self._held += granted
                if self._held < n and rate > 0:
                    wait = min(MAX_SLEEP_SECONDS, (n - self._held) / self.rate_per_second)
                    logger.debug(
                        "Waiting %.2fs for %d record-rate tokens",
                        wait,
                        n - self._held,
                        extra={"event": "record_rate_wait", "wait_seconds": round(wait, 3)},
                    )
                    await self._wait(wait)
            self._held -= n
            self.tokens += n

    async def _wait(self, seconds: float) -> None:
        self.wait_seconds += seconds
        await self._sleep(seconds)
