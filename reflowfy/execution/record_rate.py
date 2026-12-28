"""The worker side of a pipeline's record rate limit: one :class:`JobPacer` per job.

Workers given ``REFLOWFY_RATE_SCHEDULER_URL`` (the chart's default) use a job-bound
reservation and ask the manager for more tokens. All others, local mode among them, take
from the database directly, as below.
Every worker of an execution shares one bucket row in ``rate_limit_state``
(:func:`~reflowfy.store.token_bucket.record_bucket_key`), created by the manager before the first dispatch and
deleted when the execution ends. A pacer takes about a second's worth at a time and
keeps the rest for the job's next send, so a busy worker locks the row about once a
second, not once per record. Over any window T the records sent stay under
``rate·T + capacity + workers × lease``.

The rate is the bucket's, read back on every take: ``PATCH /executions/{id}/rate-limit``
changes it in place and the jobs already sending follow it within about a second. A rate
of 0 means the limit was lifted mid-run; the pacer then takes ``LEASE_MAX`` at a time, so
putting a limit back applies again within a hundred records.

What a job leaves unused stays with the worker (:class:`HeldTokens`) for the run's next
job, for at most :data:`HOLD_SECONDS`, and then goes back to the bucket. So a job takes
a full lease even when it sends a few records, and the jobs after it on that worker
send without a database round trip; and no token is lost when a job sends fewer records
than it expected (a send that failed part way, a group skipped). What a worker holds
stays within one lease per run, so the bound above is unchanged.

A missing bucket means the execution was cancelled or failed while the job ran:
:class:`~reflowfy.core.exceptions.RecordRateStopped`, and the job stops sending. A
database error is waited out (with backoff): the limit is never exceeded.
"""

import asyncio
import math
import random
import threading
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from reflowfy.core.exceptions import PipelineError
from reflowfy.core.exceptions import RecordRateStopped
from reflowfy.core.kafka_settings import max_poll_interval_ms
from reflowfy.destinations.record import targets_of
from reflowfy.observability.logging import get_logger
from reflowfy.store import token_bucket
from reflowfy.store.db_errors import database_error_fields

logger = get_logger("worker.record_rate")

# Takes up to n tokens from a bucket: how many it gave and the bucket's rate (tokens/s,
# 0 = no limit now), or None if the bucket is gone.
Take = Callable[[str, int], Awaitable[Optional[token_bucket.Grant]]]
# The bucket's rate in tokens/s (0 = no limit now), or None if there is no bucket.
RateOf = Callable[[str], Awaitable[Optional[float]]]
# Puts n unused tokens back in a bucket (nothing if it is gone or unlimited).
GiveBack = Callable[[str, int], Awaitable[None]]

SINGLE_SLOT_RPM = 12.0  # At least five seconds between successive records.
LEASE_MAX = 100  # tokens taken per request, at most (about a second's worth below 6000/min)
MAX_SLEEP_SECONDS = 5.0  # between two asks while waiting (so an ended run is noticed)
DB_BACKOFF_MAX_SECONDS = 30.0
RATE_CACHE_SECONDS = 1.0  # how long a worker reuses a run's rate before reading it again
RATE_CACHE_PRUNE_SIZE = 256  # runs remembered before expired entries are dropped
HOLD_SECONDS = 1.0  # how long a worker keeps a run's unused tokens for its next job


def tokens_for(destination: Any, records: List[Any]) -> int:
    """Record-rate tokens a send takes: one per record per destination it goes to (a
    ``pipeline_destination``, paced ``none``, takes none)."""
    return sum(
        target.record_pacing != "none"
        for record in records
        for target in targets_of(destination, record)
    )


class LocalBucket:
    """An in-process token bucket with the semantics of the run's ``rate_limit_state`` row.

    For a run with no database (``reflowfy test``): it starts with one token, holds at
    most a second's worth (at least one), and :meth:`take` grants whole tokens, maybe
    fewer than asked, as :func:`~reflowfy.store.token_bucket.take` does. So a
    :class:`JobPacer` on it sends at the rate the workers of an execution would.
    """

    def __init__(self, rate_per_minute: float, clock: Callable[[], float] = time.monotonic) -> None:
        self.rate_per_second = rate_per_minute / 60.0
        self.capacity = max(1.0, self.rate_per_second)
        self._tokens = 1.0
        self._clock = clock
        self._at = clock()
        self._lock = threading.Lock()  # a child run may take from another thread

    async def take(self, key: str, want: int) -> Optional[token_bucket.Grant]:
        """Up to ``want`` tokens now, and the rate in tokens/s (``key`` is not used)."""
        with self._lock:
            now = self._clock()
            elapsed = max(0.0, now - self._at)
            self._tokens = min(self._tokens + elapsed * self.rate_per_second, self.capacity)
            self._at = now
            granted = min(want, math.floor(self._tokens))
            self._tokens -= granted
            return token_bucket.Grant(granted, self.rate_per_second, self._tokens)


def database_take(session_factory: async_sessionmaker[AsyncSession]) -> Take:
    """A :data:`Take` that uses a session from ``session_factory`` per call."""

    async def take(key: str, want: int) -> Optional[token_bucket.Grant]:
        async with session_factory() as session:
            return await token_bucket.take(session, key, want)

    return take


def database_rate_of(session_factory: async_sessionmaker[AsyncSession]) -> RateOf:
    """A :data:`RateOf` that uses a session from ``session_factory`` per call."""

    async def rate_of(key: str) -> Optional[float]:
        async with session_factory() as session:
            return await token_bucket.rate_of(session, key)

    return rate_of


def database_give_back(session_factory: async_sessionmaker[AsyncSession]) -> GiveBack:
    """A :data:`GiveBack` that uses a session from ``session_factory`` per call."""

    async def give_back(key: str, n: int) -> None:
        async with session_factory() as session:
            await token_bucket.give_back(session, key, n)

    return give_back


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


class _Held:
    """One run's unused tokens on this worker: how many, since when, and their expiry."""

    def __init__(
        self, count: int, since: float, expiry: asyncio.TimerHandle, rate: Optional[float]
    ) -> None:
        self.count = count
        self.since = since
        self.expiry = expiry
        self.rate = rate


class HeldTokens:
    """A worker's unused record tokens, per run, kept for that run's next job.

    Tokens are kept for :data:`HOLD_SECONDS` from the time they were taken from the
    bucket (so they are spent within about the second they were leased for, as a job's
    own lease is), then given back. ``close`` gives back what is left; the worker calls
    it when it stops. A failed give-back is logged and the tokens are dropped: the run
    sends a little under its rate, never over it.
    """

    def __init__(self, give_back: GiveBack, hold_seconds: float = HOLD_SECONDS) -> None:
        self._give_back = give_back
        self._hold_seconds = hold_seconds
        self._held: Dict[str, _Held] = {}
        self._returning: Set["asyncio.Task[None]"] = set()

    def take(self, key: str, n: int, rate: Optional[float] = None) -> Tuple[int, float]:
        """Up to ``n`` of the run's tokens, and when they were taken from the bucket."""
        held = self._held.get(key)
        if held is None:
            return 0, 0.0
        if rate is not None and held.rate is not None and not math.isclose(rate, held.rate):
            # Never credit a previous rate's surplus to a new, potentially slower bucket.
            held.expiry.cancel()
            del self._held[key]
            return 0, 0.0
        # A delayed event loop can run the next job before the expiry callback.
        if asyncio.get_running_loop().time() >= held.since + self._hold_seconds:
            held.expiry.cancel()
            self._expire(key)
            return 0, 0.0
        got = min(n, held.count)
        held.count -= got
        if held.count == 0:
            held.expiry.cancel()
            del self._held[key]
        return got, held.since

    def keep(self, key: str, n: int, since: float, rate: Optional[float] = None) -> None:
        """Keep ``n`` tokens taken from the bucket at ``since`` (loop time) for the run."""
        held = self._held.get(key)
        if held is not None:
            held.count += n
            return  # older ones are there: they set the expiry
        loop = asyncio.get_running_loop()
        delay = max(0.0, since + self._hold_seconds - loop.time())
        self._held[key] = _Held(n, since, loop.call_later(delay, self._expire, key), rate)

    def _expire(self, key: str) -> None:
        held = self._held.pop(key)
        task = asyncio.get_running_loop().create_task(self._return(key, held.count))
        self._returning.add(task)
        task.add_done_callback(self._returning.discard)

    async def _return(self, key: str, n: int) -> None:
        try:
            await self._give_back(key, n)
        except Exception as exc:
            logger.warning(
                "Could not give %d unused record-rate tokens back (database error)",
                n,
                exc_info=True,
                extra={
                    "event": "record_rate_give_back_failed",
                    "tokens": n,
                    **database_error_fields(exc),
                },
            )

    async def close(self) -> None:
        """Give back every token still held, and wait for the ones on their way back."""
        for key, held in list(self._held.items()):
            held.expiry.cancel()
            del self._held[key]
            await self._return(key, held.count)
        if self._returning:
            await asyncio.gather(*self._returning)


def max_poll_seconds() -> float:
    """How long a worker may spend on one Kafka message before the broker evicts it."""
    return max_poll_interval_ms() / 1000


class JobPacer:
    """Record tokens for one job, from its execution's shared bucket.

    ``expected`` is how many records the job is about to send. With ``held`` (the
    worker's :class:`HeldTokens`) the pacer spends the run's kept tokens first, takes a
    full lease from the bucket, and :meth:`finish` keeps what is left for the next job.
    Without it, it never takes more than the job still expects to send.
    """

    def __init__(
        self,
        key: str,
        rate_per_minute: float,
        take: Take,
        expected: int,
        *,
        held: Optional[HeldTokens] = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.key = key
        self.rate_per_second = 0.0
        self._lease = LEASE_MAX
        self._follow(rate_per_minute / 60.0)
        self._take = take
        self._expected = expected
        self._sleep = sleep
        self._carry = held
        self._held = 0
        self._held_since = 0.0  # loop time the oldest token in hand left the bucket
        self._lock = asyncio.Lock()
        # What the job used: tokens handed out, seconds slept waiting for them, the paced
        # sends (one per batch, slice or request: how the destination was paced), and the
        # tokens it got from what an earlier job of the run left on this worker.
        self.tokens = 0
        self.wait_seconds = 0.0
        self.sends = 0
        self.carried = 0
        self._next_wait_log = 0.0
        self._next_take = 0.0
        self._revision: Optional[int] = None

    def progress(
        self, window: List[Any], offset: int, total: int
    ) -> Optional[Callable[[str, List[Any]], None]]:
        """Track successful writes against positions in the routed plan, before dedup."""
        # Avoid two extra log lines and a position map per tiny, fast job.
        if total == len(window) and self.expected_seconds() < 1:
            return None
        positions: Dict[int, int] = {}
        for index, record in enumerate(window, offset + 1):
            # A repeated object (e.g. an interned integer) has no unique position.
            positions[id(record)] = 0 if id(record) in positions else index
        confirmed = 0
        next_log = 0.0
        logger.info(
            "Destination resolved for %d records. Starting paced delivery at %g/min "
            "(%d writes planned for this delivery)",
            total,
            self.rate_per_second * 60,
            self._expected,
            extra={
                "event": "record_rate_planned",
                "plan_records": total,
                "planned_writes": self._expected,
                "record_rate_limit": self.rate_per_second * 60,
            },
        )

        def sent(destination: str, records: List[Any]) -> None:
            nonlocal confirmed, next_log
            confirmed += len(records)
            now = time.monotonic()
            if self.rate_per_second > 1 and now < next_log and confirmed < self._expected:
                return
            next_log = now + 10.0
            indices = [positions.get(id(record), 0) for record in records]
            label = f"{len(records)} records"
            if (
                indices
                and all(indices)
                and indices[-1] - indices[0] + 1 == len(indices)
                and all(value == indices[0] + i for i, value in enumerate(indices))
            ):
                span = str(indices[0]) if len(indices) == 1 else f"{indices[0]}-{indices[-1]}"
                label = f"{'record' if len(indices) == 1 else 'records'} {span} of {total}"
            logger.info(
                "%s sent %s (%d/%d writes succeeded in this delivery)",
                destination,
                label,
                confirmed,
                self._expected,
                extra={
                    "event": "record_rate_sent",
                    "destination_type": destination,
                    "plan_records": total,
                    "record_positions": indices if len(indices) <= 100 and all(indices) else [],
                    "successful_writes": confirmed,
                    "planned_writes": self._expected,
                },
            )

        return sent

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
        await self._acquire(n, shrink=False)

    async def acquire_slice(self, n: int) -> int:
        """Allow a rate decrease to shrink the current slice before its first write."""
        return await self._acquire(n, shrink=True)

    async def _acquire(self, n: int, *, shrink: bool) -> int:
        if n <= 0:
            return 0
        async with self._lock:
            backoff = 0.0
            misses = 0
            # Expire only surplus from a previous send. A single atomic batch can
            # take many seconds to assemble and must keep its partial payments.
            if self._held and asyncio.get_running_loop().time() - self._held_since >= HOLD_SECONDS:
                self._held = 0
            if self._carry is not None and self._held < n:
                carried, since = self._carry.take(self.key, n - self._held, self.rate_per_second)
                self.carried += carried
                self._hold(carried, since)
            while self._held < n:
                missing = n - self._held
                if self._carry is not None:
                    want = max(missing, self._lease)  # the rest is kept for the next job
                else:
                    # Ahead of this send, only what the job will still ask for.
                    ahead = max(0, self._expected - self.tokens - n)
                    want = max(missing, min(self._lease, missing + ahead))
                # A successful grant tells us when another whole token is possible.
                # Do not immediately lock the row again just to get an empty grant.
                delay = self._next_take - time.monotonic()
                self._next_take = 0.0
                if delay > 0:
                    await self._wait(delay)
                taken_at = asyncio.get_running_loop().time()
                try:
                    got = await self._take(self.key, want)
                except PipelineError:
                    raise
                except Exception as exc:
                    backoff = min(max(backoff * 2, 1.0), DB_BACKOFF_MAX_SECONDS)
                    logger.warning(
                        "Could not obtain a record budget; retrying in %.0fs",
                        backoff,
                        exc_info=True,
                        extra={
                            "event": "record_rate_db_error",
                            "retry_in_seconds": backoff,
                            **database_error_fields(exc),
                        },
                    )
                    await self._wait(backoff)
                    continue
                backoff = 0.0
                if got is None:
                    raise RecordRateStopped(
                        "The execution ended while this job waited for its record rate limit; "
                        "the rest of its records were not sent"
                    )
                if got.revision is not None:
                    if self._revision is not None and self._revision != got.revision:
                        self._held = 0
                    self._revision = got.revision
                    # The manager can wait in a FIFO before issuing a grant. A
                    # newly issued grant must not expire during that queue wait.
                    received = asyncio.get_running_loop().time()
                    if got.observed_at is not None:
                        self.wait_seconds += received - taken_at
                    taken_at = received
                self._follow(got.rate)
                if shrink:
                    n = min(n, self._lease)
                self._hold(got.count, taken_at)
                if got.revision is not None and got.count:
                    # Rejoin the FIFO as soon as more is needed. Sleeping again
                    # here penalizes batched sends and workers at the tail.
                    continue
                if got.observed_at is not None and got.rate > 0:
                    misses = 0 if got.count else misses + 1
                    if self._held >= n and got.remaining < 1:
                        target = min(want, max(1, int(got.rate * 0.05)))
                        # Give an already waiting worker first chance at the next
                        # refill. Keep this grace period below 3 ms and 3% of a slot.
                        grace = min(0.003, 0.03 / got.rate)
                        self._next_take = got.observed_at + min(
                            1.0, got.refill_delay(target) + grace
                        )
                if self._held < n and got.rate > 0:
                    # Another worker may take these tokens first. Always recheck.
                    wait = min(MAX_SLEEP_SECONDS, got.refill_delay(n - self._held))
                    if got.observed_at is not None:
                        wait -= time.monotonic() - got.observed_at
                        # Stagger workers that repeatedly lose the same refill. Bound
                        # the penalty so a lone worker recovers quickly after contention.
                        if 2 <= misses < 5 and got.rate >= 2:
                            # Retry on a whole slot boundary, never halfway between
                            # tokens. After four misses stop skipping slots, giving
                            # older waiters priority over recently successful workers.
                            slots = min(2 ** min(misses - 1, 3), int(got.rate / 2))
                            wait = min(
                                MAX_SLEEP_SECONDS, wait + random.randint(0, slots) / got.rate
                            )
                    wait = max(1e-6, wait)  # timestamp resolution of the stored balance
                    now = time.monotonic()
                    if wait >= 1 and now >= self._next_wait_log:
                        self._next_wait_log = now + 15
                        logger.info(
                            "Waiting for the next send at %g/min (tokens needed: %d, "
                            "checking again in %.1fs)",
                            got.rate * 60,
                            n - self._held,
                            wait,
                            extra={
                                "event": "record_rate_waiting",
                                "tokens_needed": n - self._held,
                                "record_rate_limit": got.rate * 60,
                            },
                        )
                    logger.debug(
                        "Waiting %.2fs for %d record-rate tokens",
                        wait,
                        n - self._held,
                        extra={"event": "record_rate_wait", "wait_seconds": round(wait, 3)},
                    )
                    await self._wait(wait)
            self._held -= n
            self.tokens += n
            self.sends += 1
            return n

    def _hold(self, n: int, since: float) -> None:
        if n <= 0:
            return
        self._held_since = since if self._held == 0 else min(self._held_since, since)
        self._held += n

    def finish(self) -> None:
        """The job is done sending: keep its unused tokens for the run's next job.

        Not while the limit is lifted (rate 0): those tokens were granted without being
        counted, and given back they would add a burst to a limit put back meanwhile.
        """
        if self._carry is not None and self._held > 0 and self.rate_per_second > 0:
            self._carry.keep(self.key, self._held, self._held_since, self.rate_per_second)
        self._held = 0

    async def _wait(self, seconds: float) -> None:
        self.wait_seconds += seconds
        await self._sleep(seconds)


def log_paced(log: Any, limit: Optional[float], pacer: JobPacer, send_seconds: float) -> None:
    """Log what the record rate limit cost a job, when it waited: the limit, what the job sent
    under it and how fast, so a query on ``event: record_rate_paced`` shows which runs the
    limit held back and by how much."""
    if pacer.wait_seconds <= 0:
        return
    per_minute = pacer.tokens / max(send_seconds, 0.001) * 60
    log.info(
        "Job paced by its record rate limit (%g/min): %d tokens used in %.2fs, waited %.2fs",
        limit,
        pacer.tokens,
        send_seconds,
        pacer.wait_seconds,
        extra={
            "event": "record_rate_paced",
            "record_rate_limit": limit,
            "record_rate_tokens": pacer.tokens,
            "record_rate_sends": pacer.sends,
            "record_rate_carried": pacer.carried,
            "wait_seconds": round(pacer.wait_seconds, 3),
            "send_seconds": round(send_seconds, 3),
            "records_per_minute": round(per_minute, 1),
        },
    )
