"""The token bucket rows of ``rate_limit_state``: refill math, and taking tokens from a worker.

The manager's :class:`~reflowfy.reflow_manager.rate_limiter.RateLimiter` (jobs per minute)
and the worker's record limiter (records per minute,
:mod:`reflowfy.execution.record_rate`) share one formula, :func:`refill`. Workers only
ever take from a bucket: the manager creates it before the first job is dispatched and
deletes it when the execution ends, so a missing row means the execution is over. A row
whose ``refill_rate`` is 0 is a run whose record limit was lifted mid-run
(``PATCH /executions/{id}/rate-limit``): it grants whatever is asked.
"""

import math
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import case, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from reflowfy.store.models import RateLimitState

# The record bucket's key is its job bucket's (``<pipeline>:<execution_id>``) plus this.
RECORDS_SUFFIX = ":records"


def record_bucket_key(pipeline_name: str, execution_id: str) -> str:
    """The record bucket of one execution (records per minute), beside its job bucket."""
    return f"{pipeline_name}:{execution_id}{RECORDS_SUFFIX}"


def refill(
    tokens: float, last_update: datetime, now: datetime, rate_per_second: float, capacity: float
) -> float:
    """The tokens a bucket holds at ``now``: what it had, plus what accrued, capped."""
    elapsed = max(0.0, (now - last_update).total_seconds())
    return min(tokens + elapsed * rate_per_second, capacity)


def utc_now() -> datetime:
    """The naive-UTC timestamp ``rate_limit_state.last_update`` is stored in."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


async def rate_of(session: AsyncSession, key: str) -> Optional[float]:
    """The bucket's rate in tokens per second (0: no limit just now); None: no bucket."""
    rate = (
        await session.execute(
            select(RateLimitState.refill_rate).where(RateLimitState.pipeline_name == key)
        )
    ).scalar_one_or_none()
    await session.rollback()
    return None if rate is None else float(rate)


@dataclass(frozen=True)
class Grant:
    """Whole tokens taken and the bucket balance observed in the same operation."""

    count: int
    rate: float
    remaining: float = 0.0
    # Local monotonic observation, before the database commit/rollback round trip.
    observed_at: Optional[float] = field(default=None, compare=False)

    revision: Optional[int] = field(default=None, compare=False)

    def refill_delay(self, missing: int) -> float:
        """Wait for the next useful grant, never longer than a full bucket refill."""
        # Capacity is max(1, rate). Only whole tokens can be withdrawn.
        target = min(missing, max(1, int(self.rate)))
        return max(0.0, target - self.remaining) / self.rate


async def take(session: AsyncSession, key: str, want: int) -> Optional[Grant]:
    """Take up to ``want`` whole tokens from the bucket ``key``.

    Returns the grant, remaining balance and rate in tokens per second as it
    is now, so a caller follows a rate changed mid-run. A rate of 0 means no limit: all
    of ``want`` is granted.

    Partial grants on purpose: a caller that needs more than the bucket can hold (a
    job of 1 000 records at 60 a minute) collects them as they accrue. The row is
    locked (``FOR UPDATE``) for the read-modify-write, so workers never take the same
    token. None: there is no such bucket (its execution ended).
    """
    row = (
        await session.execute(
            select(RateLimitState).where(RateLimitState.pipeline_name == key).with_for_update()
        )
    ).scalar_one_or_none()
    if row is None:
        await session.rollback()
        return None
    rate = float(row.refill_rate)
    if rate <= 0:
        await session.rollback()  # the limit was lifted: nothing to count
        return Grant(want, 0.0)
    observed = time.monotonic()
    now = utc_now()
    available = refill(row.tokens, row.last_update, now, row.refill_rate, row.max_tokens)
    granted = min(want, math.floor(available))
    if granted <= 0:
        await session.rollback()  # nothing taken: the refill is recomputed next time
        return Grant(0, rate, available, observed)
    row.tokens = available - granted
    row.last_update = now
    await session.commit()
    return Grant(granted, rate, available - granted, observed)


async def give_back(session: AsyncSession, key: str, n: int) -> None:
    """Put ``n`` unused tokens back in the bucket ``key``, up to what it can hold.

    Nothing happens when the bucket is gone (its run ended) or unlimited (rate 0).
    """
    tokens = RateLimitState.tokens + n
    await session.execute(
        update(RateLimitState)
        .where(RateLimitState.pipeline_name == key, RateLimitState.refill_rate > 0)
        .values(
            tokens=case(
                (tokens > RateLimitState.max_tokens, RateLimitState.max_tokens), else_=tokens
            )
        )
    )
    await session.commit()
