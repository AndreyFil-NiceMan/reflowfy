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
from typing import Any, NamedTuple, Optional

from sqlalchemy import case, delete, exists, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution, RateLimitState
from reflowfy.store.states import ExecutionState

# The record bucket's key is its job bucket's (``<pipeline>:<execution_id>``) plus this.
RECORDS_SUFFIX = ":records"


def execution_bucket_key(pipeline_name: str, execution_id: str) -> str:
    """The job bucket of one execution.

    Per execution, not per pipeline: two executions of one pipeline running at once
    each get their own rate instead of overwriting each other's refill rate.
    """
    return f"{pipeline_name}:{execution_id}"


def record_bucket_key(pipeline_name: str, execution_id: str) -> str:
    """The record bucket of one execution (records per minute), beside its job bucket."""
    return execution_bucket_key(pipeline_name, execution_id) + RECORDS_SUFFIX


def drop_buckets(db: Session, pipeline_name: str, execution_id: str) -> None:
    """Delete both buckets of an execution, only while it is in a terminal state.

    One statement, so a /retry-failed that reopens the execution (and whose new loop
    recreates them) cannot fall between the check and the delete. A job still sending
    under the record rate limit finds its bucket gone and stops.
    """
    ended = exists().where(
        Execution.execution_id == execution_id,
        Execution.state.in_(ExecutionState.TERMINAL),
    )
    keys = [
        execution_bucket_key(pipeline_name, execution_id),
        record_bucket_key(pipeline_name, execution_id),
    ]
    db.execute(
        delete(RateLimitState)
        .where(RateLimitState.pipeline_name.in_(keys), ended)
        .execution_options(synchronize_session=False)
    )
    db.commit()


def refill(
    tokens: float, last_update: datetime, now: datetime, rate_per_second: float, capacity: float
) -> float:
    """The tokens a bucket holds at ``now``: what it had, plus what accrued, capped."""
    elapsed = max(0.0, (now - last_update).total_seconds())
    return min(tokens + elapsed * rate_per_second, capacity)


def utc_now() -> datetime:
    """This host's clock, as the naive UTC ``rate_limit_state.last_update`` is stored in."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


# The database's own clock, in the same form. ``now()`` would be the transaction's start,
# before any wait for the row's lock.
_DATABASE_CLOCK: Any = func.timezone("utc", func.clock_timestamp())


def _has_clock(session: Any) -> bool:
    return bool(session.get_bind().dialect.name == "postgresql")


def database_now(session: Session) -> datetime:
    """PostgreSQL's clock; this host's on another database (one host uses it).

    Every process that takes from a bucket has to read the same clock. With each host's
    own, two hosts 1 s apart each saw the other's last take as a second old and refilled the
    bucket for it: four workers up to 3 s apart sent 558% of the rate.
    """
    if not _has_clock(session):
        return utc_now()
    now: datetime = session.execute(select(_DATABASE_CLOCK)).scalar_one()
    return now


# A bucket last updated this far in the future means the clock was set back. Less is only
# two takers that read the clock and got the row's lock in the opposite order.
CLOCK_STEP_SECONDS = 1.0


class Accrued(NamedTuple):
    tokens: float
    #: What ``last_update`` becomes when this balance is written.
    at: datetime
    #: The clock was set back: write the row even if nothing is taken, or the bucket stays
    #: frozen until the clock passes the old ``last_update`` again.
    stepped_back: bool


def accrue(row: Any, now: datetime) -> Accrued:
    """What a bucket (a ``rate_limit_state`` row, or its columns) holds at ``now``."""
    stepped_back = (row.last_update - now).total_seconds() > CLOCK_STEP_SECONDS
    since = now if stepped_back else row.last_update
    tokens = refill(row.tokens, since, now, row.refill_rate, row.max_tokens)
    return Accrued(tokens, max(since, now), stepped_back)


def lock_bucket(session: Any, key: str) -> Any:
    """Select the bucket ``key`` for update, with the database's clock beside it (one
    round trip) where there is one; :func:`locked_now` reads it from the row."""
    clock = (_DATABASE_CLOCK,) if _has_clock(session) else ()
    return (
        select(RateLimitState, *clock).where(RateLimitState.pipeline_name == key).with_for_update()
    )


def locked_now(found: Any) -> datetime:
    """The clock of a :func:`lock_bucket` row; this host's when the database gave none."""
    now: datetime = found[1] if len(found) > 1 else utc_now()
    return now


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
    found = (await session.execute(lock_bucket(session, key))).one_or_none()
    if found is None:
        await session.rollback()
        return None
    row: RateLimitState = found[0]
    rate = float(row.refill_rate)
    if rate <= 0:
        await session.rollback()  # the limit was lifted: nothing to count
        return Grant(want, 0.0)
    observed = time.monotonic()
    available, at, stepped_back = accrue(row, locked_now(found))
    granted = min(want, math.floor(available))
    if granted <= 0 and not stepped_back:
        await session.rollback()  # nothing taken: the refill is recomputed next time
        return Grant(0, rate, available, observed)
    row.tokens = available - granted
    row.last_update = at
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
