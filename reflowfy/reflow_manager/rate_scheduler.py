"""Manager-owned record allocation. PostgreSQL serializes all manager replicas."""

import asyncio
import math
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Callable, Dict, List, Optional
from weakref import WeakValueDictionary

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, PrivateAttr
from sqlalchemy.orm import Session, load_only

from reflowfy.core.api_auth import BUDGET_PATH
from reflowfy.execution.record_rate import LEASE_MAX
from reflowfy.reflow_manager.database import DBRoute
from reflowfy.store.models import Execution, Job, RateLimitState
from reflowfy.store.rate_budget import reserve, version
from reflowfy.store.states import ExecutionState, JobState
from reflowfy.store.token_bucket import (
    RECORDS_SUFFIX,
    Accrued,
    accrue,
    database_now,
    record_bucket_key,
)


class _RefillQueue:
    """Track queued requests including the current holder, even on cancellation."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.depth = 0

    @asynccontextmanager
    async def turn(self) -> AsyncGenerator[int, None]:
        self.depth += 1
        try:
            async with self.lock:
                yield self.depth
        finally:
            self.depth -= 1


class RequestBudget(BaseModel):
    execution_id: str
    job_id: str
    claim: str = Field(min_length=1, max_length=64)
    want: int = Field(gt=0, le=LEASE_MAX)


class Budget(BaseModel):
    count: int
    rate: float
    revision: int
    remaining: float
    _observed: float = PrivateAttr(default_factory=time.monotonic)

    def delay(self, want: int, depth: int) -> float:
        """When a useful grant should be available. Never authorize from a hint."""
        if self.rate <= 0:
            return 0.0
        # Let a queue of competitors rotate sooner. Keep two-token turns
        # when possible so moderate rates still amortize the HTTP/SQL cost.
        target = max(1, int(self.rate / 4))
        # Aim for a rotation in 600 ms across the active queue. One or two
        # callers still get the full quarter-second turn.
        if depth > 2:
            target = min(target, max(2, int(self.rate * 0.6 / depth)))
        target = min(want, LEASE_MAX, target)
        due = self._observed + (target - self.remaining) / self.rate
        return max(0.0, due - time.monotonic())


def _refill(db: Session, row: RateLimitState) -> Accrued:
    accrued = accrue(row, database_now(db))
    row.tokens, row.last_update = accrued.tokens, accrued.at
    return accrued


class RateScheduler:
    """One FIFO refill queue per execution in each manager process."""

    def __init__(self, sessions: Callable[[], Session]) -> None:
        self.sessions = sessions
        # Keep only timing hints. Every grant still locks and validates its claim.
        self.hints: OrderedDict[str, Budget] = OrderedDict()
        self.queues: WeakValueDictionary[str, _RefillQueue] = WeakValueDictionary()

    @staticmethod
    def allocate(db: Session, execution_id: str, ids: List[str], estimate: float) -> Dict[str, str]:
        """Split the available balance before dispatch. Commit reservations before Kafka."""
        run = (
            db.query(Execution)
            .filter_by(execution_id=execution_id)
            .populate_existing()
            .with_for_update()
            .one()
        )
        if run.state != ExecutionState.RUNNING or not run.record_rate_limit:
            db.rollback()
            return {}
        key = record_bucket_key(run.pipeline_name, execution_id)
        row = (
            db.query(RateLimitState)
            .filter_by(pipeline_name=key)
            .populate_existing()
            .with_for_update()
            .one()
        )
        balance = math.floor(_refill(db, row).tokens)
        revision = version(run.rate_limit_changed_at)
        # Lock in the same transaction as the debit. A redelivery may have already
        # claimed an apparently pending job. Never overwrite a running claim.
        pending = {
            j.job_id: j
            for j in db.query(Job)
            .options(load_only(Job.job_id, Job.claimed_by))
            .filter(
                Job.execution_id == execution_id, Job.job_id.in_(ids), Job.state == JobState.PENDING
            )
            .populate_existing()
            .with_for_update()
            .all()
        }
        reservations: Dict[str, str] = {}
        maximum = min(LEASE_MAX, max(1, int(estimate)))
        for job_id in ids:
            if job_id not in pending or balance <= 0:
                continue
            share = math.ceil(balance / (len(pending) - len(reservations)))
            count = min(maximum, share)
            marker = reserve(count, revision, ttl=max(1.0, 1 / row.refill_rate))
            pending[job_id].claimed_by = marker
            reservations[job_id] = marker
            row.tokens -= count
            balance -= count
        db.commit()
        return reservations

    def _take(self, request: RequestBudget) -> Optional[Budget]:
        with self.sessions() as db:
            # One round trip to validate ownership and read the locked balance.
            match = (
                db.query(RateLimitState, Execution.rate_limit_changed_at)
                .select_from(Execution)
                .join(Job, Job.execution_id == Execution.execution_id)
                .join(
                    RateLimitState,
                    RateLimitState.pipeline_name
                    == Execution.pipeline_name + ":" + Execution.execution_id + RECORDS_SUFFIX,
                )
                .filter(
                    Execution.execution_id == request.execution_id,
                    Execution.state.in_([ExecutionState.RUNNING, ExecutionState.PAUSED]),
                    Job.job_id == request.job_id,
                    Job.state == JobState.RUNNING,
                    Job.claimed_by == request.claim,
                )
                .with_for_update(of=[RateLimitState, Job])
                .first()
            )
            if match is None:
                return None
            row, changed = match
            rate = row.refill_rate
            revision = version(changed)
            if rate <= 0:
                return Budget(count=request.want, rate=0, revision=revision, remaining=0)
            # Bound a turn to a fraction of a second even for a large atomic batch.
            accrued = _refill(db, row)
            count = min(request.want, max(1, math.ceil(rate / 4)), math.floor(accrued.tokens))
            result = Budget(count=count, rate=rate, revision=revision, remaining=row.tokens - count)
            # A clock set back is saved with nothing taken too, or the bucket gives nothing
            # until the time has caught up.
            if count or accrued.stepped_back:
                row.tokens -= count
                db.commit()
            return result

    async def refill(self, request: RequestBudget) -> Budget:
        queue = self.queues.setdefault(request.execution_id, _RefillQueue())
        async with queue.turn() as depth:
            key = request.execution_id
            hint = self.hints.pop(key, None)
            delay = hint.delay(request.want, depth) if hint else 0.0
            if 0 < delay <= 0.25:
                # Queue in arrival order without holding a database connection.
                await asyncio.sleep(delay)
            result = await asyncio.to_thread(self._take, request)
            if result is not None and not result.count:
                # A cold manager or competing replica may have changed the balance.
                retry = result.delay(request.want, depth)
                if 0 < retry <= 0.5 - min(delay, 0.25):
                    await asyncio.sleep(retry)
                    result = await asyncio.to_thread(self._take, request)
            if result is None:
                raise HTTPException(409, "Record budget no longer available for this claim")
            self.hints[key] = result
            if len(self.hints) > 1024:
                self.hints.popitem(last=False)
            return result


router = APIRouter(route_class=DBRoute)


def _session() -> Session:
    from reflowfy.reflow_manager.database import SessionLocal

    return SessionLocal()


scheduler = RateScheduler(_session)


@router.post(BUDGET_PATH, include_in_schema=False)
async def record_budget(request: RequestBudget) -> Budget:
    return await scheduler.refill(request)
