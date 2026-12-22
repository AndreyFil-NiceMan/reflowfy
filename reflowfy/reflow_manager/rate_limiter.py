"""Rate limiter using token bucket algorithm for ReflowManager."""

import time
from datetime import datetime
from typing import Any, Dict, Optional, Sequence
from sqlalchemy import delete, exists
from sqlalchemy.orm import Session
from reflowfy.core.exceptions import pipeline_step
from reflowfy.store.models import Execution, Job, RateLimitState
from reflowfy.store.states import ExecutionState, JobState
from reflowfy.observability.logging import get_logger
from reflowfy.store.token_bucket import accrue, database_now, record_bucket_key, utc_now

logger = get_logger(__name__)

SECONDS_PER_MINUTE = 60.0


def execution_bucket_key(pipeline_name: str, execution_id: str) -> str:
    """The token bucket of one execution.

    Per execution, not per pipeline: two executions of one pipeline running at once
    each get their own rate instead of overwriting each other's refill rate.
    """
    return f"{pipeline_name}:{execution_id}"


class RateLimiter:
    """
    Token bucket rate limiter with database-backed state.

    One bucket per key — the drive loop uses one per execution
    (:func:`execution_bucket_key`) — with persistent state that survives restarts
    and works across multiple instances.

    All rate limits in the public API are expressed in **jobs per minute**;
    they are converted to tokens per second for the bucket, which is what
    `rate_limit_state.refill_rate` stores. No rate limit (None) means unlimited:
    no token is taken and no bucket row is written.
    """

    def __init__(self, db_session: Session, default_rate: Optional[float] = None):
        """
        Initialize rate limiter.

        Args:
            db_session: SQLAlchemy database session
            default_rate: Rate (jobs per minute) for a call that passes none; None
                (the default) leaves such calls unlimited.
        """
        self.db = db_session
        self.default_rate = default_rate

    def _now(self) -> datetime:
        """The clock every bucket is kept by: the database's, shared by all hosts."""
        return database_now(self.db) or utc_now()

    def delete_bucket(self, key: str) -> int:
        """Remove a bucket (its execution ended). Returns the rows deleted (0 or 1)."""
        deleted = (
            self.db.query(RateLimitState)
            .filter(RateLimitState.pipeline_name == key)
            .delete(synchronize_session=False)
        )
        self.db.commit()
        return deleted

    def delete_buckets_if_ended(self, execution_id: str, keys: Sequence[str]) -> int:
        """Delete these buckets only while the execution is in a terminal state.

        One statement, so a /retry-failed that reopens the execution (and whose new loop
        recreates them) cannot fall between the check and the delete.
        """
        ended = exists().where(
            Execution.execution_id == execution_id,
            Execution.state.in_(ExecutionState.TERMINAL),
        )
        result: Any = self.db.execute(
            delete(RateLimitState)
            .where(RateLimitState.pipeline_name.in_(list(keys)), ended)
            .execution_options(synchronize_session=False)
        )
        self.db.commit()
        return int(result.rowcount or 0)

    def ensure_bucket(self, key: str, rate_per_minute: float) -> None:
        """Create the bucket ``key`` at this rate if it is missing, else set its rate.

        The record bucket (records per minute) is made here, by the drive loop, before
        any job of the run is dispatched: workers only take from it, so a bucket they
        find missing means the run ended.
        """
        self.set_bucket_rate(key, rate_per_minute)

    def set_bucket_rate(self, key: str, rate_per_minute: float, commit: bool = True) -> None:
        """Set the bucket ``key`` to this rate, creating it if missing (0: no limit now).

        A rate changed mid-run (``PATCH /executions/{id}/rate-limit``): the tokens it
        accrued at the old rate are kept, capped at the new burst; takers follow the new
        rate at once. A record bucket set to 0 grants whatever is asked, and stays so a
        limit can be put back.
        """
        refill_rate = self._tokens_per_second(rate_per_minute)
        state = (
            self.db.query(RateLimitState)
            .filter(RateLimitState.pipeline_name == key)
            .with_for_update()
            .first()
        )
        now = self._now()
        if state is None:
            self.db.add(
                RateLimitState(
                    pipeline_name=key,
                    tokens=1.0,  # no initial burst
                    max_tokens=max(1.0, refill_rate),
                    refill_rate=refill_rate,
                    last_update=now,
                )
            )
        else:
            held = accrue(state, now).tokens
            state.refill_rate = refill_rate
            state.max_tokens = max(1.0, refill_rate)
            state.tokens = min(held, state.max_tokens)
            state.last_update = now
        if commit:
            self.db.commit()

    def _tokens_per_second(self, rate_per_minute: float) -> float:
        """Convert a jobs-per-minute rate limit into the bucket's tokens/second."""
        return rate_per_minute / SECONDS_PER_MINUTE

    def _get_or_create_state(self, pipeline_name: str, rate_limit: float) -> RateLimitState:
        """
        Get or create rate limit state for a pipeline.

        An existing bucket keeps its rate: a rate changes only through
        :meth:`set_bucket_rate` (the drive loop when it starts, a mid-run change), so a
        send still holding the old rate cannot undo a ``PATCH …/rate-limit``.

        Args:
            pipeline_name: Pipeline name
            rate_limit: Rate limit in jobs per minute
        """
        refill_rate = self._tokens_per_second(rate_limit)
        state = (
            self.db.query(RateLimitState)
            .filter(RateLimitState.pipeline_name == pipeline_name)
            .first()
        )

        if not state:
            # Start with 1 token for strict rate limiting from the beginning
            # (not full bucket which would allow initial burst)
            state = RateLimitState(
                pipeline_name=pipeline_name,
                tokens=1.0,  # Start with minimal tokens - no burst allowed
                max_tokens=max(1.0, refill_rate),
                refill_rate=refill_rate,
                last_update=self._now(),
            )
            self.db.add(state)
            self.db.commit()
            self.db.refresh(state)

        return state

    def _get_state_with_lock(
        self,
        pipeline_name: str,
        rate_limit: float,
    ) -> RateLimitState:
        """
        Get rate limit state with row-level lock for atomic updates.

        Uses SELECT FOR UPDATE to prevent race conditions when multiple
        RM pods try to consume tokens simultaneously.

        Args:
            pipeline_name: Pipeline name
            rate_limit: The rate limit to use (jobs per minute)

        Returns:
            Locked RateLimitState object
        """
        # First ensure the state exists (without lock)
        self._get_or_create_state(pipeline_name, rate_limit)

        # Now get it with a lock for atomic update
        locked_state = (
            self.db.query(RateLimitState)
            .filter(RateLimitState.pipeline_name == pipeline_name)
            .with_for_update()
            .first()
        )
        if locked_state is None:  # created just above; only a concurrent delete gets here
            raise RuntimeError(f"rate limit state for {pipeline_name!r} vanished")

        return locked_state

    def consume_tokens(
        self,
        pipeline_name: str,
        count: int = 1,
        rate_limit: Optional[float] = None,
    ) -> bool:
        """
        Consume tokens for rate limiting.

        Uses row-level locking to prevent race conditions when multiple
        RM pods try to consume tokens concurrently.

        Args:
            pipeline_name: Pipeline name
            count: Number of tokens to consume
            rate_limit: Optional override rate limit (jobs per minute)

        Returns:
            True if tokens were consumed, False if not enough tokens
        """
        effective_rate = rate_limit if rate_limit is not None else self.default_rate
        if effective_rate is None:
            return True  # unlimited

        # Get state with row-level lock to prevent concurrent consumption
        state = self._get_state_with_lock(pipeline_name, effective_rate)

        # Calculate how many tokens should have been added
        new_tokens, now, stepped_back = accrue(state, self._now())

        if new_tokens >= count:
            # Only update state when we actually consume a token
            state.tokens = new_tokens - count
            state.last_update = now
            self.db.commit()
            return True

        if stepped_back:
            state.last_update = now
            self.db.commit()
            return False

        # Release the lock without changes
        self.db.rollback()
        return False

    def acquire_token(
        self,
        pipeline_name: str,
        rate_limit: Optional[float] = None,
        max_wait: float = 300.0,
    ) -> bool:
        """
        Atomically acquire a token, waiting if necessary.

        This method will wait until a token becomes available or max_wait expires.
        With proper rate limiting, it will block for 60/rate_limit seconds between tokens.

        Args:
            pipeline_name: Pipeline name
            rate_limit: Optional override rate limit (jobs per minute)
            max_wait: Maximum time to wait for a token (seconds). Default 300s,
                which covers the slowest useful rate of 1 job/minute.

        Returns:
            True if token was acquired, False if timed out
        """
        start_time = time.time()
        effective_rate = rate_limit if rate_limit is not None else self.default_rate
        if effective_rate is None:
            return True  # unlimited

        # Calculate how long to wait between tokens
        wait_per_token = 1.0 / self._tokens_per_second(effective_rate)

        while True:
            # Try to consume a token
            if self.consume_tokens(pipeline_name, 1, effective_rate):
                return True

            # Check if we've exceeded max wait time
            elapsed = time.time() - start_time
            if elapsed >= max_wait:
                return False

            # Wait for approximately one token's worth of time before retrying
            # This ensures we're respecting the rate limit
            remaining_wait = max_wait - elapsed
            # At most a second: a rate changed mid-run is the bucket's at once.
            sleep_time = min(wait_per_token, remaining_wait, 1.0)
            time.sleep(sleep_time)


# ----- which rate an execution runs at ----------------------------------------------


def _rate_value(value: Any, where: str, unit: str = "jobs") -> Optional[float]:
    """A rate limit (per minute) as a float; None (or 0, as before) means unlimited."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{where} must be a number of {unit} per minute or None, got {value!r}")
    if value < 0:
        raise ValueError(f"{where} must be positive ({unit} per minute), got {value}")
    return float(value) if value else None


def _resolve(
    pipeline: Any,
    runtime_params: Dict[str, Any],
    override: Optional[float],
    persisted: Optional[float],
    *,
    attribute: str,
    unit: str,
) -> Optional[float]:
    """The shared precedence of :func:`resolve_rate_limit` and :func:`resolve_record_rate_limit`.

    The hook is ``define_<attribute>``.
    """
    if override is not None:
        return _rate_value(override, f"The /run {attribute}", unit)
    if persisted is not None:
        return _rate_value(persisted, f"The execution's {attribute}", unit)
    name = getattr(pipeline, "name", "?")
    value: Any = None
    hook = f"define_{attribute}"
    define = getattr(pipeline, hook, None)
    if callable(define):
        with pipeline_step(hook, name):
            value = define(runtime_params)
    if value is None:
        value = getattr(pipeline, attribute, None)
    label = "rate limit" if attribute == "rate_limit" else "record rate limit"
    return _rate_value(value, f"The {label} of pipeline '{name}'", unit)


def resolve_rate_limit(
    pipeline: Any,
    runtime_params: Dict[str, Any],
    override: Optional[float] = None,
    persisted: Optional[float] = None,
) -> Optional[float]:
    """The rate (jobs/min) an execution runs at; None = unlimited.

    Precedence: the ``/run`` override > the rate persisted on the execution (what an
    earlier run of it resolved, reused on resume) > ``pipeline.define_rate_limit(params)``
    > the ``rate_limit`` attribute. ``define_rate_limit`` returning None falls through to
    the attribute. There is no global default: nothing set means unlimited.
    """
    return _resolve(
        pipeline, runtime_params, override, persisted, attribute="rate_limit", unit="jobs"
    )


def resolve_record_rate_limit(
    pipeline: Any,
    runtime_params: Dict[str, Any],
    persisted: Optional[float] = None,
) -> Optional[float]:
    """The records per minute an execution's workers send at; None = no record limit.

    Same precedence as :func:`resolve_rate_limit`. A ``/run`` ``record_rate_limit`` is
    saved on the execution when it is created, so it arrives here as ``persisted``.
    """
    return _resolve(
        pipeline,
        runtime_params,
        None,
        persisted,
        attribute="record_rate_limit",
        unit="records",
    )


# ----- changing a running execution's rates -------------------------------------------

RATE_FIELDS = ("rate_limit", "record_rate_limit")


class RateChangeRefused(Exception):
    """The execution has ended (or does not exist): its rates can no longer change."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


def change_rate_limits(
    db: Session, execution_id: str, changes: Dict[str, Optional[float]]
) -> Dict[str, Any]:
    """Change a running (or paused, or still planning) execution's rates.

    ``changes`` holds ``rate_limit`` (jobs/min) and/or ``record_rate_limit`` (records/min);
    0 or None lifts that limit. Saved on the execution (0 for a lifted one, so a resume
    does not fall back to the pipeline's rate) with ``rate_limit_changed_at``, and the
    buckets follow in the same transaction: the drive loop reads the job rate about once a
    second, and every job a worker sends from then on — those already queued in Kafka
    included — takes from the record bucket at the new rate. The execution row is locked,
    so the run cannot end (and its buckets be deleted) in between.
    """
    execution = (
        db.query(Execution).filter(Execution.execution_id == execution_id).with_for_update().first()
    )
    if execution is None:
        db.rollback()
        raise RateChangeRefused(f"Execution '{execution_id}' not found", 404)
    if execution.state in ExecutionState.TERMINAL:
        db.rollback()
        raise RateChangeRefused(f"Execution '{execution_id}' has already finished", 409)
    old = {"rate_limit": execution.rate_limit, "record_rate_limit": execution.record_rate_limit}
    new = dict(old)
    for field, value in changes.items():
        new[field] = float(value or 0)
    execution.rate_limit = new["rate_limit"]
    execution.record_rate_limit = new["record_rate_limit"]
    execution.rate_limit_changed_at = utc_now()
    name = execution.pipeline_name
    limiter = RateLimiter(db)
    if "rate_limit" in changes:
        job_key = execution_bucket_key(name, execution_id)
        if new["rate_limit"]:
            limiter.set_bucket_rate(job_key, float(new["rate_limit"]), commit=False)
        else:
            db.query(RateLimitState).filter(RateLimitState.pipeline_name == job_key).delete(
                synchronize_session=False
            )
    if "record_rate_limit" in changes:
        record_key = record_bucket_key(name, execution_id)
        exists_now = (
            db.query(RateLimitState.pipeline_name)
            .filter(RateLimitState.pipeline_name == record_key)
            .first()
            is not None
        )
        # Lifted: kept at 0 (grants anything), since a running job reads a missing bucket
        # as the run having ended. Nothing to keep when there was never a limit.
        if new["record_rate_limit"] or exists_now:
            limiter.set_bucket_rate(record_key, float(new["record_rate_limit"] or 0), commit=False)
        # Wake rate parks on an increase or lift. Never bypass job_retry backoff.
        if old["record_rate_limit"] and (
            not new["record_rate_limit"]
            or float(new["record_rate_limit"]) > float(old["record_rate_limit"])
        ):
            db.query(Job).filter(
                Job.execution_id == execution_id,
                Job.state == JobState.PENDING,
                Job.parked_sent.isnot(None),
                Job.stats["parked"].as_boolean().is_(True),
                Job.next_attempt_at.isnot(None),
            ).update({"next_attempt_at": None}, synchronize_session=False)
    db.commit()
    for field in sorted(changes):
        logger.info(
            "Changed %s from %s to %s (per minute; none = unlimited)",
            field,
            old[field] or "none",
            new[field] or "none",
            extra={
                "event": "rate_limit_changed",
                "execution_id": execution_id,
                "pipeline_name": name,
                "rate_field": field,
                "old_rate": old[field] or None,
                "new_rate": new[field] or None,
            },
        )
    return {
        "execution_id": execution_id,
        "pipeline_name": name,
        "state": execution.state,
        "changed": sorted(changes),
        "old": old,
        "new": {k: v or None for k, v in new.items()},
    }
