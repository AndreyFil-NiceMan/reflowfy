"""Phase 2 of an execution: the dispatch loop (``PipelineRunner``'s base class).

Keeps up to ``MAX_IN_FLIGHT_JOBS`` jobs in flight, one loop per execution by a lease on
the execution row (``DRIVER_LEASE_SECONDS``), sweeps job leases, and settles the
execution once no job is left unfinished. See CLAUDE.md "Dispatch loop, leases and
redelivery". Planning is ``pipeline_runner``; resuming after a crash, ``recovery``.
"""

import asyncio
import logging
import math
import os
import socket
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Tuple

from reflowfy.execution.record_rate import LEASE_MAX, SINGLE_SLOT_RPM
from reflowfy.observability import metrics
from reflowfy.observability.context import bind_log_context
from reflowfy.reflow_manager.dispatcher import BaseDispatcher, DispatchUnavailable
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.local_dispatcher import LocalDispatcher
from reflowfy.reflow_manager.rate_scheduler import RateScheduler
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.lease_keeper import LeaseKeeper, renew_every
from reflowfy.store.db_clock import database_now
from reflowfy.store.db_errors import PERMANENT_DB_ERRORS, TRANSIENT_DB_ERRORS, next_backoff
from reflowfy.store.models import Job, RateLimitState
from reflowfy.reflow_manager.rate_limiter import execution_bucket_key
from reflowfy.store.leases import JobLeases
from reflowfy.store.token_bucket import (
    RECORDS_SUFFIX,
    accrue,
    bucket_now,
    record_bucket_key,
)
from reflowfy.store.states import JobState, ExecutionState

logger = logging.getLogger(__name__)

CHECKPOINT_POLL_INTERVAL = 2.0  # seconds between drive-loop polls when nothing can be sent

# Phase 2 is a continuous loop, not a batch barrier: it keeps up to this many jobs
# in flight (dispatched or running) and tops the window up as jobs finish. This is
# the throughput lever the batch size used to be — enough queued work for KEDA to
# see lag and scale, bounded so a stalled worker pool can't absorb the whole plan.
MAX_IN_FLIGHT_JOBS = int(os.getenv("MAX_IN_FLIGHT_JOBS", "1000"))

# An execution with a record rate limit keeps far fewer: its jobs wait for tokens inside
# the worker, and a worker runs one job at a time, so a full window of them held every
# worker of the pool asleep while other executions' jobs queued behind them on the shared
# topic. It keeps about RECORD_RATE_BACKLOG_SECONDS of its rate in flight, counted in its
# jobs' size (the tokens its finished jobs took, read every RECORD_RATE_SIZE_SECONDS), so a
# message of another execution waits at most about that long behind its jobs while the
# limited run still gets its whole rate (the backlog outlasts the loop's 2 s poll). Never
# fewer than RECORD_RATE_JOBS_IN_FLIGHT per 6000 records/min (one job's pacer leases up
# to LEASE_MAX tokens a second): one sending and one queued behind it.
RECORD_RATE_BACKLOG_SECONDS = float(os.getenv("RECORD_RATE_BACKLOG_SECONDS", "5"))
RECORD_RATE_JOBS_IN_FLIGHT = int(os.getenv("RECORD_RATE_JOBS_IN_FLIGHT", "2"))
RECORD_RATE_SIZE_SECONDS = 30.0

# Job leases (store/leases.py). A job a worker claimed (running) with no heartbeat
# for the running lease lost its worker and goes back to pending, or fails after
# max_attempts claims; one dispatched but never claimed is sent again. The
# worker-side claim makes the duplicate message harmless.
JOB_LEASES = JobLeases.from_env()

JOB_RUNNING_LEASE_SECONDS = JOB_LEASES.running_lease_seconds

JOB_DISPATCH_LEASE_SECONDS = JOB_LEASES.dispatch_lease_seconds

JOB_MAX_ATTEMPTS = JOB_LEASES.max_attempts

# Seconds between lease sweeps. A stack with short leases (the distributed chaos tests)
# sweeps every few seconds; with the default 60 a lost job waited up to a minute more.
LEASE_CHECK_INTERVAL = float(os.getenv("JOB_LEASE_SWEEP_SECONDS", "60"))

# The dispatcher hands control back to the drive loop this often, so lease sweeps
# and the in-flight cap are re-evaluated even at very low rate limits.
DISPATCH_CHUNK_SECONDS = 30.0

DISPATCH_FETCH_LIMIT = 500  # job payloads loaded per drive-loop iteration

# Jobs sent are marked dispatched in groups, in one commit: once this many were sent, at
# the first send after DISPATCH_MARK_SECONDS, and always before the send call returns. So
# with slow sends (a low rate limit) a sent job can stay pending until the next send or
# the end of the call. If the manager dies in between it is sent again, which the
# worker's claim makes harmless (as for any redelivery).
DISPATCH_MARK_JOBS = 100
DISPATCH_MARK_SECONDS = 1.0

STALL_WARN_SECONDS = 600.0  # warn when jobs are in flight but none finished this long

# One dispatch loop per execution, by a lease on the execution row: the owner
# heartbeats about once a second; another loop (a restarted manager, a second pod,
# a resume racing a pausing loop) stands by and takes over once the heartbeat is
# older than this. Must exceed the longest gap between heartbeats — a rate-limit
# token wait (TOKEN_WAIT_SECONDS) plus one chunk. An in-process job (local mode) can take
# far longer, so there a thread renews the lease too (lease_keeper.LeaseKeeper).
DRIVER_LEASE_SECONDS = float(os.getenv("DRIVER_LEASE_SECONDS", "60"))

DRIVER_RETRY_SECONDS = 15.0


#: Set while the service stops (``start.stop_runs``). Every loop stops sending, as for a
#: pause, and leaves its execution ``running`` with its lease released, for the next
#: manager to take over. Left to the interpreter's exit, a loop kept going and the next
#: local job failed ("cannot schedule new futures after shutdown"), recorded as a failure.
STOPPING = threading.Event()


async def _wait_unless_stopping(seconds: float) -> bool:
    """Wait ``seconds`` (between lease claims, or backing off a database or Kafka
    outage); True as soon as the manager stops.

    It waits on ``STOPPING`` itself (in a thread, the loop stays free), so a stop that
    lands during the wait ends it at once instead of holding ``stop_runs`` for it.
    """
    return await asyncio.to_thread(STOPPING.wait, seconds)


def _hand_over() -> None:
    """End a loop of a stopping manager: the execution stays ``running``, its lease is
    released by ``_drive_execution``, and the next manager's recovery takes it over."""
    logger.info(
        "The manager is stopping; this dispatch loop hands its run over",
        extra={"event": "dispatch_handed_over"},
    )


def in_flight_cap(
    record_rate_limit: Optional[float], records_per_job: Optional[float] = None
) -> int:
    """The jobs an execution may have dispatched or running at once.

    ``MAX_IN_FLIGHT_JOBS``, or for a record rate limit (records/min; None or 0: none)
    ``RECORD_RATE_BACKLOG_SECONDS`` of the rate in jobs of ``records_per_job`` (None:
    not known yet), at least ``RECORD_RATE_JOBS_IN_FLIGHT`` per 6000 records/min, never
    more than ``MAX_IN_FLIGHT_JOBS``.
    """
    if not record_rate_limit or record_rate_limit <= 0:
        return MAX_IN_FLIGHT_JOBS
    if record_rate_limit <= SINGLE_SLOT_RPM:
        # A token takes at least five seconds. The scheduler has time to dispatch
        # the next job between tokens without tying up a second worker.
        return 1
    cap = RECORD_RATE_JOBS_IN_FLIGHT * max(1, math.ceil(record_rate_limit / (LEASE_MAX * 60)))
    if records_per_job:
        backlog = record_rate_limit / 60 * RECORD_RATE_BACKLOG_SECONDS
        cap = max(cap, math.ceil(backlog / records_per_job))
    return max(1, min(MAX_IN_FLIGHT_JOBS, cap))


def _finished_count(completed: int, failed: int, deduplicated: int) -> int:
    """Jobs in a terminal state. Deduplicated jobs are a success outcome."""
    return completed + failed + deduplicated


def _run_async(coro: Any) -> Any:
    """Run async code in sync context, handling nested event loops."""
    try:
        asyncio.get_running_loop()
        running = True
    except RuntimeError:
        running = False
    if not running:
        # No running loop — safe to call asyncio.run directly. Outside the except
        # block: inside it, every error the coroutine raised carried "no running event
        # loop" as its context, at the top of each stored job traceback.
        return asyncio.run(coro)
    else:
        # A loop is already running (e.g. Jupyter, pytest-asyncio).
        # Use nest_asyncio if available for clean re-entry; otherwise
        # fall back to a separate thread to avoid deadlocks.
        try:
            import nest_asyncio

            nest_asyncio.apply()  # pyright: ignore[reportUnknownMemberType]  # no stubs
        except (ImportError, ValueError):
            # ValueError: nest_asyncio can't patch uvloop, which uvicorn runs — the
            # case for the synchronous DLQ "dispatch now" endpoint. Use the thread.
            pass
        else:
            return asyncio.get_event_loop().run_until_complete(coro)
        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor() as pool:
            return pool.submit(asyncio.run, coro).result()


def _with_total_batches(payload: Dict[str, Any], total_batches: int) -> Dict[str, Any]:
    """The job message with its plan's batch count in ``metadata.total_batches``.

    Added at send time: the count is only known once the plan is saved, and writing it
    into every saved job afterwards rewrote each job's payload (the whole plan) once more.
    """
    metadata = payload.get("metadata")
    if not isinstance(metadata, dict) or not total_batches:
        return payload
    return {**payload, "metadata": {**metadata, "total_batches": total_batches}}


class DriveLoop:
    """The dispatch loop of an execution, and what it reads and settles."""

    def __init__(
        self,
        execution_manager: ExecutionManager,
        job_manager: JobManager,
        dispatcher: BaseDispatcher,
    ):
        """
        Initialize pipeline runner.

        Args:
            execution_manager: ExecutionManager instance
            job_manager: JobManager instance (includes checkpoint functionality)
            dispatcher: BaseDispatcher instance
        """
        self.execution_manager = execution_manager
        self.job_manager = job_manager
        self.dispatcher = dispatcher
        # Batches per execution: fixed once its plan is saved, so read once.
        self._total_batches: Dict[str, int] = {}

    @bind_log_context("execution_id", "pipeline_name")
    def drive_claimed(
        self, execution_id: str, pipeline_name: str, rate: Optional[float], driver_id: str
    ) -> Optional[Tuple[int, int, int]]:
        """Run a recovered plan with the lease already won by the supervisor."""
        return self._drive_execution(execution_id, pipeline_name, rate, driver_id=driver_id)

    @bind_log_context("execution_id", "pipeline_name")
    def _drive_execution(
        self,
        execution_id: str,
        pipeline_name: str,
        effective_rate_limit: Optional[float],
        driver_id: Optional[str] = None,
    ) -> Optional[Tuple[int, int, int]]:
        """Phase 2: dispatch jobs until every one has finished, then set the final state.

        Only one loop may drive an execution — a second one would double the dispatch
        rate. Ownership is a lease on the execution row (see DRIVER_LEASE_SECONDS).

        Returns:
            Final (dispatched, completed, failed) counts, or None when the manager
            stopped and the loop handed the run over (it has not ended).
        """
        driver_id = driver_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        try:
            # Whatever the caller read is done with: waiting for the lease can take as long
            # as the run, and must not hold a pooled connection.
            self._rollback()
            result: Optional[Tuple[int, int, int]] = _run_async(
                self._drive_async(execution_id, pipeline_name, effective_rate_limit, driver_id)
            )
            return result
        finally:
            self._rollback()  # an error may have left the session broken
            try:
                self.execution_manager.release_driver(execution_id, driver_id)
            except Exception:
                logger.warning(
                    "Could not release dispatch lease",
                    exc_info=True,
                    extra={"event": "driver_release_error"},
                )

    def _rollback(self) -> None:
        """End the session's transaction, giving its pooled connection back. After an error
        too: the connection may be gone, and the next query then takes a new one."""
        try:
            self.job_manager.db.rollback()
        except Exception:
            logger.debug("Rollback failed", exc_info=True, extra={"event": "rollback_error"})

    def _release_connection(self) -> None:
        """Give the pooled connection back before something slow. A SELECT opens a
        transaction that holds it until the next commit: ten slow sources took all ten
        connections, and every other run and request waited for one."""
        db = self.job_manager.db
        if db.in_transaction():
            db.commit()

    @bind_log_context("execution_id")
    async def _wait_for_driver_lease(self, execution_id: str, driver_id: str) -> bool:
        """Claim the dispatch lease, standing by while a live loop holds it.

        Returns False if the execution stops running while waiting, or this manager
        stops (``STOPPING``): the live holder keeps the run.
        """
        announced = False
        while True:
            try:
                if self.execution_manager.claim_driver(
                    execution_id, driver_id, DRIVER_LEASE_SECONDS, (ExecutionState.RUNNING,)
                ):
                    return True
                if self._execution_state(execution_id) != ExecutionState.RUNNING:
                    return False
            except TRANSIENT_DB_ERRORS:
                logger.warning(
                    "Database error claiming the dispatch lease; retrying",
                    exc_info=True,
                    extra={"event": "driver_claim_db_error"},
                )
            self._rollback()  # hold no connection while standing by
            if not announced:
                logger.info(
                    "Execution is being dispatched by another loop; standing by to "
                    "take over if it stops",
                    extra={"event": "driver_standby"},
                )
                announced = True
            if await _wait_unless_stopping(DRIVER_RETRY_SECONDS):
                return False

    @bind_log_context("execution_id", "pipeline_name")
    async def _drive_async(
        self,
        execution_id: str,
        pipeline_name: str,
        effective_rate_limit: Optional[float],
        driver_id: str,
    ) -> Optional[Tuple[int, int, int]]:
        """The drive loop. One event loop for the whole execution, so the Kafka
        producer is created once and closed at the end. None: handed over.

        The lease wait and the rate buckets are inside the retry too: a database error
        there is as transient as one in a pass."""
        # Execution-scoped key: concurrent executions of one pipeline don't share a bucket.
        rate_limit_key = execution_bucket_key(pipeline_name, execution_id)
        # Local mode runs each job inside this loop, for as long as the job takes.
        keeper = (
            LeaseKeeper(
                self.execution_manager.db.get_bind(),
                execution_id,
                driver_id,
                renew_every(DRIVER_LEASE_SECONDS),
            )
            if isinstance(self.dispatcher, LocalDispatcher)
            else None
        )
        ready = False
        started = time.time()
        # Loop bookkeeping carried between steps.
        track: Dict[str, float] = {
            "finished": -1.0,
            "progress_at": started,
            "warned_at": started,
            "lease_checked_at": 0.0,
            "parked_sent": 0.0,
        }
        db_backoff = 0.0
        try:
            while True:
                if STOPPING.is_set():
                    _hand_over()
                    return None
                try:
                    if not ready:
                        if not await self._wait_for_driver_lease(execution_id, driver_id):
                            if STOPPING.is_set():
                                _hand_over()
                                return None
                            logger.info(
                                "Execution is no longer running; not dispatching",
                                extra={"event": "dispatch_skipped"},
                            )
                            return self._sync_counts_from_db(execution_id)
                        if keeper is not None:
                            keeper.start()
                            self._requeue_orphans(execution_id)
                        effective_rate_limit = self._start_buckets(
                            execution_id, pipeline_name, effective_rate_limit
                        )
                        ready = True
                    result = await self._drive_step(
                        execution_id,
                        pipeline_name,
                        effective_rate_limit,
                        rate_limit_key,
                        driver_id,
                        track,
                    )
                except PERMANENT_DB_ERRORS:
                    raise  # ends the run, with the reason
                except TRANSIENT_DB_ERRORS:
                    # Postgres went away (restart, failover, idled namespace), or had no
                    # connection free for the whole pool timeout. The jobs and
                    # their states are safe in the database; keep retrying instead of
                    # ending the loop, which left the execution stuck until a manager restart.
                    db_backoff = next_backoff(db_backoff)
                    logger.warning(
                        "Database error in dispatch loop; retrying in %.0fs",
                        db_backoff,
                        exc_info=True,
                        extra={"event": "dispatch_db_error", "retry_in_s": db_backoff},
                    )
                    self._rollback()
                    if await _wait_unless_stopping(db_backoff):
                        _hand_over()
                        return None
                    continue
                except DispatchUnavailable as e:
                    # Kafka down: the jobs wait in Postgres, as for a database error. Ending
                    # the loop failed the run with every job still pending, for good.
                    # Within half the lease, so no other manager takes the run over meanwhile.
                    cap = max(min(30.0, DRIVER_LEASE_SECONDS / 2), 1.0)
                    db_backoff = next_backoff(db_backoff, cap)
                    logger.warning(
                        "%s; dispatch retrying in %.0fs",
                        e,
                        db_backoff,
                        extra={"event": "dispatch_queue_unavailable", "retry_in_s": db_backoff},
                    )
                    try:
                        self.job_manager.db.commit()  # don't hold a connection while waiting
                    except Exception:
                        pass  # the next pass's query reconnects, or retries as a DB error
                    if await _wait_unless_stopping(db_backoff):
                        _hand_over()
                        return None
                    continue
                db_backoff = 0.0
                if result is not None:
                    return result
        finally:
            if keeper is not None:
                keeper.stop()
            self._rollback()
            try:
                await self.dispatcher.close()
            except Exception:
                logger.warning(
                    "Could not close dispatcher",
                    exc_info=True,
                    extra={"event": "dispatcher_close_error"},
                )
            self._drop_rate_bucket(execution_id, rate_limit_key)

    def _requeue_orphans(self, execution_id: str) -> None:
        """Local mode: put back the jobs a previous loop had started.

        Jobs run inside the loop that drives them, so once this loop holds the lease, one
        still dispatched or running belongs to a loop that is gone (a restart). Done by
        ``resume_execution`` before it had the lease, it took the job away from the loop of
        a quick /pause and /resume that was still running it: that loop marked the job
        dispatched when it returned, nothing ran it again until the dispatch lease (an
        hour) expired, and then its records were sent twice.
        """
        orphaned = self.job_manager.requeue_in_flight(execution_id)
        if orphaned:
            logger.warning(
                "Local mode: requeued %d orphaned jobs",
                orphaned,
                extra={"event": "orphaned_jobs_requeued", "jobs_requeued": orphaned},
            )

    def _rate_now(self, execution_id: str, planned: Optional[float]) -> Optional[float]:
        """The job rate to dispatch at: the planned one, until a ``PATCH …/rate-limit``
        changes it (then the execution's, read again about once a second)."""
        changed, rate = self.execution_manager.changed_rate_limit(execution_id)
        return rate if changed else (planned or None)

    def _within_cap(self, execution_id: str, jobs: List[Job], free_slots: int) -> List[Job]:
        """Under a record limit, a parked job (pending between its slices) still counts
        against the cap: it is sent again whenever it is due, and a job not started yet
        only takes a slot neither it nor a job in flight holds. Else every job of the run
        would be fetched, transformed and parked in turn, its records all saved in the
        database while it waited for tokens."""
        parked = self.job_manager.count_parked(execution_id)
        fresh = max(0, free_slots - parked)
        kept: List[Job] = []
        for job in jobs:
            if job.parked_sent is not None:
                kept.append(job)
            elif fresh > 0:
                kept.append(job)
                fresh -= 1
        return kept

    def _parked_progressed(self, execution_id: str, track: Dict[str, float], now: float) -> bool:
        """Whether the execution's parked jobs sent records since the last look.

        A job parked by its record rate limit finishes nothing while it moves on slice
        by slice (a long one for hours), which is not the stall the warning is about.
        Asked only when the warning is due, so a run that never parks pays nothing.
        """
        sent = float(self.job_manager.parked_progress(execution_id))
        if sent == track.get("parked_sent", 0.0):
            return False
        track["parked_sent"], track["progress_at"] = sent, now
        return True

    def _in_flight_cap(
        self, execution_id: str, track: Dict[str, float], record_rate: Optional[float]
    ) -> int:
        """:func:`in_flight_cap` at the execution's record rate now (a PATCH may change it)
        and the size of its finished jobs; logged when it is first applied and whenever it
        changes, so a run held below its rate by the cap says so."""
        track["record_rate"] = record_rate or 0.0
        if not record_rate:
            cap = in_flight_cap(None)
            if cap != track.get("in_flight_cap", float(MAX_IN_FLIGHT_JOBS)):
                logger.info(
                    "No record rate limit now: up to %d jobs in flight again",
                    cap,
                    extra={"event": "record_rate_in_flight_uncapped", "in_flight_cap": cap},
                )
            track["in_flight_cap"] = float(cap)
            return cap
        now = time.time()
        # Avoid aggregating every job's JSON stats on every idle poll. Sample again
        # at the first completion, and periodically for parked or retried jobs.
        first_completion = not track.get("records_per_job") and track.get("finished") != track.get(
            "sized_finished"
        )
        if record_rate > SINGLE_SLOT_RPM and (
            "sized_at" not in track
            or first_completion
            or now - track["sized_at"] >= RECORD_RATE_SIZE_SECONDS
        ):
            track["sized_finished"] = track.get("finished", 0.0)
            totals = self.job_manager.record_rate_totals(execution_id)
            track["records_per_job"] = totals["records"] / totals["jobs_limited"] if totals else 0.0
            track["sized_at"] = now
        # Slow runs always own one slot and need only one token per delivery.
        records_per_job = track.get("records_per_job") if record_rate > SINGLE_SLOT_RPM else None
        cap = in_flight_cap(record_rate, records_per_job)
        if cap != track.get("in_flight_cap", float(MAX_IN_FLIGHT_JOBS)):
            logger.info(
                "Keeping at most %d jobs in flight for the record rate limit of %g/min",
                cap,
                record_rate,
                extra={
                    "event": "record_rate_in_flight_capped",
                    "in_flight_cap": cap,
                    "record_rate_limit": record_rate,
                    "records_per_job": (round(records_per_job, 1) if records_per_job else None),
                    "backlog_seconds": RECORD_RATE_BACKLOG_SECONDS,
                    "max_in_flight_jobs": MAX_IN_FLIGHT_JOBS,
                },
            )
        track["in_flight_cap"] = float(cap)
        return cap

    def _start_buckets(
        self, execution_id: str, pipeline_name: str, planned: Optional[float]
    ) -> Optional[float]:
        """Set both token buckets to the run's rates; returns the job rate to dispatch at.

        The rates are read and the buckets set under the execution's row lock, which a
        ``PATCH …/rate-limit`` takes too. Read before it, the old rate was put back over a
        change that landed in between.
        """
        self.execution_manager.lock(execution_id)
        rate = self._rate_now(execution_id, planned)
        self._set_job_bucket(execution_bucket_key(pipeline_name, execution_id), rate)
        self._ensure_record_bucket(execution_id, pipeline_name)
        self.job_manager.db.commit()
        return rate

    def _set_job_bucket(self, key: str, rate: Optional[float]) -> None:
        """Start the job bucket at this loop's rate (a resume may bring a new override):
        the dispatcher only takes from it, and never changes the rate of one that exists.
        Not committed: ``_start_buckets`` holds the execution's lock."""
        limiter = getattr(self.dispatcher, "rate_limiter", None)
        if limiter is not None and rate is not None:
            limiter.set_bucket_rate(key, rate, commit=False)

    def _ensure_record_bucket(self, execution_id: str, pipeline_name: str) -> None:
        """Create the run's record bucket (records/min) before any of its jobs is sent.

        Workers only take from it: one they find missing means the run ended. Made by
        every loop that starts (the first, a resume, a /retry-failed after the end
        deleted it), so it is there whenever jobs are dispatched.
        """
        limiter = getattr(self.dispatcher, "rate_limiter", None)
        rate = self.execution_manager.get_record_rate_limit(execution_id)
        # 0: lifted mid-run. Its bucket is made (at 0, granting anything) all the same: the
        # jobs planned with a limit read a missing one as the run having ended.
        if limiter is None or rate is None:
            return
        limiter.ensure_bucket(record_bucket_key(pipeline_name, execution_id), rate, commit=False)

    def _drop_rate_bucket(self, execution_id: str, rate_limit_key: str) -> None:
        """Delete the execution's token buckets once it has ended (best effort).

        A paused execution keeps them: its resumed loop goes on at the same rate. The
        record bucket goes too, so a job still sending when the run was cancelled stops.
        """
        limiter = getattr(self.dispatcher, "rate_limiter", None)
        if limiter is None:
            return
        try:
            limiter.delete_buckets_if_ended(
                execution_id, [rate_limit_key, rate_limit_key + RECORDS_SUFFIX]
            )
        except Exception:
            logger.warning(
                "Could not delete the rate-limit bucket",
                exc_info=True,
                extra={"event": "rate_bucket_cleanup_error"},
            )

    def _record_slot_ready(self, key: str, track: Dict[str, float]) -> bool:
        """Admit very slow runs just before the next durable token becomes due.

        A hint only. The worker still checks the authoritative bucket after routing.
        Rate changes invalidate the cached deadline and failover recomputes it.
        """
        rate = track.get("record_rate", 0.0)
        if not 0 < rate <= SINGLE_SLOT_RPM:
            track.pop("slot_due", None)
            return True
        now = time.monotonic()
        if track.get("slot_rate") == rate and track.get("slot_due", 0.0) > now:
            return False
        row = (
            self.job_manager.db.query(
                RateLimitState.tokens,
                RateLimitState.last_update,
                RateLimitState.refill_rate,
                RateLimitState.max_tokens,
            )
            .filter(RateLimitState.pipeline_name == key)
            .first()
        )
        if row is None or row.refill_rate <= 0:
            return True
        balance = accrue(row, bucket_now(self.job_manager.db)).tokens
        delay = (1 - balance) / row.refill_rate
        # A scheduler can attach the first token at dispatch. Dispatching early
        # leaves a worker waiting for a refill and costs another database trip.
        if os.getenv("REFLOWFY_RATE_SCHEDULER") != "1":
            delay -= CHECKPOINT_POLL_INTERVAL
        track.update(slot_rate=rate, slot_due=now + delay)
        return bool(delay <= 0)

    async def _drive_step(
        self,
        execution_id: str,
        pipeline_name: str,
        effective_rate_limit: Optional[float],
        rate_limit_key: str,
        driver_id: str,
        track: Dict[str, float],
    ) -> Optional[Tuple[int, int, int]]:
        """One pass of the drive loop. Returns the final counts when the loop should end."""
        # Only a previous pass that observed a pending job and a free slot sets a
        # future deadline. Check control state on every poll while that token accrues.
        # Keep lease renewals and job scans on separate deadlines.
        waiting = "slot_due" in track and track["slot_due"] > time.monotonic()
        if waiting and time.monotonic() < track.get("renew_at", 0.0):
            snapshot = self.execution_manager.heartbeat_snapshot(
                execution_id, driver_id, renew=False
            )
        else:
            snapshot = self.execution_manager.heartbeat_snapshot(execution_id, driver_id)
            if waiting:
                track["renew_at"] = time.monotonic() + DRIVER_LEASE_SECONDS / 3
        if snapshot is None:
            # Our heartbeat went stale (a long stall) and another loop took over.
            logger.warning(
                "Another dispatch loop took over; this one stops",
                extra={"event": "driver_replaced"},
            )
            return self._sync_counts_from_db(execution_id)
        state = snapshot.state
        if state != ExecutionState.RUNNING:
            # Paused (or settled elsewhere): stop sending. In-flight jobs still finish;
            # POST /executions/{id}/resume starts a new loop.
            logger.info(
                "Execution is %s; dispatch loop stopping",
                state,
                extra={"event": "dispatch_stopped", "state": state},
            )
            return self._sync_counts_from_db(execution_id)
        # A PATCH …/rate-limit may have changed it since the last pass.
        effective_rate_limit = snapshot.dispatch_rate(effective_rate_limit)

        now = time.time()
        if track.get("slot_rate") != snapshot.record_rate:
            track.pop("slot_due", None)
            track.pop("renew_at", None)
        if now - track["lease_checked_at"] >= LEASE_CHECK_INTERVAL:
            self._reclaim_expired_leases(execution_id, pipeline_name)
            track["lease_checked_at"] = now
        elif waiting and "slot_due" in track:
            # The previous pass checked that work remained. Recheck at the token
            # deadline, a rate change, or the next lease sweep (whichever is first).
            remaining = max(0.0, track["slot_due"] - time.monotonic())
            await asyncio.sleep(min(CHECKPOINT_POLL_INTERVAL, remaining, DRIVER_LEASE_SECONDS / 3))
            return None

        counts = self.job_manager.get_job_counts(execution_id)
        in_flight = counts[JobState.DISPATCHED] + counts[JobState.RUNNING]
        if counts[JobState.PENDING] == 0 and in_flight == 0:
            return self._finalize_execution_state(
                execution_id, counts["total"], self._sync_counts_from_db(execution_id)
            )

        finished = _finished_count(
            counts[JobState.COMPLETED], counts[JobState.FAILED], counts[JobState.DEDUPLICATED]
        )
        if finished != track["finished"]:
            track["finished"], track["progress_at"] = finished, now
        elif now - max(track["progress_at"], track["warned_at"]) >= STALL_WARN_SECONDS and (
            not self._parked_progressed(execution_id, track, now)
        ):
            # No batch timeout fails the run any more, so say so when it's stuck.
            retrying = self.job_manager.count_scheduled_retries(execution_id)
            logger.warning(
                "No job finished for %.0f min with %d in flight "
                "and %d pending (%d waiting to be retried) — are workers running?",
                (now - track["progress_at"]) / 60,
                in_flight,
                counts[JobState.PENDING],
                retrying,
                extra={
                    "event": "dispatch_stalled",
                    "stalled_minutes": round((now - track["progress_at"]) / 60),
                    "jobs_in_flight": in_flight,
                    "jobs_pending": counts[JobState.PENDING],
                    "jobs_retry_scheduled": retrying,
                },
            )
            track["warned_at"] = now

        cap = self._in_flight_cap(execution_id, track, snapshot.record_rate)
        free_slots = cap - in_flight
        sent = 0
        if (
            counts[JobState.PENDING]
            and free_slots > 0
            and self._record_slot_ready(record_bucket_key(pipeline_name, execution_id), track)
        ):
            jobs = self.job_manager.get_pending_jobs(
                execution_id, limit=min(free_slots, DISPATCH_FETCH_LIMIT)
            )
            if jobs and cap < MAX_IN_FLIGHT_JOBS:
                jobs = self._within_cap(execution_id, jobs, cap - in_flight)
            if jobs:
                estimate = None
                if track.get("record_rate") and os.getenv("REFLOWFY_RATE_SCHEDULER") == "1":
                    estimate = (
                        track.get("records_per_job", 1)
                        if track["record_rate"] > SINGLE_SLOT_RPM
                        else 1
                    )
                sent = await self._send_jobs(
                    execution_id, rate_limit_key, effective_rate_limit, driver_id, jobs, estimate
                )
                self._sync_counts_from_db(execution_id)
        if not sent:
            # Window full, nothing pending, or the send failed: wait, but return the
            # pooled connection first (the count query opened a transaction; holding it
            # across the sleep pins a connection per execution and exhausts the pool
            # when schedules overlap).
            self.job_manager.db.commit()
            sleep_for = CHECKPOINT_POLL_INTERVAL
            scheduled = os.getenv("REFLOWFY_RATE_SCHEDULER") == "1"
            probes = track.get("size_probes", 0.0)
            if (
                scheduled
                and counts[JobState.PENDING]
                and in_flight
                and track.get("record_rate", 0) > SINGLE_SLOT_RPM
                and not track.get("records_per_job")
                and probes < 2
            ):
                # Learn the job size before an idle full bucket wastes more
                # than one second of capacity. Bound the extra polls for slow jobs.
                track["size_probes"] = probes + 1
                sleep_for = min(sleep_for, 0.5 if probes == 0 else 0.75)
            if scheduled and "slot_due" in track:
                remaining = track["slot_due"] - time.monotonic()
                if remaining > 0:
                    sleep_for = min(sleep_for, remaining)
            await asyncio.sleep(sleep_for)
        return None

    async def _send_jobs(
        self,
        execution_id: str,
        rate_limit_key: str,
        effective_rate_limit: Optional[float],
        driver_id: str,
        jobs: List[Job],
        estimate: Optional[float] = None,
    ) -> int:
        """Send jobs in order, marking each dispatched right after its send.

        Hands control back after DISPATCH_CHUNK_SECONDS, and stops within about a
        second of the execution being paused.
        """
        started = time.time()
        # Before every send of this call: a retry a worker schedules after one of them
        # has a later next_attempt_at, so mark_jobs_dispatched leaves it pending.
        sent_after = database_now(self.job_manager.db)
        last_check = 0.0
        stop = False
        rate_changed = False
        unmarked: List[str] = []
        marked_at = time.time()

        def mark_sent() -> None:
            nonlocal marked_at
            marked_at = time.time()
            if unmarked:
                self.job_manager.mark_jobs_dispatched(unmarked, sent_after=sent_after)
                unmarked.clear()

        def should_stop(chunk: bool = True) -> bool:
            # chunk=False: a token is already spent, so only a pause or a lost lease
            # may stop the send; the chunk running out must not drop the job.
            nonlocal last_check, stop, rate_changed
            if STOPPING.is_set():  # like a pause: the job in hand finishes, no next one
                return True
            now = time.time()
            if chunk and now - started >= DISPATCH_CHUNK_SECONDS:
                return True
            if now - last_check >= 1.0:
                last_check = now
                # Heartbeat here too: a chunk can outlast many drive-loop passes.
                current = self.execution_manager.heartbeat_snapshot(execution_id, driver_id)
                stop = current is None or current.state != ExecutionState.RUNNING
                # A rate change ends this chunk. The next pass uses the new rate.
                rate_changed = (
                    current is not None
                    and current.dispatch_rate(effective_rate_limit) != effective_rate_limit
                )
            return stop or (chunk and rate_changed)

        def on_sent(payload: Dict[str, Any]) -> None:
            unmarked.append(payload["job_id"])
            if (
                len(unmarked) >= DISPATCH_MARK_JOBS
                or time.time() - marked_at >= DISPATCH_MARK_SECONDS
            ):
                mark_sent()

        def on_unsendable(payload: Dict[str, Any], reason: str) -> None:
            self.job_manager.update_job_state(
                payload["job_id"], JobState.FAILED, error_message=reason
            )
            metrics.count_job(payload.get("pipeline_name", "unknown"), metrics.JobOutcome.FAILED)

        total_batches = self._batches_of(execution_id)
        # Snapshot payloads before allocation commits and expires the ORM objects.
        messages = [_with_total_batches(job.job_payload, total_batches) for job in jobs]
        if estimate is not None:
            ids = [job.job_id for job in jobs]
            reservations = RateScheduler.allocate(self.job_manager.db, execution_id, ids, estimate)
            messages = [
                {**message, "record_budget": reservations[key]} if key in reservations else message
                for key, message in zip(ids, messages)
            ]
        try:
            sent: int = await self.dispatcher.dispatch_jobs_batch(
                jobs=messages,
                pipeline_name=rate_limit_key,
                rate_limit=effective_rate_limit,
                on_sent=on_sent,
                should_stop=should_stop,
                on_unsendable=on_unsendable,
            )
        except BaseException as error:
            self._mark_after_failure(error, mark_sent, unmarked)
            raise
        mark_sent()
        return sent

    def _mark_after_failure(
        self, error: BaseException, mark_sent: Callable[[], None], unmarked: List[str]
    ) -> None:
        """Mark what was sent before ``error`` ended the send, without hiding ``error``.

        Not after a database error: the session is broken, and using it raised a
        PendingRollbackError in place of the error itself. Jobs left unmarked are still
        pending and are sent again; the worker's claim makes the second message harmless.
        """
        if not isinstance(error, TRANSIENT_DB_ERRORS):
            try:
                mark_sent()
            except Exception:
                logger.warning(
                    "Could not mark the jobs already sent",
                    exc_info=True,
                    extra={"event": "mark_sent_error"},
                )
        if unmarked:
            logger.info(
                "%d sent job(s) not marked dispatched; they will be sent again",
                len(unmarked),
                extra={"event": "sent_jobs_unmarked", "jobs_unmarked": len(unmarked)},
            )

    def _batches_of(self, execution_id: str) -> int:
        """The execution's checkpoint batch count (cached: dispatch starts after planning)."""
        if execution_id not in self._total_batches:
            self._total_batches[execution_id] = self.job_manager.count_batches(execution_id)
        return self._total_batches[execution_id]

    @bind_log_context("execution_id", "pipeline_name")
    def _reclaim_expired_leases(self, execution_id: str, pipeline_name: str) -> None:
        """Requeue jobs whose worker or message was lost; fail ones out of attempts."""
        result = self.job_manager.reclaim_expired_leases(
            execution_id,
            running_lease_seconds=JOB_RUNNING_LEASE_SECONDS,
            dispatch_lease_seconds=JOB_DISPATCH_LEASE_SECONDS,
            max_attempts=JOB_MAX_ATTEMPTS,
        )
        if any(result.values()):
            logger.warning(
                "Lease expired — requeued %d lost-worker and %d "
                "lost-message jobs, failed %d out of attempts",
                result["requeued_running"],
                result["requeued_dispatched"],
                result[JobState.FAILED],
                extra={
                    "event": "lease_expired",
                    "jobs_requeued_running": result["requeued_running"],
                    "jobs_requeued_dispatched": result["requeued_dispatched"],
                    "jobs_failed": result[JobState.FAILED],
                },
            )
        if result[JobState.FAILED]:
            metrics.count_job(
                pipeline_name, metrics.JobOutcome.LEASE_EXPIRED, result[JobState.FAILED]
            )

    def _execution_state(self, execution_id: str) -> Optional[str]:
        """Fresh execution state (pause/resume land from other sessions)."""
        return self.execution_manager.get_state(execution_id)

    @bind_log_context("execution_id")
    def _finalize_execution_state(
        self,
        execution_id: str,
        expected_total: int,
        fallback_counts: Tuple[int, int, int],
    ) -> Optional[Tuple[int, int, int]]:
        """
        Sync final counts from the DB and set the terminal execution state.

        None when the execution is still running with unfinished jobs (``/retry-failed``
        requeued some after they were counted): the drive loop goes on.

        Args:
            execution_id: Execution identifier
            expected_total: Number of jobs that should have finished
            fallback_counts: (dispatched, completed, failed) to use if the DB sync fails

        Returns:
            The (dispatched, completed, failed) counts, or None (see above).
        """
        try:
            dispatched, completed, failed = self._sync_counts_from_db(execution_id)
            counts = self.job_manager.get_job_counts(execution_id)
            total_finished = _finished_count(
                counts.get(JobState.COMPLETED, 0),
                counts.get(JobState.FAILED, 0),
                counts.get(JobState.DEDUPLICATED, 0),
            )
        except Exception:
            logger.warning(
                "Could not sync counts; using in-memory totals",
                exc_info=True,
                extra={"event": "sync_counts_error"},
            )
            dispatched, completed, failed = fallback_counts
            # completed from the loop already includes any deduplicated jobs.
            total_finished = completed + failed

        error_message: Optional[str] = None
        if total_finished == expected_total:
            final_state = ExecutionState.COMPLETED if failed == 0 else ExecutionState.FAILED
            if failed:
                # Says why on the execution itself: it used to end `failed` with no
                # message, the cause only in /executions/{id}/errors.
                error_message = (
                    f"{failed} of {expected_total} jobs failed; "
                    f"see /executions/{execution_id}/errors"
                )
        else:
            final_state = ExecutionState.FAILED
            error_message = (
                f"Only {total_finished} of {expected_total} jobs finished; "
                f"see /executions/{execution_id}/stats"
            )
            logger.warning(
                "Only %d of %d jobs finished",
                total_finished,
                expected_total,
                extra={
                    "event": "jobs_missing",
                    "jobs_finished": total_finished,
                    "jobs_total": expected_total,
                },
            )

        # A run that completes having fetched nothing says so (no_data), instead of
        # looking like any other success. No jobs at all only gets here on a resume or a
        # recovery: a fresh plan with none never starts the loop (_finish_empty_plan).
        no_data = final_state == ExecutionState.COMPLETED and (
            expected_total == 0 or not self._any_records_fetched(execution_id)
        )

        # Compare-and-set, and only while no job is unfinished: a /cancel or a force-fail
        # since the caller saw `running`, or jobs /retry-failed requeued since it counted
        # them, win over this. It used to overwrite them.
        settled = self.execution_manager.update_execution_state(
            execution_id,
            final_state,
            error_message=error_message,
            unless_jobs_unfinished=True,
            no_data=no_data,
        )
        if settled is None:
            # Logged by update_execution_state (execution_transition_refused).
            if self._execution_state(execution_id) == ExecutionState.RUNNING:
                return None  # jobs were requeued meanwhile: keep driving
            return dispatched, completed, failed
        logger.info(
            "Execution %s: %d completed, %d failed of %d jobs",
            final_state,
            completed,
            failed,
            expected_total,
            extra={
                "event": "execution_finished",
                "state": final_state,
                "jobs_total": expected_total,
                "jobs_completed": completed,
                "jobs_failed": failed,
                "no_data": no_data,
            },
        )
        if no_data:
            self._report_no_data(settled.pipeline_name, expected_total)
        return dispatched, completed, failed

    def _any_records_fetched(self, execution_id: str) -> bool:
        """``JobManager.any_records_fetched``, but an error there must not stop the
        execution from settling: it then counts as having fetched (not ``no_data``)."""
        try:
            return self.job_manager.any_records_fetched(execution_id)
        except Exception:
            logger.warning(
                "Could not tell whether any job fetched records; not marking it no_data",
                exc_info=True,
                extra={"event": "no_data_check_error"},
            )
            self._rollback()
            return True

    @bind_log_context("execution_id", "pipeline_name")
    def _finish_empty_plan(self, execution_id: str, pipeline_name: str) -> bool:
        """The plan has no jobs: complete the execution now, marked ``no_data``.

        No dispatch loop is started (no lease, no polling). Compare-and-set like any end:
        a cancel or force-fail that landed first wins, and a paused execution stays
        paused (its ``/resume`` loop finds no jobs and finishes it the same way).

        Returns False when the write hit a database error: the caller then runs the
        dispatch loop, which retries database errors with backoff and settles a run of
        no jobs the same way, instead of failing an empty run on a Postgres blip.
        """
        try:
            settled = self.execution_manager.update_execution_state(
                execution_id, ExecutionState.COMPLETED, unless_jobs_unfinished=True, no_data=True
            )
        except TRANSIENT_DB_ERRORS:
            logger.warning(
                "Could not complete the empty execution; the dispatch loop will retry",
                exc_info=True,
                extra={"event": "empty_plan_settle_deferred"},
            )
            self._rollback()
            return False
        if settled is None:
            return True  # logged by update_execution_state (execution_transition_refused)
        # The same end line as every other run, so a query for finished runs finds it.
        logger.info(
            "Execution completed: no jobs",
            extra={
                "event": "execution_finished",
                "state": ExecutionState.COMPLETED,
                "jobs_total": 0,
                "jobs_completed": 0,
                "jobs_failed": 0,
                "no_data": True,
            },
        )
        self._report_no_data(pipeline_name, 0)
        return True

    def _report_no_data(self, pipeline_name: str, jobs_total: int) -> None:
        """Log and count an execution that completed with nothing from its source.

        ``pipeline_name`` is passed in ``extra`` because the finalize path binds only
        the execution id (a bound value is replaced, not an error)."""
        if jobs_total == 0:
            reason = "no_jobs"
            logger.info(
                "Source returned no data: 0 jobs planned, nothing dispatched; "
                "execution completed with no data",
                extra={
                    "event": "execution_no_data",
                    "pipeline_name": pipeline_name,
                    "reason": reason,
                    "jobs_total": 0,
                },
            )
        else:
            reason = "no_records"
            logger.info(
                "Source returned no data: %d job(s) ran and fetched 0 records; "
                "execution completed with no data",
                jobs_total,
                extra={
                    "event": "execution_no_records",
                    "pipeline_name": pipeline_name,
                    "reason": reason,
                    "jobs_total": jobs_total,
                },
            )
        metrics.executions_no_data_total.labels(pipeline=pipeline_name, reason=reason).inc()

    def _set_total_jobs(self, execution_id: str, total: int) -> None:
        self.execution_manager.set_total_jobs(execution_id, total)

    def _sync_counts_from_db(self, execution_id: str) -> Tuple[int, int, int]:
        """Copy the jobs table's counts onto the execution row; returns (dispatched,
        finished, failed), deduplicated jobs counting as finished."""
        return self.execution_manager.store_job_counts(
            execution_id, self.job_manager.get_job_counts(execution_id)
        )
