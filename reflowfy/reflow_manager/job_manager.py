"""Job management for ReflowManager."""

import json
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple
from sqlalchemy.orm import Session
from sqlalchemy import (
    Select,
    Text,
    bindparam,
    case,
    cast,
    delete,
    ColumnElement,
    exists,
    func,
    insert,
    literal,
    null,
    or_,
    select,
    tuple_,
)
from reflowfy.observability.logging import get_logger
from reflowfy.reflow_manager.job_history import ERROR_TYPE
from reflowfy.store.failed_rows import add_waiting, wait_again
from reflowfy.store.db_clock import database_now, utc_in, utc_now
from reflowfy.store.job_row import queued
from reflowfy.store.models import Execution, Job, JobRecordChunk
from reflowfy.store.states import ExecutionState, JobState

logger = get_logger(__name__)

#: Jobs one commit of ``cancel_unstarted_jobs`` cancels.
CANCEL_BATCH_SIZE = 5000

# Stored size of the job payloads get_pending_jobs loads at once.
DISPATCH_FETCH_BYTES = 32 * 1024 * 1024

_JOB_ERROR_COLUMNS = (
    Job.job_id,
    Job.created_at,
    Job.batch_number,
    Job.error_message,
    Job.error_traceback,
    Job.completed_at,
)


def retried_jobs(
    execution_id: str,
    error_contains: Optional[str] = None,
    error_type: Optional[str] = None,
) -> List[ColumnElement[bool]]:
    """The jobs ``/retry-failed`` requeues: the execution's failed ones, only those whose
    error message contains ``error_contains`` and whose type is ``error_type`` when given
    (empty: those without one, the null group of ``/errors?group=error_type``). One
    definition for the requeue and for the history check that must count exactly the jobs
    it would requeue."""
    where: List[ColumnElement[bool]] = [
        Job.execution_id == execution_id,
        Job.state == JobState.FAILED,
    ]
    if error_contains:
        where.append(Job.error_message.contains(error_contains, autoescape=True))
    if error_type is not None:
        # "" names no type, and a query string cannot carry a null.
        where.append(ERROR_TYPE == error_type if error_type else ERROR_TYPE.is_(None))
    return where


class JobManager:
    """Manages job records for pipeline executions."""

    def __init__(self, db_session: Session):
        self.db = db_session

    def create_jobs(self, rows: List[Dict[str, Any]]) -> None:
        """
        Insert pending job records in one statement.

        Args:
            rows: One dict per job with keys ``execution_id``, ``job_id``,
                ``job_payload`` and ``batch_number``. ``state`` and the
                timestamps are filled in here. ``payload_text`` is the payload's
                JSON when the caller has it already (the planner measures it).

        # ponytail: one INSERT + one commit per call. Inserting jobs one at a
        # time cost a round trip each, which dominated planning time once an
        # execution had more jobs than the network could commit per second.
        """
        if not rows:
            return

        now = database_now(self.db)
        # The payload is bound as its text: the JSON column would serialize it once more,
        # and a pushed job's payload holds its records.
        table: Any = Job.__table__
        self.db.execute(
            insert(table).values(job_payload=bindparam("payload_text", type_=Text)),
            [
                {
                    "execution_id": row["execution_id"],
                    "job_id": row["job_id"],
                    "payload_text": row.get("payload_text") or json.dumps(row["job_payload"]),
                    "batch_number": row["batch_number"],
                    "state": JobState.PENDING,
                    "created_at": now,
                    "updated_at": now,
                }
                for row in rows
            ],
        )
        self.db.commit()

    def get_job(self, job_id: str) -> Optional[Job]:
        """Get job by job_id."""
        return self.db.query(Job).filter(Job.job_id == job_id).first()

    def get_pending_jobs(self, execution_id: str, limit: int) -> List[Job]:
        """Next pending jobs to dispatch, oldest planned first.

        A job whose ``job_retry`` retry is scheduled for later (``next_attempt_at`` in
        the future) is pending but not due yet, so it is left out.

        Fewer than ``limit`` come back once their payloads reach ``DISPATCH_FETCH_BYTES``
        (always at least one): 20 pushed jobs of 20 MB, loaded together, took the manager
        939 MB.
        """
        now = utc_now()
        postgres = self.db.get_bind().dialect.name == "postgresql"
        # pg_column_size reads the size alone, not the (TOASTed) payload.
        size = (
            func.pg_column_size(Job.job_payload)
            if postgres
            else func.length(cast(Job.job_payload, Text))
        )
        # A parked job first: it holds a place under a record limit's cap.
        order = (Job.parked_sent.is_(None), Job.batch_number, Job.created_at)
        sizes = (
            self.db.query(Job.job_id, size)
            .filter(
                Job.execution_id == execution_id,
                Job.state == JobState.PENDING,
                or_(Job.next_attempt_at.is_(None), Job.next_attempt_at <= now),
            )
            .order_by(*order)
            .limit(limit)
            .all()
        )
        job_ids: List[str] = []
        total = 0
        for job_id, stored in sizes:
            total += stored or 0
            if job_ids and total > DISPATCH_FETCH_BYTES:
                break
            job_ids.append(job_id)
        if not job_ids:
            return []
        return self.db.query(Job).filter(Job.job_id.in_(job_ids)).order_by(*order).all()

    def count_parked(self, execution_id: str) -> int:
        """Pending jobs parked between slices by their record rate limit.

        Not one that failed and waits for its ``job_retry`` backoff: it keeps its position
        (``parked_sent``) but takes no tokens, and counted here two of them held every slot
        of the run until their backoff ended.
        """
        count: int = (
            self.db.query(func.count())
            .select_from(Job)
            .filter(
                Job.execution_id == execution_id,
                Job.state == JobState.PENDING,
                Job.parked_sent.isnot(None),
                Job.stats["parked"].as_boolean().is_(True),
            )
            .scalar()
        ) or 0
        return count

    def count_scheduled_retries(self, execution_id: str) -> int:
        """Pending jobs waiting for a ``job_retry`` backoff to pass (not parked ones)."""
        now = utc_now()
        count: int = (
            self.db.query(func.count())
            .select_from(Job)
            .filter(
                Job.execution_id == execution_id,
                Job.state == JobState.PENDING,
                Job.next_attempt_at > now,
                Job.parked_sent.is_(None),
            )
            .scalar()
        ) or 0
        return count

    def parked_progress(self, execution_id: str) -> int:
        """Records the execution's parked jobs have sent so far (they finish no job while
        they progress, so the stall warning asks this before it warns)."""
        sent: int = (
            self.db.query(func.coalesce(func.sum(Job.parked_sent), 0))
            .filter(Job.execution_id == execution_id, Job.parked_sent.isnot(None))
            .scalar()
        ) or 0
        return int(sent)

    def get_jobs(
        self,
        execution_id: str,
        state: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Job]:
        """
        Get jobs for an execution.

        Args:
            execution_id: Execution identifier
            state: Optional state filter
            limit: At most this many jobs (None: all of them)
            offset: Jobs to skip first, in the same order

        Returns:
            List of Job objects, oldest first (job_id breaks ties, so pages are stable:
            a plan saves its jobs in bulk, with equal created_at)
        """
        query = self.db.query(Job).filter(Job.execution_id == execution_id)

        if state:
            query = query.filter(Job.state == state)

        query = query.order_by(Job.created_at, Job.job_id).offset(offset)
        if limit is not None:
            query = query.limit(limit)
        return query.all()

    def get_job_page(
        self,
        execution_id: str,
        state: Optional[str],
        limit: int,
        after: Optional[Tuple[datetime, str]],
        *,
        errors_only: bool = False,
    ) -> Tuple[List[Any], bool]:
        """Return the next rows and whether a further page exists."""
        query = self.db.query(Job).filter(Job.execution_id == execution_id)
        if state is not None:
            query = query.filter(Job.state == state)
        if after is not None:
            query = query.filter(
                tuple_(Job.created_at, Job.job_id) > tuple_(literal(after[0]), literal(after[1]))
            )
        page = query.order_by(Job.created_at, Job.job_id).limit(limit + 1)
        rows: List[Any] = (
            page.with_entities(*_JOB_ERROR_COLUMNS).all() if errors_only else page.all()
        )
        return rows[:limit], len(rows) > limit

    def get_job_errors(self, execution_id: str, *, limit: int, offset: int = 0) -> List[Any]:
        """Get legacy error rows, one page of them, without loading job payloads or other job data."""
        return (
            self.db.query(*_JOB_ERROR_COLUMNS)
            .filter(Job.execution_id == execution_id, Job.state == JobState.FAILED)
            .order_by(Job.created_at, Job.job_id)
            .offset(offset)
            .limit(limit)
            .all()
        )

    def mark_jobs_dispatched(
        self, job_ids: List[str], sent_after: Optional[datetime] = None
    ) -> None:
        """Record that these jobs' messages were sent: two UPDATEs and one commit for all.

        Only a pending job becomes dispatched: a fast worker may already have
        claimed it (running) or finished it. dispatched_at is the send time of the
        latest dispatch, which the dispatch lease is measured from.

        ``sent_after``: when the sends began, by the database's clock. A worker that ran one of these very
        messages and failed it may already have scheduled a ``job_retry`` retry (pending
        again, with a ``next_attempt_at`` after that); such a job stays pending — marked
        dispatched it would wait out the dispatch lease instead of its backoff. A due
        retry being sent now has its ``next_attempt_at`` cleared.

        # ponytail: the drive loop marks the jobs it sent in groups (DISPATCH_MARK_JOBS
        # or once a second) instead of one commit per job, which was three round trips
        # per job and most of the manager's statements on a large run.
        """
        now = utc_now()
        self.db.query(Job).filter(Job.job_id.in_(job_ids)).update(
            {"dispatched_at": now}, synchronize_session=False
        )
        pending = self.db.query(Job).filter(
            Job.job_id.in_(job_ids),
            Job.state == JobState.PENDING,
            # A worker hands a paused execution's job back to pending; marked dispatched
            # it would wait out the dispatch lease after /resume. A job of a paused run
            # still in Kafka stays pending too: resume sends it again, and the claim
            # makes the second message harmless.
            ~exists().where(
                Execution.execution_id == Job.execution_id,
                Execution.state == ExecutionState.PAUSED,
            ),
        )
        if sent_after is not None:
            pending = pending.filter(
                or_(Job.next_attempt_at.is_(None), Job.next_attempt_at < sent_after)
            )
        pending.update(
            {"state": JobState.DISPATCHED, "updated_at": now, "next_attempt_at": None},
            synchronize_session=False,
        )
        self.db.commit()

    def count_batches(self, execution_id: str) -> int:
        """How many checkpoint batches the execution's plan saved (they are numbered 1..n)."""
        n: Optional[int] = (
            self.db.query(func.max(Job.batch_number))
            .filter(Job.execution_id == execution_id)
            .scalar()
        )
        return n or 0

    def any_records_fetched(self, execution_id: str) -> bool:
        """True if a job of the execution fetched at least one record.

        Read from each job's ``stats.records_input``. A job with no stats (or none of
        that key) counts as having fetched records: only a job that says it fetched 0
        makes an execution empty. So does a job the pipeline dropped (``SkipJob``, whose
        ``skip_reason`` is stored): its 0 is the pipeline's decision, not an empty source.
        """
        fetched = func.coalesce(Job.stats["records_input"].as_integer(), 1)
        query = exists().where(
            Job.execution_id == execution_id,
            or_(
                Job.stats.is_(None),
                fetched > 0,
                Job.stats["skip_reason"].as_string().isnot(None),
            ),
        )
        return bool(self.db.query(query).scalar())

    def record_rate_totals(self, execution_id: str) -> Optional[Dict[str, Any]]:
        """What the record rate limit did to the execution's jobs, from their stats.

        ``jobs_limited``: jobs sent under a limit; ``jobs_waited``: those that waited for
        tokens; ``jobs_stopped``: those stopped because the run ended while they waited;
        ``records``: records sent under the limit; ``wait_seconds``: their total wait;
        ``jobs_parked``: jobs that handed their worker back at least once to wait for
        tokens in the queue, ``parks``: how many times in all.
        None when no job was sent under a limit.
        """
        limited = Job.stats["record_rate_limit"].as_float().isnot(None)
        wait = func.coalesce(Job.stats["record_rate_wait_seconds"].as_float(), 0.0)
        parks = func.coalesce(Job.stats["record_rate_parks"].as_integer(), 0)
        row = (
            self.db.query(
                func.count(Job.job_id),
                func.coalesce(
                    func.sum(func.coalesce(Job.stats["record_rate_tokens"].as_integer(), 0)), 0
                ),
                func.coalesce(func.sum(wait), 0.0),
                func.count(Job.job_id).filter(wait > 0),
                func.count(Job.job_id).filter(
                    Job.stats["record_rate_stopped"].as_boolean().is_(True)
                ),
                func.count(Job.job_id).filter(parks > 0),
                func.coalesce(func.sum(parks), 0),
            )
            .filter(Job.execution_id == execution_id, Job.stats.isnot(None), limited)
            .one()
        )
        jobs, records, wait_seconds, waited, stopped, parked, park_count = row
        if not jobs:
            return None
        return {
            "jobs_limited": int(jobs),
            "jobs_waited": int(waited),
            "jobs_stopped": int(stopped),
            "records": int(records),
            "wait_seconds": round(float(wait_seconds), 3),
            "jobs_parked": int(parked),
            "parks": int(park_count),
        }

    def lock_execution(self, execution_id: str) -> Optional[str]:
        """The execution's state, locked until the commit: what decides on the state of the
        run and of its jobs together takes this first. (Not against the planner's inserts:
        a job's foreign key needs no more than the row's key.)

        Never while changing jobs a worker may hold: it writes its job, then the run's
        record counts, and the two would wait for each other.
        """
        return self.db.scalar(
            select(Execution.state)
            .where(Execution.execution_id == execution_id)
            .with_for_update(key_share=True)
        )

    def cancel_unstarted_jobs(self, execution_id: str, only_if_ended: bool = False) -> int:
        """Mark every job that no worker has started — ``pending`` or ``dispatched`` — as
        ``cancelled``. A dispatched job's message may still be in Kafka; the worker's claim
        (pending|dispatched -> running) fails for a cancelled job, so it is skipped. Jobs
        already ``running`` are left to finish.

        ``CANCEL_BATCH_SIZE`` at a time, each its own commit with its own time: stamped by
        one statement, a large run's jobs all carried the moment it began, which by its
        commit could be behind the history sync's window.

        Args:
            only_if_ended: Stop once the run is open again: /retry-failed can come between
                a run's end and this, and the jobs it requeued were cancelled.

        Returns:
            Number of jobs cancelled.
        """
        unstarted = [Job.execution_id == execution_id, Job.state.in_(JobState.UNSTARTED)]
        if only_if_ended:
            # Part of each statement, not a lock on the run (see lock_execution): the retry
            # requeues its jobs and opens the run in one commit, so a statement sees both.
            unstarted.append(
                exists().where(
                    Execution.execution_id == execution_id,
                    Execution.state.in_(ExecutionState.TERMINAL),
                )
            )
        cancelled = 0
        while True:
            job_ids = list(
                self.db.scalars(select(Job.job_id).where(*unstarted).limit(CANCEL_BATCH_SIZE))
            )
            if not job_ids:
                self.db.commit()
                if cancelled:  # whoever ended the run: /retry-failed does not take these
                    logger.info(
                        "Cancelled %d job(s) no worker had started; their run is over",
                        cancelled,
                        extra={
                            "event": "unstarted_jobs_cancelled",
                            "execution_id": execution_id,
                            "jobs_cancelled": cancelled,
                        },
                    )
                return cancelled
            cancelled += self._cancel_unstarted(execution_id, job_ids, unstarted)

    def _cancel_unstarted(
        self, execution_id: str, job_ids: List[str], unstarted: List[ColumnElement[bool]]
    ) -> int:
        """Cancel those of these jobs still ``unstarted``, in one commit."""
        now = utc_now()
        cancelled = (
            self.db.query(Job)
            .filter(Job.job_id.in_(job_ids), *unstarted)
            .update(
                # A parked job's saved records are not needed any more.
                {
                    "state": JobState.CANCELLED,
                    "completed_at": utc_now(),
                    "updated_at": now,
                    "parked_records": null(),
                },
                synchronize_session=False,
            )
        )
        cancelled_ids = select(Job.job_id).where(
            Job.job_id.in_(job_ids), Job.state == JobState.CANCELLED
        )
        self.db.execute(delete(JobRecordChunk).where(JobRecordChunk.job_id.in_(cancelled_ids)))
        self._failed_records_wait_again(execution_id, cancelled_ids)
        self.db.commit()
        return cancelled

    def _failed_records_wait_again(
        self, execution_id: str, cancelled_ids: Select[Tuple[str]]
    ) -> None:
        """Those that the cancelled jobs were to run again and sent none of."""
        unsent = cancelled_ids.where(func.coalesce(Job.parked_sent, 0) == 0)
        result = self.db.execute(wait_again(execution_id, unsent))
        returned = int(getattr(result, "rowcount", 0))
        if returned:
            self.db.execute(add_waiting(execution_id, returned))
            logger.info(
                "%d failed record(s) wait again: the run ended before they were run again",
                returned,
                extra={
                    "event": "failed_records_returned",
                    "execution_id": execution_id,
                    "records": returned,
                },
            )

    def requeue_in_flight(self, execution_id: str) -> int:
        """Put every dispatched or running job back in the queue. For a loop that holds the
        lease in local mode only: there no job outlives the loop that started it."""
        requeued = (
            self.db.query(Job)
            .filter(Job.execution_id == execution_id, Job.state.in_(JobState.IN_FLIGHT))
            .update({"state": JobState.PENDING}, synchronize_session=False)
        )
        self.db.commit()
        return requeued

    def fail_unstarted_jobs(self, execution_id: str, error_message: str) -> int:
        """Mark every job no worker has started ``failed`` with the error that ended their
        run, unless the run has already ended. ``/retry-failed`` requeues them; left
        ``pending`` under a failed run, nothing could."""
        now = utc_now()
        failed = (
            self.db.query(Job)
            .filter(
                Job.execution_id == execution_id,
                Job.state.in_(JobState.UNSTARTED),
                exists().where(
                    Execution.execution_id == execution_id,
                    Execution.state.in_(ExecutionState.ACTIVE),
                ),
            )
            .update(
                {
                    "state": JobState.FAILED,
                    "error_message": error_message,
                    "completed_at": now,
                    "updated_at": now,
                },
                synchronize_session=False,
            )
        )
        self.db.commit()
        return failed

    def failed_since(
        self,
        since: Optional[datetime],
        execution_id: str,
        error_contains: Optional[str] = None,
        error_type: Optional[str] = None,
    ) -> int:
        """How many of :func:`retried_jobs` failed after ``since`` (None: 0)."""
        if since is None:
            return 0
        where = retried_jobs(execution_id, error_contains, error_type)
        return self.db.query(Job).filter(*where, Job.completed_at >= since).count()

    def requeue_failed(
        self,
        execution_id: str,
        error_contains: Optional[str] = None,
        error_type: Optional[str] = None,
    ) -> int:
        """Put an execution's failed jobs back in the queue for another go. The caller
        commits, together with what opens the run again.

        Resets attempts, so a retry gets the full JOB_MAX_ATTEMPTS, and clears the
        recorded error. ``error_contains`` limits it to jobs whose error message
        contains that text (e.g. retry only the ``No search context`` failures),
        ``error_type`` to one error type (see :func:`retried_jobs`).

        Returns:
            Number of jobs requeued.
        """
        values: Dict[Any, Any] = {
            **queued(),
            "attempts": 0,
            "error_message": None,
            "error_traceback": None,
            # A parked job sends on from its position: its stats so far stay with it.
            "stats": case((Job.parked_sent.isnot(None), Job.stats), else_=null()),
        }
        return (
            self.db.query(Job)
            .filter(*retried_jobs(execution_id, error_contains, error_type))
            .update(values, synchronize_session=False)
        )

    def reclaim_expired_leases(
        self,
        execution_id: str,
        running_lease_seconds: float,
        dispatch_lease_seconds: float,
        max_attempts: int,
    ) -> Dict[str, int]:
        """Put jobs whose worker or message went missing back in the queue.

        - running for longer than the running lease: the worker died mid-job
          (killed, OOM). Back to pending, or failed once it has been started
          ``max_attempts`` times.
        - dispatched for longer than the dispatch lease: no worker ever picked
          the message up (lost). Back to pending to be sent again.

        A duplicate message this creates is harmless: the worker claims a job
        (pending/dispatched -> running) before running it and skips any other.

        Returns:
            Counts of jobs ``failed``, ``requeued_running`` and ``requeued_dispatched``.
        """
        now = utc_now()
        running_cutoff = utc_in(-running_lease_seconds)
        dispatch_cutoff = utc_in(-dispatch_lease_seconds)
        stale_running = (
            Job.execution_id == execution_id,
            Job.state == JobState.RUNNING,
            Job.updated_at < running_cutoff,
        )

        failed = (
            self.db.query(Job)
            .filter(*stale_running, Job.attempts >= max_attempts)
            .update(
                {
                    "state": JobState.FAILED,
                    "error_message": (
                        f"Worker lost: no result within {running_lease_seconds:.0f}s, "
                        f"{max_attempts} attempt(s)"
                    ),
                    "completed_at": utc_now(),
                    "updated_at": now,
                },
                synchronize_session=False,
            )
        )
        requeued_running = (
            self.db.query(Job)
            .filter(*stale_running)
            .update({"state": JobState.PENDING, "updated_at": now}, synchronize_session=False)
        )
        requeued_dispatched = (
            self.db.query(Job)
            .filter(
                Job.execution_id == execution_id,
                Job.state == JobState.DISPATCHED,
                Job.dispatched_at < dispatch_cutoff,
            )
            .update({"state": JobState.PENDING, "updated_at": now}, synchronize_session=False)
        )
        self.db.commit()
        return {
            "failed": failed,
            "requeued_running": requeued_running,
            "requeued_dispatched": requeued_dispatched,
        }

    def update_job_state(
        self,
        job_id: str,
        state: str,
        error_message: Optional[str] = None,
    ) -> Optional[Job]:
        """
        Update job state.

        Commits immediately to ensure the update is persisted.
        """
        update_data: Dict[Any, Any] = {
            "state": state,
            "updated_at": utc_now(),
        }

        if state in JobState.FINISHED:  # deduplicated is finished too
            update_data["completed_at"] = utc_now()
        if error_message:
            update_data["error_message"] = error_message

        updated = (
            self.db.query(Job)
            .filter(Job.job_id == job_id)
            .update(update_data, synchronize_session=False)
        )

        self.db.commit()

        if updated == 0:
            return None

        return self.get_job(job_id)

    def counts_by_execution(self, execution_ids: List[str]) -> Dict[str, Dict[str, int]]:
        """A count per job state for each execution, in one query (none: ``{}``)."""
        if not execution_ids:
            return {}
        # Columns, so always read fresh. No expire_all(): the callers hold the executions
        # they list, and each expired one is read again, one query a row.
        rows = (
            self.db.query(Job.execution_id, Job.state, func.count())
            .filter(Job.execution_id.in_(execution_ids))
            .group_by(Job.execution_id, Job.state)
            .all()
        )
        counts: Dict[str, Dict[str, int]] = {}
        for execution_id, state, count in rows:
            per_state = counts.setdefault(execution_id, {})
            per_state[state] = count
        return counts

    def get_job_counts(self, execution_id: str) -> Dict[str, int]:
        """
        Get job counts by state for an execution.

        Note: Expires session cache first to see external updates from workers.

        Returns:
            Dictionary with total, pending, dispatched, running, completed, failed,
            deduplicated, cancelled counts
        """
        # Expire cached objects to see external updates from workers
        self.db.expire_all()

        rows = (
            self.db.query(Job.state, func.count())
            .filter(Job.execution_id == execution_id)
            .group_by(Job.state)
            .all()
        )

        # Every state, so a new one is counted (as 0) without touching this.
        counts = {"total": 0, **{state: 0 for state in JobState.ALL}}

        total = 0
        for state, count in rows:
            if state in counts:
                counts[state] = count
            total += count

        counts["total"] = total
        return counts
