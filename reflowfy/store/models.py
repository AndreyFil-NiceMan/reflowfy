"""Database models for ReflowManager."""

from datetime import datetime
from typing import Any, Dict, List, Optional
from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
)
from reflowfy.core.runtime_params import RECORDS_PARAM
from reflowfy.store.db_clock import host_now, utc_now
from reflowfy.store.storable import StorableText
from reflowfy.store.states import DLQStatus, JobState, PipelineStartStatus, ScheduleEnabled
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    """The declarative base every table derives from."""


class Execution(Base):
    """
    Pipeline execution record.

    Tracks the state and progress of a pipeline execution.
    """

    __tablename__ = "executions"

    execution_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    pipeline_name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    state: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    total_jobs: Mapped[int] = mapped_column(Integer, default=0)
    jobs_dispatched: Mapped[int] = mapped_column(Integer, default=0)
    jobs_completed: Mapped[int] = mapped_column(Integer, default=0)
    jobs_failed: Mapped[int] = mapped_column(Integer, default=0)
    deduplicated_jobs: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=utc_now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=utc_now(),
        onupdate=utc_now(),
        nullable=False,
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # When it first entered running: the planner's pending -> running (or the /resume of a
    # run paused before planning). Kept by later resumes and /retry-failed, so created_at ->
    # started_at is the wait before planning. None until then; a row from before the
    # column stays None until its next move to running (a resume or /retry-failed), which
    # it then reports.
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # From each end of the run to the retry that opened it again (reopen_execution), oldest
    # first: completed_at is the last end only, so created_at -> completed_at of a run retried
    # a day later is a day. Each also has the run's state and job counts as the retry
    # found them, and what was retried. idle_ms is how long they are together (what a list sorts by).
    # None: never opened again, or only by a version from before the columns.
    idle_periods: Mapped[Optional[List[Dict[str, Any]]]] = mapped_column(JSON, nullable=True)
    idle_ms: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    # Deferred: loaded only when read. A PushPipeline's runtime_params hold every pushed
    # record (40 MB for 200k), and the manager reads the row about once a second to check
    # its state; loading this with it made Postgres serve (and the manager decode) the
    # whole push each time. See scripts/bench_large_push.py.
    runtime_params: Mapped[Optional[Dict[str, Any]]] = mapped_column(
        JSON, nullable=True, deferred=True
    )
    # A PushPipeline's pushed ``records`` are not kept in runtime_params: the jobs carry
    # them. records_count is what the API shows instead ({"count": n}); pushed_records
    # keeps the list only for a pipeline with an end-of-run hook, which receives it in
    # its params (execution.split_pushed_records). Deferred like runtime_params.
    records_count: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    pushed_records: Mapped[Optional[List[Any]]] = mapped_column(JSON, nullable=True, deferred=True)
    # The rate limit the execution runs at (jobs/min; None = unlimited): the /run override,
    # else the pipeline's define_rate_limit / rate_limit. A resume reuses it.
    rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # Records per minute its workers send at, all together (None = no record limit): the
    # /run override, saved at creation, else what planning resolved. A resume reuses it.
    record_rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # When PATCH /executions/{id}/rate-limit last changed either rate (None: never). From
    # then on the columns above are what the run follows (0 = lifted, unlimited) and
    # planning no longer writes them.
    rate_limit_changed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # Which dispatch loop owns this execution, and when it last proved it is alive.
    # A loop takes over only once the heartbeat is stale (see PipelineRunner).
    driver_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    driver_heartbeat_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # Only plans positively identified as distributed may be taken over online.
    distributed_plan: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    # False while the manager is still planning (saving) the execution's jobs, True once
    # every job is saved.
    plan_complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Completed with nothing to move: the source planned no jobs, or every job fetched
    # 0 records. Set with the terminal state, so an empty run is not an ordinary success.
    no_data: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Lifecycle hooks: when they were fired (exactly once per terminal state, claimed by
    # setting this), and what went wrong in them. Never changes `state`.
    hooks_fired_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    hook_error: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    hooks_finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # The execution that started this one (run_pipeline from a hook, or start_pipeline /
    # pipeline_destination from one of its jobs), if any.
    parent_execution_id: Mapped[Optional[str]] = mapped_column(
        String(255), nullable=True, index=True
    )
    # How many pipelines deep this run is in a chain of start_pipeline calls (0 = started
    # by a user, a schedule or the DLQ). Bounded by PIPELINE_START_MAX_DEPTH.
    depth: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    # How the planner dispatched it: "local" (in the manager) or "distributed" (Kafka and
    # workers). None until planning starts, and for executions from before the column.
    mode: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    # What started it: one of store.states.ExecutionTrigger, written when the row is
    # created. None for executions from before the column.
    triggered_by: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    # Why it was started, in the words of whoever did (core.run_reason). Never logged.
    reason: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    # Records of the execution's finished jobs (completed or deduplicated), added in the
    # commit that finishes each job (JobStore): what the source fetched, what reached the
    # destination, what steps dropped, and what content dedup dropped. A failed job's
    # records are not counted (a retry would count them twice). None for executions from
    # before these columns: their counts were never kept.
    records_in: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True, default=0)
    records_out: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True, default=0)
    records_skipped: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True, default=0)
    records_deduplicated: Mapped[Optional[int]] = mapped_column(
        BigInteger, nullable=True, default=0
    )
    # Records set aside with on_error="keep" (FailedRecord) and not run again since. Not in
    # records_in: the job that runs one again counts it, as a failed job's retry does.
    records_failed: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True, default=0)

    jobs: Mapped[List["Job"]] = relationship(
        "Job", back_populates="execution", cascade="all, delete-orphan"
    )

    def public_params(self) -> Dict[str, Any]:
        """The runtime params as the API shows them: pushed records as their count."""
        params = dict(self.runtime_params or {})
        if self.records_count is not None:
            params[RECORDS_PARAM] = {"count": self.records_count}
        return params

    def record_counts(self) -> Dict[str, Optional[int]]:
        """The records rollup, as every route shows it (None: not kept for this execution)."""
        return {
            "records_in": self.records_in,
            "records_out": self.records_out,
            "records_skipped": self.records_skipped,
            "records_deduplicated": self.records_deduplicated,
            "records_failed": self.records_failed,
        }

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {**self.summary_dict(), "runtime_params": self.public_params()}

    def summary_dict(self) -> Dict[str, Any]:
        """:meth:`to_dict` without ``runtime_params``: a list of executions does not load
        the deferred column (a push run's params can be large)."""
        return {
            "execution_id": self.execution_id,
            "pipeline_name": self.pipeline_name,
            "state": self.state,
            "total_jobs": self.total_jobs,
            "jobs_dispatched": self.jobs_dispatched,
            "jobs_completed": self.jobs_completed,
            "jobs_failed": self.jobs_failed,
            "deduplicated_jobs": self.deduplicated_jobs or 0,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "idle_periods": self.idle_periods or [],
            "error_message": self.error_message,
            "rate_limit": self.rate_limit,
            "record_rate_limit": self.record_rate_limit,
            "rate_limit_changed_at": (
                self.rate_limit_changed_at.isoformat() if self.rate_limit_changed_at else None
            ),
            "no_data": bool(self.no_data),
            "parent_execution_id": self.parent_execution_id,
            "depth": self.depth or 0,
            "mode": self.mode,
            "triggered_by": self.triggered_by,
            "reason": self.reason,
            "plan_complete": bool(self.plan_complete),
            **self.record_counts(),
            "hooks_fired_at": self.hooks_fired_at.isoformat() if self.hooks_fired_at else None,
            "hook_error": self.hook_error,
            "hooks_finished_at": (
                self.hooks_finished_at.isoformat() if self.hooks_finished_at else None
            ),
        }


#: The longest name of a rate bucket (``rate_limit_state.pipeline_name``).
BUCKET_KEY_LENGTH = 255


class RateLimitState(Base):
    """
    Rate limiter token bucket state.

    One token bucket per execution (keyed ``<pipeline>:<execution_id>``, see
    ``token_bucket.execution_bucket_key``; the column keeps its historical name), so
    concurrent executions of a pipeline don't share a rate. Deleted when the execution ends.
    """

    __tablename__ = "rate_limit_state"

    pipeline_name: Mapped[str] = mapped_column(String(BUCKET_KEY_LENGTH), primary_key=True)
    tokens: Mapped[float] = mapped_column(Float, nullable=False)
    max_tokens: Mapped[float] = mapped_column(Float, nullable=False)
    refill_rate: Mapped[float] = mapped_column(Float, nullable=False)
    last_update: Mapped[datetime] = mapped_column(DateTime, nullable=False)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "pipeline_name": self.pipeline_name,
            "tokens": self.tokens,
            "max_tokens": self.max_tokens,
            "refill_rate": self.refill_rate,
            "last_update": self.last_update.isoformat() if self.last_update else None,
        }


class Job(Base):
    """
    Job record for pipeline execution.

    Stores job payload for dispatch and tracking data for progress.
    """

    __tablename__ = "jobs"

    job_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    execution_id: Mapped[str] = mapped_column(
        String(255), ForeignKey("executions.execution_id"), nullable=False, index=True
    )

    job_payload: Mapped[Dict[str, Any]] = mapped_column(JSON, nullable=False)
    batch_number: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    # State tracking: pending -> dispatched (message sent) -> running (a worker
    # claimed it) -> completed | failed | deduplicated
    state: Mapped[str] = mapped_column(String(50), nullable=False, index=True)
    # Times a worker has claimed (started) this job; caps lease re-dispatch.
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    # Which delivery owns the running job: a token the worker's claim writes. The
    # heartbeat and every later write by that worker require it, so a worker whose
    # lease expired (and whose job another worker claimed, or a cancel took) cannot
    # overwrite the row. None until the first claim. An unstarted job may hold a "b:"
    # marker that reserves a dispatch budget (store/rate_budget.py): its claim spends it.
    claimed_by: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    # A job_retry retry scheduled by the worker: the job is pending but not dispatched
    # before this time. None for every other job.
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # Parked by its record rate limit (worker/parking.py): the job's transformed records,
    # its runtime params and the start requests it made, saved once by the delivery that
    # first parked it (deferred: loaded only by the delivery that resumes it), and how
    # many of those records were sent. Both None for every other job.
    parked_records: Mapped[Optional[Dict[str, Any]]] = mapped_column(
        JSON, nullable=True, deferred=True
    )
    parked_sent: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    # Worker results
    processed_records: Mapped[int] = mapped_column(Integer, default=0)
    error_message: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    error_traceback: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    stats: Mapped[Optional[Dict[str, Any]]] = mapped_column(JSON, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        nullable=False,
    )
    # On the database's clock, whichever write changes the row: the lease sweep takes a
    # running job whose updated_at is old for a dead worker's.
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, default=utc_now(), onupdate=utc_now()
    )
    dispatched_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)

    execution: Mapped["Execution"] = relationship("Execution", back_populates="jobs")

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {**self.summary_dict(), "job_payload": self.job_payload}

    def summary_dict(self) -> Dict[str, Any]:
        """:meth:`to_dict` without ``job_payload``: a push job's payload holds its
        records, which the history sync never needs or sends."""
        return {
            "job_id": self.job_id,
            "execution_id": self.execution_id,
            "state": self.state,
            "batch_number": self.batch_number,
            "attempts": self.attempts,
            "next_attempt_at": self.next_attempt_at.isoformat() if self.next_attempt_at else None,
            "processed_records": self.processed_records,
            "parked_sent": self.parked_sent,
            "error_message": self.error_message,
            "error_traceback": self.error_traceback,
            "stats": self.stats,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "dispatched_at": self.dispatched_at.isoformat() if self.dispatched_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
        }


Index("ix_jobs_page", Job.execution_id, Job.created_at, Job.job_id).ddl_if(dialect="postgresql")
Index("ix_jobs_execution_state", Job.execution_id, Job.state)
Index(
    "ix_jobs_execution_parked",
    Job.execution_id,
    Job.state,
    Job.parked_sent,
    postgresql_where=Job.parked_sent.is_not(None),
).ddl_if(dialect="postgresql")
Index(
    "ix_jobs_pending_dispatch",
    Job.execution_id,
    Job.parked_sent.is_(None),
    Job.batch_number,
    Job.created_at,
    postgresql_where=Job.state == JobState.PENDING,
).ddl_if(dialect="postgresql")
Index(
    "ix_jobs_pending_retry",
    Job.execution_id,
    Job.next_attempt_at,
    postgresql_where=(
        (Job.state == JobState.PENDING)
        & Job.parked_sent.is_(None)
        & Job.next_attempt_at.is_not(None)
    ),
).ddl_if(dialect="postgresql")


class DLQJob(Base):
    """
    Dead Letter Queue job for scheduled reflow.

    Stores jobs from external services to be processed at a scheduled time.
    """

    __tablename__ = "dlq_jobs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_payload: Mapped[Dict[str, Any]] = mapped_column(JSON, nullable=False)
    pipeline_name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    scheduled_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    delay_minutes: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(50), default=DLQStatus.PENDING, index=True)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, default=5)
    # The limits its run starts with (None: the pipeline's own; 0: no limit), and why.
    rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    record_rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        onupdate=host_now,
        nullable=False,
    )
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    execution_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "id": self.id,
            "job_payload": self.job_payload,
            "pipeline_name": self.pipeline_name,
            "scheduled_at": self.scheduled_at.isoformat() if self.scheduled_at else None,
            "delay_minutes": self.delay_minutes,
            "status": self.status,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "rate_limit": self.rate_limit,
            "record_rate_limit": self.record_rate_limit,
            "reason": self.reason,
            "error_message": self.error_message,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "processed_at": self.processed_at.isoformat() if self.processed_at else None,
            "execution_id": self.execution_id,
        }


class DLQJobArchive(Base):
    """
    Archived permanently failed DLQ jobs.

    Jobs are moved here after exceeding max_retries for historical tracking.
    """

    __tablename__ = "dlq_jobs_archive"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    job_payload: Mapped[Dict[str, Any]] = mapped_column(JSON, nullable=False)
    pipeline_name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    delay_minutes: Mapped[int] = mapped_column(Integer, nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, nullable=False)
    # The limits its run starts with (None: the pipeline's own; 0: no limit), and why.
    rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    record_rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    archived_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        nullable=False,
    )

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "id": self.id,
            "job_payload": self.job_payload,
            "pipeline_name": self.pipeline_name,
            "delay_minutes": self.delay_minutes,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "rate_limit": self.rate_limit,
            "record_rate_limit": self.record_rate_limit,
            "reason": self.reason,
            "error_message": self.error_message,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "archived_at": self.archived_at.isoformat() if self.archived_at else None,
        }


class ProcessedRecord(Base):
    """Per-record ledger for worker-side deduplication.

    One row per record sent with enable_duplicate_records=False, keyed by the raw
    SHA256 of ``compute_record_hash``. The worker claims a job's hashes in bulk
    (INSERT ... ON CONFLICT DO NOTHING) before sending and drops the records
    another job already holds. Kept lean on purpose — a 4M-record run is 4M rows
    for the retention window; the content dedup sweeper purges them in chunks.
    """

    __tablename__ = "processed_records"

    record_hash: Mapped[bytes] = mapped_column(LargeBinary(32), primary_key=True)
    job_id: Mapped[str] = mapped_column(String(36), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        nullable=False,
        index=True,
    )


class FailedRecord(Base):
    """A record that a per-record step failed on and its job went on without
    (``on_error="keep"``).

    Written by the worker with the outcome of the job that sent the others. Running it again
    (``/retry-failed-records``) puts it in a new job, ``retry_job_id``; it waits again when that
    job is cancelled before it sent anything (``store.failed_rows``).
    """

    __tablename__ = "failed_records"

    job_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    # Its place among the records the job fetched.
    position: Mapped[int] = mapped_column(Integer, primary_key=True)
    execution_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    # What the pipeline's record_key calls it ("order_id 123"); None without one.
    record_key: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    transformation: Mapped[str] = mapped_column(StorableText, nullable=False)
    error_type: Mapped[str] = mapped_column(StorableText, nullable=False)
    error_message: Mapped[str] = mapped_column(StorableText, nullable=False)
    # As the source gave it. Deferred: no list of failed records shows it.
    record: Mapped[Optional[Any]] = mapped_column(
        JSON(none_as_null=True), nullable=True, deferred=True
    )
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utc_now())
    retry_job_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)

    def to_dict(self) -> Dict[str, Any]:
        """The row without the record."""
        return {
            "job_id": self.job_id,
            "position": self.position,
            "record_key": self.record_key,
            "transformation": self.transformation,
            "error_type": self.error_type,
            "error_message": self.error_message,
            "created_at": self.created_at.isoformat(),
            "retry_job_id": self.retry_job_id,
        }


class PipelineStart(Base):
    """A child run one job asked for with ``start_pipeline`` / ``pipeline_destination``.

    Written by the worker in the transaction that marks the job ``completed``, so a job
    that failed or was dropped leaves none. ``execution_id`` is the child's, derived from
    the job and the request (``core.pipeline_starts.child_execution_id``): the same job
    asking again inserts nothing. The manager's poller creates the execution and marks
    the row ``started`` in one commit, or ``failed`` with the error.
    """

    __tablename__ = "pipeline_starts"

    execution_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    parent_execution_id: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    parent_job_id: Mapped[str] = mapped_column(String(255), nullable=False)
    pipeline_name: Mapped[str] = mapped_column(String(255), nullable=False)
    params: Mapped[Dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    # The pushed records for a PushPipeline target; None for any other pipeline. Cleared
    # once the child's plan is saved (its jobs carry them), with records_count left.
    records: Mapped[Optional[List[Any]]] = mapped_column(JSON, nullable=True)
    records_count: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    rate_limit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    depth: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default=PipelineStartStatus.PENDING, index=True
    )
    error: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        nullable=False,
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # The asking job's span (W3C): the child run's plan span links to it. None untraced.
    traceparent: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    # Set on insert and on every change (pending -> started | failed), on the database's
    # clock: a reader of the rows changed since a point sees a start again once it has
    # started or failed. ``onupdate`` covers the poller's writes, the default the
    # worker's insert. Older rows are backfilled by the migration that adds it.
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, default=utc_now(), onupdate=utc_now()
    )

    def to_dict(self) -> Dict[str, Any]:
        """The row without its records (they can be large): their count instead."""
        count = self.records_count
        if count is None and self.records is not None:
            count = len(self.records)  # not started yet
        return self.summary_dict(count)

    def summary_dict(self, records: Optional[int]) -> Dict[str, Any]:
        """:meth:`to_dict` with the records' count given (read as ``json_array_length``
        by a reader that leaves the records unloaded)."""
        return {
            "execution_id": self.execution_id,
            "parent_execution_id": self.parent_execution_id,
            "parent_job_id": self.parent_job_id,
            "pipeline_name": self.pipeline_name,
            "params": self.params,
            "records": records,
            "rate_limit": self.rate_limit,
            "depth": self.depth,
            "status": self.status,
            "error": self.error,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class PipelineSchedule(Base):
    """
    Persistent cron schedule state for one named schedule of a pipeline.

    A pipeline may declare several named schedules (different cron + params);
    each gets its own row, keyed by (pipeline_name, schedule_name). The
    scheduler reads next_run_at on every poll and fires an execution with
    that row's runtime_params when it has elapsed.

    A manual run (POST /run) leaves every schedule as it was.

    ``enabled`` and ``paused`` are two different switches. ``enabled`` says the
    schedule is still declared in code: the startup sync owns it and sets it again
    on every start. ``paused`` is set through the API (``POST /schedules/.../pause``)
    and only through it, so it survives restarts. A schedule fires only while it is
    enabled and not paused; a manual ``/run`` works either way.
    """

    __tablename__ = "pipeline_schedules"

    pipeline_name: Mapped[str] = mapped_column(String(255), primary_key=True)
    schedule_name: Mapped[str] = mapped_column(String(255), primary_key=True)
    cron_expression: Mapped[str] = mapped_column(String(255), nullable=False)
    runtime_params: Mapped[Dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict)
    next_run_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    last_triggered_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    last_execution_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    # Stored as string to avoid SQLAlchemy Boolean portability quirks
    enabled: Mapped[str] = mapped_column(String(10), default=ScheduleEnabled.TRUE, nullable=False)
    paused: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    paused_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    paused_reason: Mapped[Optional[str]] = mapped_column(StorableText, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime,
        default=host_now,
        onupdate=host_now,
        nullable=False,
    )

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "pipeline_name": self.pipeline_name,
            "schedule_name": self.schedule_name,
            "cron_expression": self.cron_expression,
            "runtime_params": self.runtime_params,
            "next_run_at": self.next_run_at.isoformat() if self.next_run_at else None,
            "last_triggered_at": (
                self.last_triggered_at.isoformat() if self.last_triggered_at else None
            ),
            "last_execution_id": self.last_execution_id,
            "enabled": self.enabled == ScheduleEnabled.TRUE,
            "paused": bool(self.paused),
            "paused_at": self.paused_at.isoformat() if self.paused_at else None,
            "paused_reason": self.paused_reason,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }


class WorkerProcess(Base):
    """A worker process (distributed mode): what it holds now, written by the worker
    itself every ``heartbeat_seconds`` (``worker/presence.py``) and read by the
    manager's ``GET /system/health``.

    A worker that drains marks itself ``stopped_at``; one that was killed just stops
    beating, and the reader calls it stale after three missed beats of its own
    interval. Rows not beaten for a day are deleted by the next worker that starts.
    """

    __tablename__ = "worker_processes"

    worker_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    hostname: Mapped[str] = mapped_column(String(255), nullable=False)
    pid: Mapped[int] = mapped_column(Integer, nullable=False)
    version: Mapped[str] = mapped_column(String(64), nullable=False)
    heartbeat_seconds: Mapped[float] = mapped_column(Float, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    heartbeat_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, index=True)
    stopped_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    # The reflow.jobs partitions the consumer group gave it at the last beat.
    partitions: Mapped[List[int]] = mapped_column(JSON, nullable=False, default=list)
    current_job_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    current_execution_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    # Deliveries by outcome (``JobOutcome`` values: completed, failed, redelivered, ...).
    job_outcomes: Mapped[Dict[str, int]] = mapped_column(JSON, nullable=False, default=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "worker_id": self.worker_id,
            "hostname": self.hostname,
            "pid": self.pid,
            "version": self.version,
            "heartbeat_seconds": self.heartbeat_seconds,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "heartbeat_at": self.heartbeat_at.isoformat() if self.heartbeat_at else None,
            "stopped_at": self.stopped_at.isoformat() if self.stopped_at else None,
            "partitions": list(self.partitions or []),
            "current_job_id": self.current_job_id,
            "current_execution_id": self.current_execution_id,
            "job_outcomes": dict(self.job_outcomes or {}),
        }


class AnalyticsSyncState(Base):
    """How far the history sync (``reflow_manager/analytics_sync.py``) has copied one
    stream to ClickHouse, and the batch it is sending.

    One row per stream (``executions``, ``jobs``, ``pipeline_starts``), keyed on the
    stream's ``(time, id)``: every row at or before ``watermark_ts``/``watermark_id`` is in
    ClickHouse. ``pending_ids`` is the batch being sent, written before the insert: after
    a crash the same rows go again with the same ``pending_token``, and ClickHouse drops
    the second copy. The ``lease`` row's ``owner``/``heartbeat_at`` say which manager
    copies (not an advisory lock: a killed pod's session lock outlives it).
    """

    __tablename__ = "analytics_sync_state"

    stream: Mapped[str] = mapped_column(String(32), primary_key=True)
    watermark_ts: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    watermark_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    pending_ids: Mapped[Optional[List[str]]] = mapped_column(JSON, nullable=True)
    pending_to_ts: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    pending_to_id: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    pending_token: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    owner: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    synced_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    #: On the lease row: the sync's last failure (its type and stream, never a message),
    #: cleared by the next tick that copies every stream. Read by ``/analytics/status``.
    last_error_type: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    last_error_stream: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    last_error_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)


class JobRecordChunk(Base):
    """One bounded range of a parked job. The key supports seeking by record offset."""

    __tablename__ = "job_record_chunks"

    job_id: Mapped[str] = mapped_column(
        String(255), ForeignKey("jobs.job_id", ondelete="CASCADE"), primary_key=True
    )
    first_record: Mapped[int] = mapped_column(Integer, primary_key=True)
    records: Mapped[List[Any]] = mapped_column(JSON, nullable=False)
