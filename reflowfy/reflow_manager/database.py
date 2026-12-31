"""Database connection and session management."""

import functools
import inspect
import logging
import re
import threading
import time
from typing import Any, Callable, Generator

from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.pool import QueuePool
from reflowfy.store.db_settings import database_url, sync_connect_args
from reflowfy.store.pool_settings import pool_settings
from reflowfy.store.models import Base

logger = logging.getLogger(__name__)


DATABASE_URL = database_url()

engine = create_engine(
    DATABASE_URL,
    poolclass=QueuePool,
    **pool_settings(5, 5),
    pool_pre_ping=True,  # Verify connections before using
    echo=False,  # Set to True for SQL query logging
    hide_parameters=True,  # an error quotes no run's params (credentials among them)
    # Make the server drop this process's sessions soon after it dies (see db_settings).
    connect_args=sync_connect_args(DATABASE_URL),
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def init_db(max_retries: int = 10, retry_delay: float = 2.0) -> None:
    """
    Initialize database tables and apply incremental column migrations.

    Retries the connection up to `max_retries` times to handle the race
    condition where the ReflowManager starts before PostgreSQL is ready.
    """
    last_err: Exception = RuntimeError("no attempts made")
    for attempt in range(1, max_retries + 1):
        try:
            _drop_old_schedules()
            Base.metadata.create_all(bind=engine)
            _apply_column_migrations()
            start_index_builder()
            return
        except Exception as exc:
            last_err = exc
            if attempt < max_retries:
                logger.warning(
                    "DB init attempt %d/%d failed (%s), retrying in %ss",
                    attempt,
                    max_retries,
                    exc,
                    retry_delay,
                    extra={"event": "db_connect_retry"},
                )
                time.sleep(retry_delay)
    raise RuntimeError(
        f"Database init failed after {max_retries} attempts: {last_err}"
    ) from last_err


def _drop_old_schedules() -> None:
    """Drop a ``pipeline_schedules`` table of 1.0.33 or older, for ``create_all`` to make.

    Its key was the pipeline alone; now it is (pipeline, schedule). Every schedule query
    failed on it. Its rows come from the pipelines' code, which the scheduler's start reads.
    """
    from sqlalchemy import inspect

    inspector = inspect(engine)
    if not inspector.has_table("pipeline_schedules"):
        return
    if any(c["name"] == "schedule_name" for c in inspector.get_columns("pipeline_schedules")):
        return
    with engine.begin() as conn:
        conn.execute(text(f"SET LOCAL lock_timeout = '{MIGRATION_LOCK_TIMEOUT}'"))
        conn.execute(text("DROP TABLE pipeline_schedules"))
    logger.warning(
        "Replaced the pipeline_schedules table of an older version; the schedules are "
        "read again from the pipelines",
        extra={"event": "schedules_table_replaced"},
    )


# How long one migration statement may wait for a table lock before giving up.
MIGRATION_LOCK_TIMEOUT = "5s"
_ADD_COLUMN = re.compile(r"ALTER TABLE (\w+) ADD COLUMN IF NOT EXISTS (\w+)", re.IGNORECASE)


def _apply_column_migrations() -> None:
    """Add new columns to existing tables without dropping data.

    Startup must never queue behind another session. ``ALTER TABLE`` takes an exclusive
    lock even when ``IF NOT EXISTS`` finds nothing to do, so one session left open by a
    killed process used to hang every restart — the replacement of a manager killed
    mid-plan sat at "Waiting for application startup" for 10+ minutes. So a column that
    already exists is skipped without touching the table, and every statement that does
    run gives up after ``MIGRATION_LOCK_TIMEOUT`` instead of waiting.
    """
    from sqlalchemy import inspect

    migrations = [
        # Store the full worker traceback alongside the error summary
        "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS error_traceback TEXT",
        # How many jobs were skipped by content-hash deduplication
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS deduplicated_jobs INTEGER DEFAULT 0",
        # Persist the /run rate_limit override so resume_execution can reuse it
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS rate_limit DOUBLE PRECISION",
        # Records per minute (record_rate_limit): the /run override or what planning resolved
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS record_rate_limit DOUBLE PRECISION",
        # When PATCH /executions/{id}/rate-limit last changed a rate mid-run
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS rate_limit_changed_at TIMESTAMP",
        # Worker claims per job; bounds re-dispatch of jobs whose worker was lost
        "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0",
        # Dispatch-loop ownership lease (one loop per execution, takeover when stale)
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS driver_id VARCHAR(255)",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS driver_heartbeat_at TIMESTAMP",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS distributed_plan BOOLEAN",
        # Planning finished: False while the manager saves the jobs, True once all are saved
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS plan_complete BOOLEAN NOT NULL "
        "DEFAULT FALSE",
        # Completed with nothing to move (no jobs planned, or no record fetched)
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS no_data BOOLEAN NOT NULL DEFAULT FALSE",
        # The delivery that owns a running job (fences a worker whose lease expired)
        "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS claimed_by VARCHAR(64)",
        # job_retry: a retried job is pending but not dispatched before this time
        "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMP",
        # Parked by the record rate limit: the records to resume from, and how many were sent
        "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS parked_records JSON",
        "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS parked_sent INTEGER",
        # Lifecycle hooks: fired exactly once (claimed by setting hooks_fired_at), errors kept
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS hooks_fired_at TIMESTAMP",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS hook_error TEXT",
        # The claimed hook returned (or failed): a claim without it is a hook lost to a
        # manager that died while it ran (lifecycle.sweep_lost_hooks)
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS hooks_finished_at TIMESTAMP",
        # Chaining: the execution whose hook started this one
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS parent_execution_id VARCHAR(255)",
        # start_pipeline chains: how many pipelines deep this run is
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS depth INTEGER NOT NULL DEFAULT 0",
        # A started child's records are cleared once its plan is saved; their count stays
        "ALTER TABLE pipeline_starts ADD COLUMN IF NOT EXISTS records_count INTEGER",
        # A PushPipeline's records: their count, and the list only for an end-of-run hook
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS records_count INTEGER",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS pushed_records JSON",
        # How the planner dispatched the execution (local or distributed)
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS mode VARCHAR(20)",
        # What started the execution (store.states.ExecutionTrigger); NULL before the column
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS triggered_by VARCHAR(32)",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS started_at TIMESTAMP",
        # The times a run lay ended before a retry opened it again, and their sum
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS idle_periods JSON",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS idle_ms BIGINT",
        # Records of the finished jobs, rolled up as each job finishes. No default: rows
        # from before stay NULL ("not kept"); new executions start at 0 (the model's default)
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS records_in BIGINT",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS records_out BIGINT",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS records_skipped BIGINT",
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS records_deduplicated BIGINT",
        # Records set aside with on_error="keep" and not run again since
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS records_failed BIGINT",
        # Schedules paused through the API (POST /schedules/.../pause); the startup sync
        # leaves these alone, so a pause survives restarts
        "ALTER TABLE pipeline_schedules ADD COLUMN IF NOT EXISTS paused BOOLEAN NOT NULL "
        "DEFAULT FALSE",
        "ALTER TABLE pipeline_schedules ADD COLUMN IF NOT EXISTS paused_at TIMESTAMP",
        "ALTER TABLE pipeline_schedules ADD COLUMN IF NOT EXISTS paused_reason TEXT",
        # The pipeline's zone, whose clock the cron is on; the startup sync fills it
        "ALTER TABLE pipeline_schedules ADD COLUMN IF NOT EXISTS timezone VARCHAR(255)",
        # The history sync's last failure, on its lease row (GET /analytics/status)
        "ALTER TABLE analytics_sync_state ADD COLUMN IF NOT EXISTS last_error_type VARCHAR(255)",
        "ALTER TABLE analytics_sync_state ADD COLUMN IF NOT EXISTS last_error_stream VARCHAR(32)",
        "ALTER TABLE analytics_sync_state ADD COLUMN IF NOT EXISTS last_error_at TIMESTAMP",
        # When a child-run request last changed status (database clock); backfilled below
        "ALTER TABLE pipeline_starts ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP "
        "NOT NULL DEFAULT (timezone('UTC', statement_timestamp()))",
        # The span of the job that asked for a child run (observability.tracing)
        "ALTER TABLE pipeline_starts ADD COLUMN IF NOT EXISTS traceparent VARCHAR(64)",
        # Why a run was started, and the limits and reason a DLQ job starts its run with
        "ALTER TABLE executions ADD COLUMN IF NOT EXISTS reason TEXT",
        "ALTER TABLE dlq_jobs ADD COLUMN IF NOT EXISTS rate_limit DOUBLE PRECISION",
        "ALTER TABLE dlq_jobs ADD COLUMN IF NOT EXISTS record_rate_limit DOUBLE PRECISION",
        "ALTER TABLE dlq_jobs ADD COLUMN IF NOT EXISTS reason TEXT",
        "ALTER TABLE dlq_jobs_archive ADD COLUMN IF NOT EXISTS rate_limit DOUBLE PRECISION",
        "ALTER TABLE dlq_jobs_archive ADD COLUMN IF NOT EXISTS record_rate_limit DOUBLE PRECISION",
        "ALTER TABLE dlq_jobs_archive ADD COLUMN IF NOT EXISTS reason TEXT",
        # Bulk retention deletes leave dead tuples; vacuum at 2% instead of the 20% default
        "ALTER TABLE jobs SET (autovacuum_vacuum_scale_factor = 0.02, "
        "autovacuum_analyze_scale_factor = 0.02)",
        "ALTER TABLE executions SET (autovacuum_vacuum_scale_factor = 0.02, "
        "autovacuum_analyze_scale_factor = 0.02)",
        # One row per deduplicated record, swept after the retention window
        "ALTER TABLE processed_records SET (autovacuum_vacuum_scale_factor = 0.02, "
        "autovacuum_analyze_scale_factor = 0.02)",
    ]

    # Run in the same transaction as the ADD COLUMN, and only when it added the column:
    # rows from before it existed have nothing to recover.
    backfills = {
        ("executions", "hooks_finished_at"): (
            "UPDATE executions SET hooks_finished_at = hooks_fired_at "
            "WHERE hooks_fired_at IS NOT NULL"
        ),
        # An older version's plan was whole once it had saved the number of jobs: read as
        # cut short, a run in flight was failed and its remaining jobs cancelled.
        ("executions", "plan_complete"): (
            "UPDATE executions SET plan_complete = TRUE WHERE total_jobs > 0 AND EXISTS "
            "(SELECT 1 FROM jobs WHERE jobs.execution_id = executions.execution_id)"
        ),
        # The ADD COLUMN gave every older row the time of the migration: their last
        # change is when they were started or failed, else when they were asked for.
        ("pipeline_starts", "updated_at"): (
            "UPDATE pipeline_starts SET updated_at = coalesce(started_at, created_at)"
        ),
    }

    inspector = inspect(engine)
    tables = {m.group(1) for m in map(_ADD_COLUMN.match, migrations) if m}
    existing = {
        table: {column["name"] for column in inspector.get_columns(table)} for table in tables
    }
    for stmt in migrations:
        add_column = _ADD_COLUMN.match(stmt)
        if add_column and add_column.group(2) in existing.get(add_column.group(1), set()):
            continue  # already there: no lock needed, and the usual case on every restart
        try:
            with engine.begin() as conn:
                conn.execute(text(f"SET LOCAL lock_timeout = '{MIGRATION_LOCK_TIMEOUT}'"))
                conn.execute(text(stmt))
                if add_column:
                    backfill = backfills.get((add_column.group(1), add_column.group(2)))
                    if backfill:
                        conn.execute(text(backfill))
        except OperationalError:
            if add_column:
                raise  # a column the code needs is missing: init_db retries, then fails loudly
            # vacuum settings only tune performance; they run on a later restart
            logger.warning(
                "Skipping optional migration (table locked): %s",
                stmt,
                exc_info=True,
                extra={"event": "migration_skipped"},
            )


# Indexes added to tables that already hold data: name -> definition. Built by
# _create_missing_indexes, never in the migrations' transactions.
INDEXES = {
    "idx_executions_parent_execution_id": "ON executions(parent_execution_id)",
    # Retention sweeper filters on completed_at; partial index skips unfinished rows
    "idx_executions_completed_at": "ON executions(completed_at) WHERE completed_at IS NOT NULL",
    # /stats/overview?since= and /stats/errors read the jobs that finished in a range
    "idx_jobs_completed_at": "ON jobs(completed_at) WHERE completed_at IS NOT NULL",
    # /executions/{id}/stats reads one execution's jobs of the last 30 minutes, per poll
    "idx_jobs_execution_completed_at": (
        "ON jobs(execution_id, completed_at) WHERE completed_at IS NOT NULL"
    ),
    # GET /executions pages newest first, all executions or one pipeline's
    "idx_executions_created_at": "ON executions(created_at DESC, execution_id DESC)",
    "idx_executions_pipeline_created_at": (
        "ON executions(pipeline_name, created_at DESC, execution_id DESC)"
    ),
    # Child-run requests changed since a point, in a stable order (the history sync)
    "idx_pipeline_starts_updated_at": "ON pipeline_starts(updated_at, execution_id)",
    # The dispatch loop's counts and picks, and the job pages (store/models.py creates
    # these with a new table; the definitions are the same)
    "ix_jobs_page": "ON jobs(execution_id, created_at, job_id)",
    "ix_jobs_execution_state": "ON jobs(execution_id, state)",
    "ix_jobs_execution_parked": (
        "ON jobs(execution_id, state, parked_sent) WHERE parked_sent IS NOT NULL"
    ),
    "ix_jobs_pending_dispatch": (
        "ON jobs(execution_id, (parked_sent IS NULL), batch_number, created_at) "
        "WHERE state = 'pending'"
    ),
    "ix_jobs_pending_retry": (
        "ON jobs(execution_id, next_attempt_at) "
        "WHERE state = 'pending' AND parked_sent IS NULL AND next_attempt_at IS NOT NULL"
    ),
}

# Session advisory lock held by the one process building indexes ("reflowfy" + "idx")
INDEX_BUILD_LOCK = 0x7265666C6F696478
# How often a manager whose builder found the lock taken asks again
INDEX_BUILD_LOCK_POLL_SECONDS = 5.0


def start_index_builder() -> threading.Thread:
    """Build the missing indexes on a thread of their own: the manager serves meanwhile."""
    thread = threading.Thread(target=_create_missing_indexes, name="index-builder", daemon=True)
    thread.start()
    return thread


def _create_missing_indexes() -> None:
    """Build each index of ``INDEXES`` that is missing or INVALID, with
    ``CREATE INDEX CONCURRENTLY``.

    A plain ``CREATE INDEX`` holds a lock that blocks every write to the table until the
    build ends (on an upgrade with millions of jobs, minutes in which workers could not
    report), and ran in startup, so a liveness probe could kill the manager mid-build at
    every start. ``CONCURRENTLY`` lets reads and writes go on, but cannot run in a
    transaction (each build has an autocommit connection) and waits for every older
    transaction in the database, so it runs here, on its own thread, with no lock timeout:
    while it waits it blocks nothing but other DDL on the table.

    One process builds at a time, under a session advisory lock (a rollout's two managers
    would otherwise drop each other's builds in progress); the next waits for it and finds
    the indexes built. It waits by asking ``pg_try_advisory_lock`` every
    ``INDEX_BUILD_LOCK_POLL_SECONDS``, idle in between, never blocked in
    ``pg_advisory_lock``: a session blocked there is inside a statement, so it holds a
    snapshot, and the holder's ``CREATE INDEX CONCURRENTLY`` waits for every older snapshot.
    Each would wait on the other, through Python, where Postgres sees no deadlock. Under the lock an INVALID index is a build that died (a manager killed
    mid-build), which ``IF NOT EXISTS`` would keep for good, so it is dropped and built
    again. A build that fails is logged and left for a later start: an index only speeds
    reads up.
    """
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as lock:
            while not lock.execute(
                text("SELECT pg_try_advisory_lock(:key)"), {"key": INDEX_BUILD_LOCK}
            ).scalar():
                logger.debug(
                    "Another process is building indexes", extra={"event": "index_build_waiting"}
                )
                time.sleep(INDEX_BUILD_LOCK_POLL_SECONDS)
            try:
                found = lock.execute(
                    text(
                        "SELECT c.relname, i.indisvalid FROM pg_class c "
                        "JOIN pg_index i ON i.indexrelid = c.oid WHERE c.relname IN :names"
                    ).bindparams(bindparam("names", expanding=True)),
                    {"names": list(INDEXES)},
                ).all()
                valid = {str(name): bool(ok) for name, ok in found}
                for name, definition in INDEXES.items():
                    if not valid.get(name):
                        _build_index(name, definition, invalid=name in valid)
            finally:
                lock.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": INDEX_BUILD_LOCK})
    except Exception:
        logger.warning(
            "Indexes not checked this start", exc_info=True, extra={"event": "index_check_failed"}
        )


def _build_index(name: str, definition: str, invalid: bool) -> None:
    started = time.monotonic()
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            if invalid:  # left by a build that died
                conn.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {name}"))
            conn.execute(text(f"CREATE INDEX CONCURRENTLY {name} {definition}"))
    except Exception:
        logger.warning(
            "Index %s not built this start",
            name,
            exc_info=True,
            extra={"event": "index_build_skipped", "index": name},
        )
        return
    logger.info(
        "Built index %s",
        name,
        extra={
            "event": "index_built",
            "index": name,
            "rebuilt": invalid,
            "duration_seconds": round(time.monotonic() - started, 3),
        },
    )


def get_db() -> Generator[Session, None, None]:
    """
    Dependency to get database session.

    Yields:
        Database session

    Usage:
        @app.get("/endpoint")
        def endpoint(db: Session = Depends(get_db)):
            # Use db session
    """
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


class DBRoute(APIRoute):
    """The route class of every manager route: database work never holds up the service.

    A route that takes a session (``get_db``, directly or through its manager):

    - must be a plain ``def``, which FastAPI runs in its threadpool. An ``async def`` one
      ran its queries on the event loop, so one slow query stopped every request,
      ``/health`` included; declaring one is a ``TypeError`` at import;
    - gives its connection back in the handler's own thread. FastAPI closes the session
      only after the answer is encoded and sent, which needs another thread: with every
      thread waiting for a connection, the ten requests holding one never got it, and the
      manager stood still until the pool timed out.
    """

    def __init__(self, path: str, endpoint: Callable[..., Any], **kwargs: Any) -> None:
        is_async = inspect.iscoroutinefunction(endpoint)
        super().__init__(path, endpoint if is_async else _closing_session(endpoint), **kwargs)
        if is_async and _uses_db(self.dependant):
            raise TypeError(
                f"{endpoint.__name__} ({path}) uses the database: declare it with `def`, not "
                "`async def`, or its queries block the event loop"
            )


def _uses_db(dependant: Dependant) -> bool:
    return any(d.call is get_db or _uses_db(d) for d in dependant.dependencies)


def _closing_session(endpoint: Callable[..., Any]) -> Callable[..., Any]:
    """``endpoint``, closing the session it was given (or its manager's) when it returns."""

    @functools.wraps(endpoint)
    def run(*args: Any, **kwargs: Any) -> Any:
        try:
            return endpoint(*args, **kwargs)
        finally:
            for value in kwargs.values():
                session = value if isinstance(value, Session) else getattr(value, "db", None)
                if isinstance(session, Session):
                    session.close()

    return run
