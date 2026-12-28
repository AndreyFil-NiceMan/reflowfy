"""Prometheus metrics collection."""

from enum import Enum

from prometheus_client import Counter, Histogram, Gauge


class JobOutcome(str, Enum):
    """Every ``status`` label value of ``reflowfy_jobs_processed_total``.

    Dashboards and alerts query these strings, so a new outcome is added here.
    """

    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"  # SkipJob from the pipeline
    DEDUPLICATED = "deduplicated"  # every record already written by another job
    REDELIVERED = "redelivered"  # a second delivery of a job already claimed
    # It ran, but lost the job before saving its outcome: its lease expired and another
    # delivery claimed it, or the job was cancelled or failed by the lease sweep.
    SUPERSEDED = "superseded"
    # Its execution was cancelled before it ran.
    CANCELLED = "cancelled"
    # Its execution was paused before it ran: handed back to pending, sent again on resume.
    PAUSED = "paused"
    # It was sending under a record rate limit when its execution ended (cancelled or
    # failed): it stopped part way, and its row is cancelled.
    RECORD_RATE_STOPPED = "record_rate_stopped"
    # It sent a slice under a record rate limit and handed its worker back: the rest of
    # its records wait in the job row, and a later delivery sends on from there.
    PARKED = "parked"
    # Another running job holds some of its records (enable_duplicate_records=False): it sent
    # nothing, went back to pending and runs again once that job may have ended.
    DEDUP_WAITING = "dedup_waiting"
    RETRY_SCHEDULED = "retry_scheduled"  # failed; job_retry runs it again later
    LEASE_EXPIRED = "lease_expired"  # its worker vanished too often (manager side)
    INVALID = "invalid"  # a Kafka message that is not a job


jobs_processed_total = Counter(
    "reflowfy_jobs_processed_total",
    "Total number of jobs processed",
    ["pipeline", "status"],
)


def count_job(pipeline: str, outcome: JobOutcome, jobs: int = 1) -> None:
    """``jobs`` jobs of ``pipeline`` reached ``outcome``."""
    jobs_processed_total.labels(pipeline=pipeline, status=outcome.value).inc(jobs)


jobs_failed_total = Counter(
    "reflowfy_jobs_failed_total",
    "Total number of jobs failed",
    ["pipeline", "error_type"],
)

job_processing_duration_seconds = Histogram(
    "reflowfy_job_processing_duration_seconds",
    "Job processing duration in seconds",
    ["pipeline"],
    # Buckets extended well past the default 10s cap so p95/p99 stay accurate
    # for longer-running jobs.
    buckets=(0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600),
)

records_processed_total = Counter(
    "reflowfy_records_processed_total",
    "Total number of records processed",
    ["pipeline"],
)

records_skipped_total = Counter(
    "reflowfy_records_skipped_total",
    "Records a per-record transformation dropped with SkipRecord",
    ["pipeline", "transformation"],
)

records_failed_total = Counter(
    "reflowfy_records_failed_total",
    'Records a per-record transformation failed on and set aside (on_error="keep")',
    ["pipeline", "transformation"],
)

# A step (source fetch, transformation, destination send) retried a failed call
# in the job (its RetryConfig). step: "source:<Class>", the transformation's name,
# or "destination:<Class>" — names from code, never values.
step_retries_total = Counter(
    "reflowfy_step_retries_total",
    "Retries a step made inside a job after a failed call (RetryConfig)",
    ["pipeline", "step"],
)

# Sources read by the pipeline's own code in a job (source.fetch in a transformation or
# hook), not the job's main source. source: the class name.
source_fetches_total = Counter(
    "reflowfy_source_fetches_total",
    "Sources read by a pipeline's own code (source.fetch in a transformation or hook)",
    ["pipeline", "source"],
)

# Seconds a job's sends waited for its pipeline's record rate limit (record_rate_limit):
# tells a throttled run from a slow destination. Worker side, added once per job.
record_rate_wait_seconds_total = Counter(
    "reflowfy_record_rate_wait_seconds_total",
    "Seconds sends waited for the pipeline's record rate limit (records per minute)",
    ["pipeline"],
)


class StartOutcome:
    """Every ``status`` label value of ``reflowfy_pipeline_starts_total``."""

    REQUESTED = "requested"  # a job that asked for it completed (worker)
    DROPPED = "dropped"  # the job asked, then failed, was dropped or deduplicated (worker)
    STARTED = "started"  # by the manager's poller
    FAILED = "failed"  # the manager's poller could not start it


# Child runs asked for by start_pipeline / pipeline_destination. pipeline is the parent,
# target the child: both pipeline names, so the labels stay bounded.
pipeline_starts_total = Counter(
    "reflowfy_pipeline_starts_total",
    "Child pipeline runs asked for by a job (start_pipeline / pipeline_destination)",
    ["pipeline", "target", "status"],
)

records_deduplicated_total = Counter(
    "reflowfy_records_deduplicated_total",
    "Total number of records not sent because another job already sent them",
    ["pipeline"],
)

active_workers = Gauge(
    "reflowfy_active_workers",
    "Number of active workers",
)

pipeline_executions_total = Counter(
    "reflowfy_pipeline_executions_total",
    "Total number of pipeline executions",
    ["pipeline", "mode"],
)


class NoDataReason:
    """Every ``reason`` label value of ``reflowfy_executions_no_data_total``."""

    NO_JOBS = "no_jobs"  # the source planned none
    NO_RECORDS = "no_records"  # jobs ran, none fetched a record


executions_no_data_total = Counter(
    "reflowfy_executions_no_data_total",
    "Executions that completed with no data from their source",
    ["pipeline", "reason"],
)

# Observability self-metrics. The console's System page asks ClickHouse for these two by name.
LOGS_DROPPED = "reflowfy_logs_dropped_total"
DLQ_DEPTH = "reflowfy_dlq_depth"

logs_dropped_total = Counter(
    LOGS_DROPPED,
    "Log records that did not reach Elasticsearch (queue full, refused, or not sent)",
)

dlq_depth = Gauge(
    DLQ_DEPTH,
    "Number of jobs currently in the dead-letter queue",
)

# History sync to ClickHouse (ANALYTICS_ENABLED; reflow_manager/analytics_sync.py).
# stream: one of the sync's STREAMS; rows synced also has job_steps (copied with the jobs), and
# errors has schema (the tables are not ready).
analytics_rows_synced_total = Counter(
    "reflowfy_analytics_rows_synced_total",
    "History rows copied to ClickHouse",
    ["stream"],
)
analytics_sync_errors_total = Counter(
    "reflowfy_analytics_sync_errors_total",
    "History sync ticks that failed",
    ["stream"],
)
# How far behind the oldest row not yet copied is (0 when caught up): the one alert to set.
analytics_sync_lag_seconds = Gauge(
    "reflowfy_analytics_sync_lag_seconds",
    "Age of the oldest finished row not yet copied to ClickHouse",
    ["stream"],
)
# Rows Postgres purged or erased before they were copied (held past
# ANALYTICS_MAX_HOLD_HOURS, or a /retry-failed?force=true).
analytics_rows_dropped_total = Counter(
    "reflowfy_analytics_rows_dropped_total",
    "History rows lost before they reached ClickHouse",
    ["stream"],
)
# The /analytics/* routes' ClickHouse reads (analytics/queries.py); query: the statement's
# name (a fixed set), never a value.
analytics_query_seconds = Histogram(
    "reflowfy_analytics_query_seconds",
    "Time a history query took in ClickHouse",
    ["query"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
analytics_query_errors_total = Counter(
    "reflowfy_analytics_query_errors_total",
    "History queries ClickHouse did not answer",
    ["query"],
)
# The consoles following the executions live (GET /events on the manager), and what the one
# read they share costs Postgres each round (reflow_manager/live_feed.py).
live_streams = Gauge("reflowfy_live_streams", "Open live event streams")
live_feed_read_seconds = Histogram(
    "reflowfy_live_feed_read_seconds",
    "Time one round of the live feed took to read the executions",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)


class RecoveryResult:
    """Every ``result`` label value of ``reflowfy_dispatch_recoveries_total``."""

    CLAIMED = "claimed"  # an abandoned dispatch loop, taken over
    FAILED = "failed"  # taking one over raised
    PLAN_FAILED = "plan_failed"  # an abandoned plan, its run marked failed
    SCAN_FAILED = "scan_failed"  # the sweep itself raised


dispatch_recoveries = Counter(
    "reflowfy_dispatch_recoveries_total",
    "Online dispatch lease recovery attempts and scan failures",
    ["result"],
)
