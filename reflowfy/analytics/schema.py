"""The history tables in ClickHouse: written by ``reflowfy analytics init``, or printed
for a DBA to run (``--print-sql``).

Versioned and idempotent: ``<db>.schema_migrations`` records each version applied, and
every statement is ``IF NOT EXISTS``. A replicated cluster (``CLICKHOUSE_CLUSTER``) gets
``ON CLUSTER`` DDL and the ``Replicated`` engines, one shard (each replica holds every
row). Retention is each table's TTL; ``init`` moves it to ``ANALYTICS_RETENTION_DAYS``
when that changed.

Every table the sync writes keeps the last 1000 insert tokens
(``non_replicated_deduplication_window``): on a single node ClickHouse ignores
``insert_deduplication_token`` without it, and a batch resent after a crash would be
stored twice (and counted twice by the hourly rollup).
"""

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from reflowfy.analytics.client import HistoryClient
from reflowfy.analytics.settings import AnalyticsSettings

#: The tables the sync writes, by stream, and the columns it fills (in order).
EXECUTION_COLUMNS: Tuple[str, ...] = (
    "execution_id",
    "pipeline_name",
    "state",
    "triggered_by",
    "mode",
    "parent_execution_id",
    "depth",
    "no_data",
    "total_jobs",
    "jobs_completed",
    "jobs_failed",
    "jobs_deduplicated",
    "jobs_cancelled",
    "jobs_skipped",
    "records_in",
    "records_out",
    "records_skipped",
    "records_deduplicated",
    "rate_limit",
    "record_rate_limit",
    "error_message",
    "hook_error",
    "params_redacted",
    "created_at",
    "started_at",
    "completed_at",
)
JOB_COLUMNS: Tuple[str, ...] = (
    "job_id",
    "execution_id",
    "pipeline_name",
    "outcome",
    "state",
    "error_type",
    "error_message",
    "error_traceback",
    "batch_number",
    "attempts",
    "retry_count",
    "depth",
    "records_input",
    "records_output",
    "records_skipped",
    "records_deduplicated",
    "destinations",
    "destinations_failed_optional",
    "destination_type",
    "duration_ms",
    "destination_write_ms",
    "step_retries",
    "error_history",
    "skip_reason",
    "skip_reasons",
    "started_pipelines",
    "created_at",
    "dispatched_at",
    "completed_at",
)
STEP_COLUMNS: Tuple[str, ...] = (
    "job_id",
    "execution_id",
    "pipeline_name",
    "step_index",
    "step_name",
    "mode",
    "concurrency",
    "duration_ms",
    "records_in",
    "records_out",
    "records_skipped",
    "skip_reasons",
    "completed_at",
)
START_COLUMNS: Tuple[str, ...] = (
    "child_execution_id",
    "parent_execution_id",
    "parent_job_id",
    "target",
    "status",
    "records",
    "depth",
    "rate_limit",
    "error",
    "created_at",
    "started_at",
    "updated_at",
)

#: Every table this version creates, in creation order (the view after its target).
TABLES: Tuple[str, ...] = (
    "schema_migrations",
    "executions",
    "job_outcomes",
    "job_steps",
    "pipeline_starts",
    "pipeline_hourly",
    "pipeline_hourly_mv",
)
#: The tables with a retention TTL, and the column it counts from.
TTL_COLUMNS: Dict[str, str] = {
    "executions": "completed_at",
    "job_outcomes": "completed_at",
    "job_steps": "completed_at",
    "pipeline_starts": "created_at",
    "pipeline_hourly": "hour",
}
DEDUP_WINDOW = 1000

_TS = "DateTime64(3, 'UTC')"

#: Version -> statements. Placeholders: {db}, {on_cluster}, {settings}, {ttl_days} and
#: {engine:<Name>[:<args>]} for an engine that becomes Replicated<Name> on a cluster.
MIGRATIONS: Dict[int, List[str]] = {
    1: [
        """CREATE TABLE IF NOT EXISTS {db}.executions{on_cluster} (
    execution_id String,
    pipeline_name LowCardinality(String),
    state LowCardinality(String),
    triggered_by LowCardinality(String),
    mode LowCardinality(String),
    parent_execution_id String,
    depth UInt8,
    no_data Bool,
    total_jobs UInt32,
    jobs_completed UInt32,
    jobs_failed UInt32,
    jobs_deduplicated UInt32,
    jobs_cancelled UInt32,
    jobs_skipped UInt32,
    records_in UInt64,
    records_out UInt64,
    records_skipped UInt64,
    records_deduplicated UInt64,
    rate_limit Nullable(Float64),
    record_rate_limit Nullable(Float64),
    error_message String CODEC(ZSTD(3)),
    hook_error String CODEC(ZSTD(3)),
    params_redacted String CODEC(ZSTD(3)),
    created_at {ts},
    started_at Nullable({ts}),
    completed_at {ts},
    synced_at {ts} DEFAULT now64(3)
)
ENGINE = {engine:ReplacingMergeTree:synced_at}
PARTITION BY toYYYYMM(created_at)
ORDER BY (pipeline_name, created_at, execution_id)
TTL toDateTime(completed_at) + INTERVAL {ttl_days} DAY
{settings}""",
        """CREATE TABLE IF NOT EXISTS {db}.job_outcomes{on_cluster} (
    job_id String,
    execution_id String,
    pipeline_name LowCardinality(String),
    outcome LowCardinality(String),
    state LowCardinality(String),
    error_type LowCardinality(String),
    error_message String CODEC(ZSTD(3)),
    error_traceback String CODEC(ZSTD(3)),
    batch_number UInt32,
    attempts UInt16,
    retry_count UInt16,
    depth UInt8,
    records_input UInt64,
    records_output UInt64,
    records_skipped UInt64,
    records_deduplicated UInt64,
    destinations UInt16,
    destinations_failed_optional UInt16,
    destination_type LowCardinality(String),
    duration_ms Float64,
    destination_write_ms Float64,
    step_retries Map(LowCardinality(String), UInt32),
    error_history Array(Tuple(type String, message String, at Nullable({ts}))),
    skip_reason String,
    skip_reasons Map(String, UInt64),
    started_pipelines Map(LowCardinality(String), UInt32),
    created_at {ts},
    dispatched_at Nullable({ts}),
    completed_at {ts},
    synced_at {ts} DEFAULT now64(3),
    INDEX idx_execution execution_id TYPE bloom_filter GRANULARITY 4,
    INDEX idx_error_type error_type TYPE set(100) GRANULARITY 4
)
ENGINE = {engine:ReplacingMergeTree:synced_at}
PARTITION BY toYYYYMM(completed_at)
ORDER BY (pipeline_name, toStartOfHour(completed_at), job_id, completed_at)
TTL toDateTime(completed_at) + INTERVAL {ttl_days} DAY
{settings}""",
        """CREATE TABLE IF NOT EXISTS {db}.job_steps{on_cluster} (
    job_id String,
    execution_id String,
    pipeline_name LowCardinality(String),
    step_index UInt16,
    step_name LowCardinality(String),
    mode LowCardinality(String),
    concurrency Nullable(UInt16),
    duration_ms Float64,
    records_in UInt64,
    records_out UInt64,
    records_skipped UInt64,
    skip_reasons Map(String, UInt64),
    completed_at {ts},
    synced_at {ts} DEFAULT now64(3)
)
ENGINE = {engine:ReplacingMergeTree:synced_at}
PARTITION BY toYYYYMM(completed_at)
ORDER BY (pipeline_name, step_name, toStartOfHour(completed_at), job_id, step_index, completed_at)
TTL toDateTime(completed_at) + INTERVAL {ttl_days} DAY
{settings}""",
        """CREATE TABLE IF NOT EXISTS {db}.pipeline_starts{on_cluster} (
    child_execution_id String,
    parent_execution_id String,
    parent_job_id String,
    target LowCardinality(String),
    status LowCardinality(String),
    records UInt32,
    depth UInt8,
    rate_limit Nullable(Float64),
    error String CODEC(ZSTD(3)),
    created_at {ts},
    started_at Nullable({ts}),
    updated_at {ts},
    synced_at {ts} DEFAULT now64(3)
)
ENGINE = {engine:ReplacingMergeTree:updated_at}
ORDER BY (parent_execution_id, child_execution_id)
TTL toDateTime(created_at) + INTERVAL {ttl_days} DAY
{settings}""",
        """CREATE TABLE IF NOT EXISTS {db}.pipeline_hourly{on_cluster} (
    pipeline_name LowCardinality(String),
    hour DateTime('UTC'),
    outcome LowCardinality(String),
    jobs AggregateFunction(count),
    records_output AggregateFunction(sum, UInt64),
    duration_ms AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), Float64)
)
ENGINE = {engine:AggregatingMergeTree}
PARTITION BY toYYYYMM(hour)
ORDER BY (pipeline_name, hour, outcome)
TTL hour + INTERVAL {ttl_days} DAY
{settings}""",
        """CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.pipeline_hourly_mv{on_cluster}
TO {db}.pipeline_hourly AS
SELECT
    pipeline_name,
    toStartOfHour(completed_at) AS hour,
    outcome,
    countState() AS jobs,
    sumState(records_output) AS records_output,
    quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_ms
FROM {db}.job_outcomes
GROUP BY pipeline_name, hour, outcome""",
    ],
}

_ENGINE = re.compile(r"\{engine:(\w+)(?::(\w+))?\}")
_TTL_DAYS = re.compile(r"(?:toIntervalDay\((\d+)\)|INTERVAL (\d+) DAY)")


def _engine(name: str, version: Optional[str], cluster: str) -> str:
    if not cluster:
        return f"{name}({version or ''})"
    args = ["'/clickhouse/tables/{shard}/{database}/{table}'", "'{replica}'"]
    if version:
        args.append(version)
    return f"Replicated{name}({', '.join(args)})"


def render(statement: str, settings: AnalyticsSettings) -> str:
    cluster = settings.cluster
    statement = _ENGINE.sub(lambda m: _engine(m.group(1), m.group(2), cluster), statement)
    window = (
        f"SETTINGS replicated_deduplication_window = {DEDUP_WINDOW}"
        if cluster
        else f"SETTINGS non_replicated_deduplication_window = {DEDUP_WINDOW}"
    )
    return (
        statement.replace("{db}", settings.database)
        .replace("{on_cluster}", f" ON CLUSTER {cluster}" if cluster else "")
        .replace("{settings}", window)
        .replace("{ttl_days}", str(settings.retention_days))
        .replace("{ts}", _TS)
    )


def _bootstrap(settings: AnalyticsSettings) -> List[str]:
    on_cluster = f" ON CLUSTER {settings.cluster}" if settings.cluster else ""
    return [
        f"CREATE DATABASE IF NOT EXISTS {settings.database}{on_cluster}",
        render(
            """CREATE TABLE IF NOT EXISTS {db}.schema_migrations{on_cluster} (
    version UInt32,
    applied_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = {engine:ReplacingMergeTree}
ORDER BY version""",
            settings,
        ),
    ]


def statements(settings: AnalyticsSettings) -> List[str]:
    """Everything ``init`` runs on an empty ClickHouse, in order (``--print-sql``)."""
    rendered = _bootstrap(settings)
    for version in sorted(MIGRATIONS):
        rendered += [render(s, settings) for s in MIGRATIONS[version]]
        rendered.append(
            f"INSERT INTO {settings.database}.schema_migrations (version) VALUES ({version})"
        )
    return rendered


def print_sql(settings: AnalyticsSettings) -> str:
    return ";\n\n".join(statements(settings)) + ";\n"


@dataclass
class InitResult:
    applied: List[int] = field(default_factory=list[int])
    retention_moved: List[str] = field(default_factory=list[str])


def applied_versions(client: HistoryClient, settings: AnalyticsSettings) -> List[int]:
    rows = client.query_rows(
        f"SELECT DISTINCT version FROM {settings.database}.schema_migrations ORDER BY version",
        {},
    )
    return [int(row[0]) for row in rows]


def init(client: HistoryClient, settings: AnalyticsSettings) -> InitResult:
    """Create the database and the tables a migration not yet applied adds, then move
    each table's TTL to the configured retention if it differs."""
    for statement in _bootstrap(settings):
        client.command(statement)
    result = InitResult()
    done = set(applied_versions(client, settings))
    for version in sorted(MIGRATIONS):
        if version in done:
            continue
        for statement in MIGRATIONS[version]:
            client.command(render(statement, settings))
        client.command(
            f"INSERT INTO {settings.database}.schema_migrations (version) VALUES ({version})"
        )
        result.applied.append(version)
    on_cluster = f" ON CLUSTER {settings.cluster}" if settings.cluster else ""
    for table, days in ttl_days(client, settings).items():
        if days != settings.retention_days:
            column = TTL_COLUMNS[table]
            moment = column if table == "pipeline_hourly" else f"toDateTime({column})"
            # Only new parts get the new TTL at once; existing ones on their next merge
            # (a full rewrite of 30 days of history is not what a setting change asks).
            client.command(
                f"ALTER TABLE {settings.database}.{table}{on_cluster} MODIFY TTL "
                f"{moment} + INTERVAL {settings.retention_days} DAY "
                f"SETTINGS materialize_ttl_after_modify = 0"
            )
            result.retention_moved.append(table)
    return result


def ttl_days(client: HistoryClient, settings: AnalyticsSettings) -> Dict[str, int]:
    """Each TTL table's retention in days, read from its definition."""
    rows = client.query_rows(
        "SELECT name, engine_full FROM system.tables WHERE database = {db:String}",
        {"db": settings.database},
    )
    found: Dict[str, int] = {}
    for name, engine_full in rows:
        match = _TTL_DAYS.search(str(engine_full))
        if name in TTL_COLUMNS and match:
            found[str(name)] = int(match.group(1) or match.group(2))
    return found


@dataclass
class Status:
    """What ``reflowfy analytics status`` reports."""

    server_version: str
    applied: List[int]
    missing_tables: List[str]
    without_dedup_window: List[str]
    retention_days: Dict[str, int]

    @property
    def ready(self) -> bool:
        latest = max(MIGRATIONS)
        return (
            latest in self.applied and not self.missing_tables and not self.without_dedup_window
        )


def status(client: HistoryClient, settings: AnalyticsSettings) -> Status:
    version = str(client.query_rows("SELECT version()", {})[0][0])
    rows = client.query_rows(
        "SELECT name, engine, engine_full FROM system.tables WHERE database = {db:String}",
        {"db": settings.database},
    )
    by_name = {str(name): (str(engine), str(full)) for name, engine, full in rows}
    applied = applied_versions(client, settings) if "schema_migrations" in by_name else []
    needs_window = [t for t in TTL_COLUMNS if t in by_name]
    without = [
        t
        for t in needs_window
        if not by_name[t][0].startswith("Replicated")
        and f"non_replicated_deduplication_window = {DEDUP_WINDOW}" not in by_name[t][1]
    ]
    return Status(
        server_version=version,
        applied=applied,
        missing_tables=[t for t in TABLES if t not in by_name],
        without_dedup_window=without,
        retention_days=ttl_days(client, settings) if by_name else {},
    )
