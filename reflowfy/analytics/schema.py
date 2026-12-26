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
from dataclasses import dataclass, field, replace
from functools import lru_cache
from typing import Dict, Iterable, List, Mapping, Optional, Tuple

from reflowfy.analytics import telemetry
from reflowfy.analytics.client import HistoryClient
from reflowfy.analytics.settings import AnalyticsSettings

DEDUP_WINDOW = 1000

_TS = "DateTime64(3, 'UTC')"

_DATABASE = "CREATE DATABASE IF NOT EXISTS {db}{on_cluster}"
_VERSIONS = """CREATE TABLE IF NOT EXISTS {db}.schema_migrations{on_cluster} (
    version UInt32,
    applied_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = {engine:ReplacingMergeTree}
ORDER BY version"""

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
    # The trace of the job's last run, and of each failed run in error_history (beside it
    # by position; blank: not kept).
    2: [
        """ALTER TABLE {db}.job_outcomes{on_cluster}
    ADD COLUMN IF NOT EXISTS trace_id String,
    ADD COLUMN IF NOT EXISTS trace_kept Bool,
    ADD COLUMN IF NOT EXISTS error_trace_ids Array(String)""",
    ],
}

_TABLE = re.compile(r"TABLE (?:IF NOT EXISTS )?\{db\}\.(\w+)")
_COLUMN = re.compile(
    r"^    (?:ADD COLUMN IF NOT EXISTS )?([a-z_]+) (.+?)(?: (?:CODEC|DEFAULT).*)?,?$", re.MULTILINE
)
_ENGINE = re.compile(r"\{engine:(\w+)(?::(\w+))?\}")
_CREATED = re.compile(r"CREATE (?:TABLE|MATERIALIZED VIEW) IF NOT EXISTS \{db\}\.(\w+)")
_TTL_MOMENT = re.compile(r"^TTL (.+) \+ INTERVAL", re.MULTILINE)
_TTL_DAYS = re.compile(r"(?:toIntervalDay\((\d+)\)|INTERVAL (\d+) DAY)")


def column_types(table: str) -> Dict[str, str]:
    """Each column of ``table`` and its type, as the migrations declare them."""
    types: Dict[str, str] = {}
    for version in sorted(MIGRATIONS):
        for statement in MIGRATIONS[version]:
            named = _TABLE.search(statement)
            if named and named.group(1) == table:
                types.update(_COLUMN.findall(statement))
    return types


@lru_cache(maxsize=None)
def filled_columns(table: str) -> Tuple[str, ...]:
    """The columns of ``table`` the sync fills, in order: all but ClickHouse's own stamp."""
    return tuple(column for column in column_types(table) if column != "synced_at")


def _created(statements: Iterable[str]) -> Tuple[str, ...]:
    """The tables and views ``statements`` create, in order."""
    return tuple(name for statement in statements for name in _CREATED.findall(statement))


def _ttl_moments(statements: Iterable[str]) -> Dict[str, str]:
    """The tables of ``statements`` with a retention TTL, and the moment it counts from."""
    return {
        table: moment
        for statement in statements
        for table in _CREATED.findall(statement)
        for moment in _TTL_MOMENT.findall(statement)
    }


_HISTORY = [_VERSIONS, *(s for version in sorted(MIGRATIONS) for s in MIGRATIONS[version])]

#: Every table this version creates, in creation order.
TABLES = _created(_HISTORY)
#: The tables with a retention TTL, and the moment it counts from.
TTL_MOMENTS = _ttl_moments(_HISTORY)
TELEMETRY_TABLES = _created(telemetry.STATEMENTS)
TELEMETRY_TTL_MOMENTS = _ttl_moments(telemetry.STATEMENTS)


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
    return [render(_DATABASE, settings), render(_VERSIONS, settings)]


def _version(version: int, settings: AnalyticsSettings) -> List[str]:
    """What one version runs, and the record that it did."""
    recorded = f"INSERT INTO {{db}}.schema_migrations (version) VALUES ({version})"
    return [render(statement, settings) for statement in (*MIGRATIONS[version], recorded)]


def _telemetry_settings(settings: AnalyticsSettings) -> AnalyticsSettings:
    """``settings`` with the collector's database and retention in place of the history's."""
    return replace(
        settings,
        database=settings.telemetry_database,
        retention_days=settings.telemetry_retention_days,
    )


def _telemetry(settings: AnalyticsSettings) -> List[str]:
    """The collector's tables: no version of their own, every statement is ``IF NOT
    EXISTS``. None with telemetry off."""
    if not settings.telemetry:
        return []
    own = _telemetry_settings(settings)
    return [render(statement, own) for statement in (_DATABASE, *telemetry.STATEMENTS)]


def _after_bootstrap(settings: AnalyticsSettings, versions: Iterable[int]) -> List[str]:
    return [
        *(statement for version in versions for statement in _version(version, settings)),
        *_telemetry(settings),
    ]


def statements(settings: AnalyticsSettings) -> List[str]:
    """Everything ``init`` runs on an empty ClickHouse, in order (``--print-sql``)."""
    return _bootstrap(settings) + _after_bootstrap(settings, sorted(MIGRATIONS))


def print_sql(settings: AnalyticsSettings) -> str:
    return ";\n\n".join(statements(settings)) + ";\n"


@dataclass
class InitResult:
    applied: List[int] = field(default_factory=list[int])
    retention_moved: Dict[str, int] = field(default_factory=dict[str, int])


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
    done = set(applied_versions(client, settings))
    result = InitResult(applied=[version for version in sorted(MIGRATIONS) if version not in done])
    for statement in _after_bootstrap(settings, result.applied):
        client.command(statement)
    for kept, moments in _retentions(settings):
        for table, days in ttl_days(client, kept.database, moments).items():
            if days == kept.retention_days:
                continue
            # Only new parts get the new TTL at once; existing ones on their next merge
            # (a full rewrite of 30 days of history is not what a setting change asks).
            client.command(
                render(
                    f"ALTER TABLE {{db}}.{table}{{on_cluster}} MODIFY TTL "
                    f"{moments[table]} + INTERVAL {{ttl_days}} DAY "
                    f"SETTINGS materialize_ttl_after_modify = 0",
                    kept,
                )
            )
            result.retention_moved[table] = kept.retention_days
    return result


def _retentions(
    settings: AnalyticsSettings,
) -> List[Tuple[AnalyticsSettings, Mapping[str, str]]]:
    """Each database (its name and retention) and its TTL tables."""
    kept: List[Tuple[AnalyticsSettings, Mapping[str, str]]] = [(settings, TTL_MOMENTS)]
    if settings.telemetry:
        kept.append((_telemetry_settings(settings), TELEMETRY_TTL_MOMENTS))
    return kept


def ttl_days(client: HistoryClient, database: str, tables: Mapping[str, str]) -> Dict[str, int]:
    """The retention in days of each of ``tables``, read from its definition."""
    rows = client.query_rows(
        "SELECT name, engine_full FROM system.tables WHERE database = {db:String}",
        {"db": database},
    )
    found: Dict[str, int] = {}
    for name, engine_full in rows:
        match = _TTL_DAYS.search(str(engine_full))
        if name in tables and match:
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
    missing_telemetry: List[str]

    @property
    def pending(self) -> List[int]:
        return [version for version in sorted(MIGRATIONS) if version not in self.applied]

    @property
    def ready(self) -> bool:
        """Whether the sync can write. The telemetry tables are the collector's."""
        return not self.pending and not self.missing_tables and not self.without_dedup_window

    def problems(self) -> List[str]:
        """What keeps the sync from writing, each in a few words."""
        return [
            *self.missing_tables,
            *(f"{table} (no dedup window)" for table in self.without_dedup_window),
            *(f"version {version} not applied" for version in self.pending),
        ]


def status(client: HistoryClient, settings: AnalyticsSettings) -> Status:
    version = str(client.query_rows("SELECT version()", {})[0][0])
    rows = client.query_rows(
        "SELECT name, engine, engine_full FROM system.tables WHERE database = {db:String}",
        {"db": settings.database},
    )
    by_name = {str(name): (str(engine), str(full)) for name, engine, full in rows}
    applied = applied_versions(client, settings) if "schema_migrations" in by_name else []
    needs_window = [t for t in TTL_MOMENTS if t in by_name]
    without = [
        t
        for t in needs_window
        if not by_name[t][0].startswith("Replicated")
        and f"non_replicated_deduplication_window = {DEDUP_WINDOW}" not in by_name[t][1]
    ]
    kept: Dict[str, int] = {}
    for own, moments in _retentions(settings):
        kept.update(ttl_days(client, own.database, moments))
    missing_telemetry: List[str] = []
    if settings.telemetry:
        there = _table_names(client, settings.telemetry_database)
        missing_telemetry = [t for t in TELEMETRY_TABLES if t not in there]
    return Status(
        server_version=version,
        applied=applied,
        missing_tables=[t for t in TABLES if t not in by_name],
        without_dedup_window=without,
        retention_days=kept,
        missing_telemetry=missing_telemetry,
    )


def _table_names(client: HistoryClient, database: str) -> List[str]:
    rows = client.query_rows(
        "SELECT name FROM system.tables WHERE database = {db:String}", {"db": database}
    )
    return [str(name) for (name,) in rows]
