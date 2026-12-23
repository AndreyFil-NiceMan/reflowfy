"""The telemetry tables in ClickHouse: the spans and metrics the OpenTelemetry collector
writes, in a database of their own (``otel``).

The columns are the ones the collector's ClickHouse exporter inserts, by name, at the
version of the image in ``templates/docker-compose.yml`` and the Helm chart (raise the
three together); its own table creation stays off. Its user needs ``INSERT`` on the
database and ``SELECT(TraceId, Timestamp)`` on ``otel_traces``, which the trace-id view
reads as the user who inserts. ``reflowfy analytics init`` makes them
when ``TELEMETRY_ENABLED`` is set. Any tool that reads the OpenTelemetry layout (Grafana's
ClickHouse plugin, HyperDX) reads them too.
"""

from typing import Dict, List

_MAP = "Map(LowCardinality(String), String)"

_METRIC_HEAD = f"""ResourceAttributes {_MAP} CODEC(ZSTD(3)),
    ResourceSchemaUrl String CODEC(ZSTD(3)),
    ScopeName String CODEC(ZSTD(3)),
    ScopeVersion String CODEC(ZSTD(3)),
    ScopeAttributes {_MAP} CODEC(ZSTD(3)),
    ScopeDroppedAttrCount UInt32 CODEC(ZSTD(3)),
    ScopeSchemaUrl String CODEC(ZSTD(3)),
    ServiceName LowCardinality(String) CODEC(ZSTD(3)),
    MetricName LowCardinality(String) CODEC(ZSTD(3)),
    MetricDescription String CODEC(ZSTD(3)),
    MetricUnit String CODEC(ZSTD(3)),
    Attributes {_MAP} CODEC(ZSTD(3)),
    StartTimeUnix DateTime('UTC') CODEC(Delta, ZSTD(3)),
    TimeUnix DateTime('UTC') CODEC(Delta, ZSTD(3)),
    Flags UInt32 CODEC(ZSTD(3))"""

_EXEMPLARS = f"""Exemplars Nested (
        FilteredAttributes {_MAP},
        TimeUnix DateTime('UTC'),
        Value Float64,
        SpanId String,
        TraceId String
    ) CODEC(ZSTD(3))"""

_COUNT_AND_SUM = "Count UInt64 CODEC(Delta, ZSTD(3)),\n    Sum Float64 CODEC(ZSTD(3))"
_MIN_AND_MAX = (
    "Min Float64 CODEC(ZSTD(3)),\n    Max Float64 CODEC(ZSTD(3)),\n"
    "    AggregationTemporality Int32 CODEC(ZSTD(3))"
)

#: Each kind of metric's own columns. A kind Reflowfy has none of still has its table: the
#: exporter fails the whole batch when one is missing, and a user's metric may be any.
_METRICS: Dict[str, str] = {
    "otel_metrics_gauge": f"Value Float64 CODEC(ZSTD(3)),\n    {_EXEMPLARS}",
    "otel_metrics_sum": f"""Value Float64 CODEC(ZSTD(3)),
    AggregationTemporality Int32 CODEC(ZSTD(3)),
    IsMonotonic Boolean CODEC(Delta, ZSTD(3)),
    {_EXEMPLARS}""",
    "otel_metrics_histogram": f"""{_COUNT_AND_SUM},
    BucketCounts Array(UInt64) CODEC(ZSTD(3)),
    ExplicitBounds Array(Float64) CODEC(ZSTD(3)),
    {_MIN_AND_MAX},
    {_EXEMPLARS}""",
    "otel_metrics_summary": f"""{_COUNT_AND_SUM},
    ValueAtQuantiles Nested (
        Quantile Float64,
        Value Float64
    ) CODEC(ZSTD(3))""",
    "otel_metrics_exponential_histogram": f"""{_COUNT_AND_SUM},
    Scale Int32 CODEC(ZSTD(3)),
    ZeroCount UInt64 CODEC(ZSTD(3)),
    PositiveOffset Int32 CODEC(ZSTD(3)),
    PositiveBucketCounts Array(UInt64) CODEC(ZSTD(3)),
    NegativeOffset Int32 CODEC(ZSTD(3)),
    NegativeBucketCounts Array(UInt64) CODEC(ZSTD(3)),
    {_MIN_AND_MAX},
    {_EXEMPLARS}""",
}


def _metric_table(name: str, columns: str) -> str:
    return f"""CREATE TABLE IF NOT EXISTS {{db}}.{name}{{on_cluster}} (
    {_METRIC_HEAD},
    {columns},
    INDEX idx_time_minmax TimeUnix TYPE minmax GRANULARITY 1
)
ENGINE = {{engine:MergeTree}}
PARTITION BY toDate(TimeUnix)
ORDER BY (ServiceName, MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix)
TTL TimeUnix + INTERVAL {{ttl_days}} DAY
SETTINGS ttl_only_drop_parts = 1"""


#: In creation order (the view after its target). Same placeholders as schema.MIGRATIONS.
STATEMENTS: List[str] = [
    f"""CREATE TABLE IF NOT EXISTS {{db}}.otel_traces{{on_cluster}} (
    Timestamp DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(3)),
    TraceId String CODEC(ZSTD(3)),
    SpanId String CODEC(ZSTD(3)),
    ParentSpanId String CODEC(ZSTD(3)),
    TraceState String CODEC(ZSTD(3)),
    SpanName LowCardinality(String) CODEC(ZSTD(3)),
    SpanKind LowCardinality(String) CODEC(ZSTD(3)),
    ServiceName LowCardinality(String) CODEC(ZSTD(3)),
    ResourceAttributes {_MAP} CODEC(ZSTD(3)),
    ScopeName String CODEC(ZSTD(3)),
    ScopeVersion String CODEC(ZSTD(3)),
    ScopeAttributes {_MAP} CODEC(ZSTD(3)),
    SpanAttributes {_MAP} CODEC(ZSTD(3)),
    Duration UInt64 CODEC(T64, ZSTD(3)),
    StatusCode LowCardinality(String) CODEC(ZSTD(3)),
    StatusMessage String CODEC(ZSTD(3)),
    Events Nested (
        Timestamp DateTime64(9, 'UTC'),
        Name LowCardinality(String),
        Attributes {_MAP}
    ) CODEC(ZSTD(3)),
    Links Nested (
        TraceId String,
        SpanId String,
        TraceState String,
        Attributes {_MAP}
    ) CODEC(ZSTD(3)),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_span_attr_key mapKeys(SpanAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_span_attr_value mapValues(SpanAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_duration Duration TYPE minmax GRANULARITY 1
)
ENGINE = {{engine:MergeTree}}
PARTITION BY toDate(Timestamp)
ORDER BY (ServiceName, SpanName, toDateTime(Timestamp), Timestamp)
TTL toDateTime(Timestamp) + INTERVAL {{ttl_days}} DAY
SETTINGS ttl_only_drop_parts = 1""",
    # When each trace ran: a trace is asked for by its id, and the spans are kept by time.
    """CREATE TABLE IF NOT EXISTS {db}.otel_traces_trace_id_ts{on_cluster} (
    TraceId String CODEC(ZSTD(3)),
    Start DateTime('UTC') CODEC(ZSTD(3)),
    End DateTime('UTC') CODEC(ZSTD(3))
)
ENGINE = {engine:MergeTree}
PARTITION BY toDate(Start)
ORDER BY (TraceId, Start)
TTL Start + INTERVAL {ttl_days} DAY
SETTINGS ttl_only_drop_parts = 1""",
    """CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.otel_traces_trace_id_ts_mv{on_cluster}
TO {db}.otel_traces_trace_id_ts AS
SELECT
    TraceId,
    min(toDateTime(Timestamp)) AS Start,
    max(toDateTime(Timestamp)) AS End
FROM {db}.otel_traces
WHERE TraceId != ''
GROUP BY TraceId""",
    *(_metric_table(name, columns) for name, columns in _METRICS.items()),
]

#: The tables with a retention TTL, and the moment it counts from.
TTL_MOMENTS: Dict[str, str] = {
    "otel_traces": "toDateTime(Timestamp)",
    "otel_traces_trace_id_ts": "Start",
    **{name: "TimeUnix" for name in _METRICS},
}
TABLES = (*TTL_MOMENTS, "otel_traces_trace_id_ts_mv")
