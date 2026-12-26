"""What the trace and system routes ask the telemetry tables (``telemetry.py``), through
the same bounded, read-only reader as the history (``queries.Queries``)."""

from datetime import datetime
from typing import Any, Dict, List, Mapping, Sequence, Tuple, cast

from reflowfy.analytics.queries import Queries, TimeRange, float_or_none
from reflowfy.analytics.times import iso
from reflowfy.core.spans import ATTRIBUTE_PREFIX
from reflowfy.observability.metrics import DLQ_DEPTH, LOGS_DROPPED

#: Spans one trace answers with at most (a job keeps at most a few hundred).
MAX_SPANS = 2000
#: Points each system series has, about; and the least seconds between two (a scrape).
SYSTEM_POINTS = 120
MIN_STEP = 60

CPU = "process_cpu_seconds_total"
MEMORY = "process_resident_memory_bytes"

#: A scrape that failed, or a target that went away, is stored as a point of value 0 with
#: this flag (OTLP's "no recorded value"): no measurement.
RECORDED = "bitAnd(Flags, 1) = 0"


def _attributes(raw: Any) -> Dict[str, str]:
    """A span's or an event's attributes, Reflowfy's own without their prefix."""
    found = cast(Mapping[Any, Any], raw)
    return {str(key).removeprefix(ATTRIBUTE_PREFIX): str(value) for key, value in found.items()}


def spans(queries: Queries, trace_id: str) -> Tuple[List[Dict[str, Any]], bool]:
    """The trace's spans in the order they began, and whether there were more than
    ``MAX_SPANS``. Empty for a trace that has not arrived, or is past the retention.

    Each span once: the collector sends a batch again when its insert failed half way."""
    rows = queries.rows(
        "job_trace",
        """WITH
    (SELECT (min(Start), max(End) + 1) FROM {db}.otel_traces_trace_id_ts
     WHERE TraceId = {trace_id:String}) AS span
SELECT SpanId AS span_id, ParentSpanId AS parent, SpanName AS name, ServiceName AS service,
       Timestamp AS started_at, toUnixTimestamp64Nano(Timestamp) AS nanos,
       Duration AS duration, StatusCode AS status, SpanAttributes AS attributes,
       Events.Name AS event_names, Events.Attributes AS event_attributes,
       arrayMap(t -> toUnixTimestamp64Nano(t), Events.Timestamp) AS event_nanos
FROM {db}.otel_traces
WHERE Timestamp >= span.1 AND Timestamp <= span.2 AND TraceId = {trace_id:String}
ORDER BY Timestamp, SpanId
LIMIT 1 BY SpanId
LIMIT {limit:UInt32}""",
        {"trace_id": trace_id, "limit": MAX_SPANS + 1},
    )
    if not rows:
        return [], False
    origin = int(rows[0]["nanos"])
    found = [
        {
            "span_id": str(r["span_id"]),
            "parent_span_id": str(r["parent"]) or None,
            "name": str(r["name"]),
            "service": str(r["service"]),
            "started_at": iso(cast(datetime, r["started_at"])),
            "offset_ms": (int(r["nanos"]) - origin) / 1e6,
            "duration_ms": int(r["duration"]) / 1e6,
            "failed": str(r["status"]) == "Error",
            "attributes": _attributes(r["attributes"]),
            "events": [
                {
                    "name": str(name),
                    "offset_ms": (int(nanos) - origin) / 1e6,
                    "attributes": _attributes(attributes),
                }
                for name, attributes, nanos in zip(
                    r["event_names"], r["event_attributes"], r["event_nanos"]
                )
            ],
        }
        for r in rows[:MAX_SPANS]
    ]
    return found, len(rows) > MAX_SPANS


def _step(window: TimeRange) -> int:
    seconds = (window.end - window.start).total_seconds()
    return max(MIN_STEP, int(seconds // SYSTEM_POINTS))


def _points(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    return [{"at": iso(r["at"]), "value": float_or_none(r["value"])} for r in rows]


def system(queries: Queries, window: TimeRange) -> Dict[str, Any]:
    """CPU, memory and dropped log lines of every process scraped in the range, and the
    DLQ's depth.

    A counter's growth is the sum of its steps up from one scrape to the next; a value
    below the one before it means the process restarted and counts from 0 again. CPU is
    the growth over the time those scrapes cover, so an interval cut short reads right."""
    step = _step(window)
    params: Dict[str, Any] = {**window.params(), "step": step}
    counters = queries.rows(
        "system_counters",
        """SELECT service, instance, metric, at, sum(growth) AS growth, sum(seconds) AS seconds
FROM (
    SELECT ServiceName AS service, ResourceAttributes['service.instance.id'] AS instance,
           MetricName AS metric, TimeUnix,
           toStartOfInterval(TimeUnix, toIntervalSecond({step:UInt32})) AS at,
           lagInFrame(toNullable(Value), 1, NULL) OVER scrapes AS before,
           multiIf(before IS NULL, 0, Value < before, Value, Value - before) AS growth,
           if(before IS NULL, 0,
              dateDiff('second', lagInFrame(TimeUnix) OVER scrapes, TimeUnix)) AS seconds
    FROM {db}.otel_metrics_sum
    WHERE MetricName IN {metrics:Array(String)} AND """
        + RECORDED
        + """
      AND TimeUnix >= {start:DateTime64(3, 'UTC')} AND TimeUnix < {end:DateTime64(3, 'UTC')}
    WINDOW scrapes AS (
        PARTITION BY ServiceName, instance, MetricName, cityHash64(Attributes)
        ORDER BY TimeUnix ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
GROUP BY service, instance, metric, at
ORDER BY service, instance, at""",
        {**params, "metrics": [CPU, LOGS_DROPPED]},
    )
    gauges = queries.rows(
        "system_gauges",
        """SELECT ServiceName AS service, ResourceAttributes['service.instance.id'] AS instance,
       toStartOfInterval(TimeUnix, toIntervalSecond({step:UInt32})) AS at,
       max(Value) AS value, max(TimeUnix) AS seen
FROM {db}.otel_metrics_gauge
WHERE MetricName = {metric:String} AND """
        + RECORDED
        + """
  AND TimeUnix >= {start:DateTime64(3, 'UTC')} AND TimeUnix < {end:DateTime64(3, 'UTC')}
GROUP BY service, instance, at
ORDER BY service, instance, at""",
        {**params, "metric": MEMORY},
    )
    # Every manager counts the same rows: the highest, not the sum.
    depth = queries.rows(
        "system_dlq_depth",
        """SELECT toStartOfInterval(TimeUnix, toIntervalSecond({step:UInt32})) AS at,
       max(Value) AS value
FROM {db}.otel_metrics_gauge
WHERE MetricName = {metric:String} AND """
        + RECORDED
        + """
  AND TimeUnix >= {start:DateTime64(3, 'UTC')} AND TimeUnix < {end:DateTime64(3, 'UTC')}
GROUP BY at
ORDER BY at""",
        {**params, "metric": DLQ_DEPTH},
    )
    processes: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for r in gauges:
        one = processes.setdefault(
            (str(r["service"]), str(r["instance"])),
            {
                "service": str(r["service"]),
                "instance": str(r["instance"]),
                "logs_dropped": 0,
                "memory_bytes": [],
                "cpu_cores": [],
            },
        )
        one["last_seen_at"] = iso(r["seen"])
        one["memory_bytes"].extend(_points([r]))
    for r in counters:
        counted = processes.get((str(r["service"]), str(r["instance"])))
        if counted is None:  # a scraped process that reports no memory: not one of ours
            continue
        growth = float(r["growth"])
        if r["metric"] == CPU:
            seconds = int(r["seconds"])
            if seconds:  # a first scrape has nothing to compare with
                counted["cpu_cores"].append({"at": iso(r["at"]), "value": growth / seconds})
        else:
            counted["logs_dropped"] += int(growth)
    return {
        "available": True,
        "window": window.window(),
        "step_seconds": step,
        "processes": list(processes.values()),
        "dlq_depth": _points(depth),
    }
