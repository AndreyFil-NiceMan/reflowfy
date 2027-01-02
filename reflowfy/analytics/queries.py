"""What the ``/analytics/*`` routes ask ClickHouse: one function per answer, each a fixed
statement whose values are server-side parameters (``{pipeline:String}``). Nothing a
request holds becomes SQL: a metric or an interval picks a fragment from the tables
below, and the database name is the deployment's setting.

Every read is bounded: a time range (:class:`TimeRange`, at most
``AnalyticsSettings.range_days``), a row limit, keyset cursors for lists, and the
client's ClickHouse settings (``client.reader_settings``: read-only, its time and result
rows capped).

``executions`` and ``pipeline_starts`` are read ``FINAL``: a run reopened by
``/retry-failed`` is copied again when it ends, and a child-run request each time its
status moves; the latest copy is the row. The job tables hold one row each time a job
ended and are read as stored; where jobs are counted, :data:`COUNTED` counts each once.
"""

import base64
import binascii
import json
import logging
import math
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from itertools import zip_longest
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, cast

from reflowfy.analytics.client import QueryClient
from reflowfy.analytics.facts import SKIPPED
from reflowfy.analytics.times import at, aware, iso, maybe_iso, to_ms
from reflowfy.contracts.run_list import (
    WITH_FAILED_JOBS,
    WITH_JOBS,
    WITHOUT_JOBS,
    RunFilters,
    RunGroup,
    RunOrder,
    RunPosition,
    RunSort,
)
from reflowfy.core.job_retry import ERROR_HISTORY_MAX
from reflowfy.core.secrets import (
    mask_error_text,
    mask_url_passwords_in,
    mask_url_passwords_in_text,
)
from reflowfy.observability import metrics
from reflowfy.store.states import ExecutionState, JobState

logger = logging.getLogger(__name__)

Row = Dict[str, Any]

#: The rows a list answers with at most, and by default.
MAX_PAGE = 200
DEFAULT_PAGE = 50
#: Child runs a lineage answer lists at most.
MAX_LINEAGE = 500
#: Points a time series answers with at most.
MAX_POINTS = 2000

#: ``interval`` -> seconds. One hour or more reads the hourly rollup.
INTERVALS: Dict[str, int] = {
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "6h": 21_600,
    "1d": 86_400,
}
HOUR = 3600
#: The jobs of the asked range by hour, as the rollup holds them: whole hours from it, the
#: part of an hour at either end from the jobs themselves (the rollup's whole hour counted
#: up to 59 minutes of jobs from outside the range).
HOURLY = """(
    SELECT pipeline_name, hour, outcome, jobs, records_output, duration_ms
    FROM {db}.pipeline_hourly
    WHERE hour >= {first_hour:DateTime64(3, 'UTC')} AND hour < {last_hour:DateTime64(3, 'UTC')}
    UNION ALL
    SELECT pipeline_name, toStartOfHour(completed_at) AS hour, outcome,
           countState() AS jobs, sumState(records_output) AS records_output,
           quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_ms
    FROM {db}.job_outcomes
    WHERE completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
      AND (completed_at < {first_hour:DateTime64(3, 'UTC')}
           OR completed_at >= {last_hour:DateTime64(3, 'UTC')})
    GROUP BY pipeline_name, hour, outcome
) AS hourly"""
#: The endings of the range (``ended``) that are not how the job ended last: one reopened by
#: ``/retry-failed`` and ended again, in the range or after it. Only a failed job is reopened
#: (``JobState``), so only jobs that failed in the range are looked up,
#: by a hash: twice as fast as by id, and grouped by id after, so two of one hash stay apart.
_SUPERSEDED = """(
    SELECT of_pipeline, ending.1 AS ended, ending.2 AS records
    FROM (
        SELECT any(pipeline_name) AS of_pipeline, max(completed_at) AS last,
               groupArrayIf((completed_at, records_output), outcome = {failed:String}
                            AND completed_at < {end:DateTime64(3, 'UTC')}) AS endings
        FROM {db}.job_outcomes
        WHERE ({pipeline:String} = '' OR pipeline_name = {pipeline:String})
          AND completed_at >= {start:DateTime64(3, 'UTC')}
          AND cityHash64(job_id) IN (
              SELECT cityHash64(job_id) FROM {db}.job_outcomes
              WHERE ({pipeline:String} = '' OR pipeline_name = {pipeline:String})
                AND completed_at >= {start:DateTime64(3, 'UTC')}
                AND completed_at < {end:DateTime64(3, 'UTC')} AND outcome = {failed:String}
          )
        GROUP BY job_id
    )
    ARRAY JOIN endings AS ending
    WHERE ended < last
)"""
#: The jobs of the asked range by hour, each once: by its latest ending, in the hour of that
#: one, as Postgres (which keeps no other) counts them. The rollup counts every ending, so the
#: superseded ones are taken off it. A job that ended again after the range is therefore not in
#: it: ranges side by side add up to the whole, and a range over in ClickHouse and in Postgres
#: says the same.
COUNTED = (
    """(
    SELECT pipeline_name, hour, outcome, toInt64(finalizeAggregation(jobs)) AS jobs,
           toInt64(finalizeAggregation(records_output)) AS records_output
    FROM """
    + HOURLY
    + """
    UNION ALL
    SELECT of_pipeline, toStartOfHour(ended), {failed:String}, -1, -toInt64(records)
    FROM """
    + _SUPERSEDED
    + """
) AS counted"""
)
#: :data:`COUNTED` for intervals shorter than the rollup's, by the time of the ending itself.
_COUNTED_JOBS = (
    """(
    SELECT pipeline_name, completed_at AS hour, outcome, toInt64(1) AS jobs,
           toInt64(records_output) AS records_output
    FROM {db}.job_outcomes
    WHERE pipeline_name = {pipeline:String}
      AND completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
    UNION ALL
    SELECT of_pipeline, ended, {failed:String}, -1, -toInt64(records)
    FROM """
    + _SUPERSEDED
    + """
) AS counted"""
)
#: The name an errors answer gives failures stored without a type, and a jobs filter takes.
NO_ERROR_TYPE = "unknown"

#: ``metric`` -> (the sum over the counted jobs, outcome filter). ``P95`` is no count.
METRICS: Dict[str, Tuple[str, Optional[str]]] = {
    "jobs": ("sum(jobs)", None),
    "records_out": ("sum(records_output)", None),
    "failures": ("sum(jobs)", JobState.FAILED),
}
#: The time jobs took, of every ending: a try that was retried took its time too.
P95 = "p95_duration"


#: The failures of the range by error type, as ``_error_type`` reads them, of one pipeline or
#: (blank) of all.
#:
#: A row of ``job_outcomes`` is how a job ended; its ``error_history`` has the attempts
#: ``job_retry`` ran again before that, each with its time, and the failure it ended with. That
#: one is not there when the pipeline has no ``job_retry`` or no worker reported it (it was
#: lost): the history is then no longer than the retries, and the end is the row's own. At most
#: ``ERROR_HISTORY_MAX`` are kept, so the first failures of a job that failed more often have no
#: type and are not here. A parked job retried by hand keeps its history: what is on two of its
#: rows is one failure (and its worker lost after that retry is taken for the end before).
#:
#: A job of ``failed_jobs`` is one that is failed now and ended in the range, under the type of
#: its last failure there, so the types add up to the failures :data:`COUNTED` has. The
#: sample is one failure: the newest of those jobs' last ones, or when there is none the newest
#: of all.
_ERRORS_BY_TYPE = f"""SELECT failure.2 AS error_type, count() AS failures, countIf(still_failed) AS failed_jobs,
       uniqExact(execution) AS runs, min(failure.1) AS first_seen, max(failure.1) AS last_seen,
       argMax((failure.3, job_id, execution), (still_failed, failure.1)) AS sample,
       arraySort(groupUniqArray(pipeline)) AS pipelines,
       sumMap([intDiv((toUnixTimestamp64Milli(failure.1)
                       - toUnixTimestamp64Milli({{start:DateTime64(3, 'UTC')}})) * {{parts:UInt32}},
                      {{span_ms:UInt64}})], [toUInt64(1)]) AS by_part
FROM (
    SELECT job_id, any(execution_id) AS execution, any(pipeline_name) AS pipeline,
           argMax(outcome, completed_at) = {{failed:String}}
               AND max(completed_at) < {{end:DateTime64(3, 'UTC')}} AS failed_now,
           arrayFilter(f -> f.1 >= {{start:DateTime64(3, 'UTC')}}
                            AND f.1 < {{end:DateTime64(3, 'UTC')}},
                       arrayCompact(f -> (f.1, f.2), arraySort(groupArrayArray(of_row)))) AS found
    FROM (
        SELECT job_id, execution_id, pipeline_name, outcome, completed_at,
               arrayMap(e -> (ifNull(e.3, completed_at), e.1, e.2), error_history) AS kept,
               length(kept) > least(retry_count, {ERROR_HISTORY_MAX - 1}) AS has_end,
               if(outcome != {{failed:String}}, kept, arrayConcat(
                   if(has_end, arrayPopBack(kept), kept),
                   [(if(has_end, kept[-1].1, completed_at), toString(error_type), error_message)]
               )) AS of_row
        FROM {{db}}.job_outcomes
        WHERE ({{pipeline:String}} = '' OR pipeline_name = {{pipeline:String}})
          AND completed_at >= {{start:DateTime64(3, 'UTC')}}
          AND job_id IN (
              SELECT job_id FROM {{db}}.job_outcomes
              WHERE ({{pipeline:String}} = '' OR pipeline_name = {{pipeline:String}})
                AND completed_at >= {{start:DateTime64(3, 'UTC')}}
                AND created_at < {{end:DateTime64(3, 'UTC')}}
                AND (outcome = {{failed:String}} OR retry_count > 0)
          )
    )
    GROUP BY job_id
)
ARRAY JOIN found AS failure,
           arrayMap(i -> failed_now AND i = length(found), arrayEnumerate(found)) AS still_failed
GROUP BY error_type
ORDER BY failures DESC, error_type"""


def _parts_params(window: "TimeRange", parts: int) -> Dict[str, Any]:
    """What ``_ERRORS_BY_TYPE`` cuts the range into ``parts`` equal ones with."""
    span_ms = (to_ms(window.end) - to_ms(window.start)) // timedelta(milliseconds=1)
    return {"parts": parts, "span_ms": max(span_ms, 1)}


#: What a run's row in a list holds, as ``history_execution`` reads it.
RUN_COLUMNS = """execution_id, pipeline_name, state, triggered_by, mode,
       parent_execution_id, depth, total_jobs, jobs_completed, jobs_failed,
       jobs_deduplicated, jobs_skipped, records_in, records_out, records_skipped, records_deduplicated,
       error_message, created_at, started_at, completed_at"""


#: What a list of runs is sorted by, and the type of the value (``sort_value`` of
#: ``reflow_manager.execution_list`` is the same for Postgres).
RUN_SORTS: Dict[RunSort, Tuple[str, str]] = {
    "created_at": ("created_at", "DateTime64(3, 'UTC')"),
    "pipeline": ("pipeline_name", "String"),
    "jobs": ("toInt64(total_jobs)", "Int64"),
    "records_out": ("toInt64(records_out)", "Int64"),
    "duration": (
        "(toUnixTimestamp64Milli(least(completed_at, {now:DateTime64(3, 'UTC')}))"
        " - toUnixTimestamp64Milli(ifNull("
        "if(started_at <= {now:DateTime64(3, 'UTC')}, started_at, NULL), created_at))"
        # Where the id is not among them the index is 0, and so is what is there
        " - arrayElement({idle_ms:Array(Int64)}, indexOf({idle_ids:Array(String)}, execution_id)))",
        "Int64",
    ),
}
_IN_RANGE = """created_at >= {start:DateTime64(3, 'UTC')}
  AND created_at < {end:DateTime64(3, 'UTC')}
  AND completed_at >= {active_since:DateTime64(3, 'UTC')}
  AND (startsWith(lower(execution_id), {id_prefix:String})
       OR startsWith(execution_id, concat('dlq-', {id_prefix:String}))
       OR (startsWith(execution_id, 'sched-')
           AND startsWith(right(execution_id, 8), {id_prefix:String})))"""
_WITH_FAILED = "jobs_failed > 0"
_WITHOUT_JOBS = "(state = {completed:String} AND total_jobs = 0)"


def _run_params(filters: RunFilters) -> Dict[str, Any]:
    return {
        "active_since": at(filters.active_since or datetime(YEARS.start, 1, 1)),
        "id_prefix": filters.id_prefix.lower(),
        "pipelines": list(filters.pipelines),
        "states": list(filters.states),
        "triggers": list(filters.triggers),
        "jobs": list(filters.jobs),
        "with_failed": WITH_FAILED_JOBS,
        "without_jobs": WITHOUT_JOBS,
        "with_jobs": WITH_JOBS,
        "completed": ExecutionState.COMPLETED,
    }


class QueryError(RuntimeError):
    """A request the history cannot answer as asked (a 422)."""


class HistoryUnavailable(RuntimeError):
    """ClickHouse did not answer (a 503); the cause is chained."""


@dataclass(frozen=True)
class TimeRange:
    """``[start, end)`` in UTC."""

    start: datetime
    end: datetime

    @classmethod
    def of(
        cls,
        start: Optional[datetime],
        end: Optional[datetime],
        max_days: int,
        now: Optional[datetime] = None,
    ) -> "TimeRange":
        """``end`` defaults to now, ``start`` to a day before it. A range that is empty or
        wider than ``max_days``, or a time no history can hold, is a :class:`QueryError`."""
        end = asked(end) if end is not None else (now or datetime.now(timezone.utc))
        start = asked(start) if start is not None else end - timedelta(days=1)
        if start >= end:
            raise QueryError("from must be before to")
        if end - start > timedelta(days=max_days):
            raise QueryError(f"the range is at most {max_days} days (the history kept)")
        return cls(start, end)

    def params(self) -> Dict[str, Any]:
        return {"start": at(self.start), "end": at(self.end)}

    def hourly_params(self, pipeline: str = "") -> Dict[str, Any]:
        """:data:`HOURLY`'s and :data:`COUNTED`'s, of one pipeline or (blank) of all: with
        the first and the last full hour of the range."""
        last = self.end.replace(minute=0, second=0, microsecond=0)
        first = self.start.replace(minute=0, second=0, microsecond=0)
        if first < self.start:
            first += timedelta(hours=1)
        return {
            **self.params(),
            "first_hour": at(first),
            "last_hour": at(last),
            "pipeline": pipeline,
            "failed": JobState.FAILED,
        }

    def window(self) -> Dict[str, str]:
        return {"start": iso(self.start), "end": iso(self.end)}


#: The years a request may name: what ``DateTime64(3)`` holds, from the epoch on.
YEARS = range(1970, 2299)


def asked(moment: datetime) -> datetime:
    """A time of a request in UTC; a :class:`QueryError` for one out of ``YEARS`` (at the
    ends of the calendar the conversion itself overflows)."""
    if moment.year not in YEARS:
        raise QueryError(f"times are from {YEARS.start} to {YEARS.stop - 1}")
    return aware(moment)


def _blank_none(value: Any) -> Optional[str]:
    return None if value in (None, "") else str(value)


def float_or_none(value: Any) -> Optional[float]:
    """A ClickHouse aggregate as a float; None for an empty one (``nan``)."""
    number = float(value)
    return None if math.isnan(number) else number


class Queries:
    """The statements, over one database. ``client_factory`` makes a client per call: a
    clickhouse-connect client runs one query at a time, and the routes run in threads:
    one ``Queries`` (and so one client, made by its first read) per request, closed with
    ``close()``."""

    def __init__(self, database: str, client_factory: Callable[[], QueryClient]) -> None:
        self.db = database
        self._client_factory = client_factory
        self._client: Optional[QueryClient] = None

    def close(self) -> None:
        """Close the client the answers were read with (made by the first read)."""
        client, self._client = self._client, None
        if client is not None:
            client.close()

    def rows(self, name: str, sql: str, parameters: Mapping[str, Any]) -> List[Row]:
        started = time.monotonic()
        try:
            if self._client is None:
                self._client = self._client_factory()
            rows = self._client.query_named(sql.replace("{db}", self.db), dict(parameters))
        except Exception as exc:
            self.close()
            raise self._unavailable(name, exc) from exc
        seconds = time.monotonic() - started
        metrics.analytics_query_seconds.labels(query=name).observe(seconds)
        logger.debug(
            "History query %s: %d rows in %.3fs",
            name,
            len(rows),
            seconds,
            extra={
                "event": "analytics_query",
                "query": name,
                "rows": len(rows),
                "duration_seconds": round(seconds, 4),
            },
        )
        return rows

    @staticmethod
    def _unavailable(name: str, exc: BaseException) -> HistoryUnavailable:
        """ClickHouse did not answer ``name``: counted and logged by the error's type (its
        message may quote the statement's values)."""
        metrics.analytics_query_errors_total.labels(query=name).inc()
        logger.warning(
            "History query %s failed (%s)",
            name,
            type(exc).__name__,
            extra={
                "event": "analytics_query_failed",
                "query": name,
                "error_type": type(exc).__name__,
            },
        )
        return HistoryUnavailable(f"ClickHouse did not answer ({type(exc).__name__})")

    # ----- across pipelines ---------------------------------------------------------

    def overview(self, window: TimeRange) -> Dict[str, Any]:
        # One read for both groupings: what COUNTED takes off costs more than the rollup.
        rows = self.rows(
            "overview",
            """SELECT grouping(hour) = 0 AS of_hour, hour, pipeline_name, outcome,
       sum(counted.jobs) AS jobs, sum(records_output) AS records_out
FROM """
            + COUNTED
            + """
GROUP BY GROUPING SETS ((hour, outcome), (pipeline_name, outcome))
HAVING jobs > 0 AND (of_hour OR outcome = {failed:String})
ORDER BY hour, jobs DESC, pipeline_name""",
            window.hourly_params(),
        )
        hourly = [row for row in rows if row["of_hour"]]
        failing = [row for row in rows if not row["of_hour"]][:10]
        by_outcome: Dict[str, int] = {}
        hours: Dict[str, Dict[str, Any]] = {}
        records_out = 0
        for row in hourly:
            outcome, jobs = str(row["outcome"]), int(row["jobs"])
            by_outcome[outcome] = by_outcome.get(outcome, 0) + jobs
            bucket = hours.setdefault(
                iso(row["hour"]), {"hour": iso(row["hour"]), "jobs": {}, "records_out": 0}
            )
            bucket["jobs"][outcome] = jobs
            bucket["records_out"] += int(row["records_out"])
            records_out += int(row["records_out"])
        # Jobs that ended by running. The cancelled ones are in jobs_by_outcome alone: 200 of
        # them hid nine failures of 123 behind "97% succeeded".
        total = sum(n for outcome, n in by_outcome.items() if outcome != JobState.CANCELLED)
        failures = by_outcome.get(JobState.FAILED, 0)
        return {
            "window": window.window(),
            "jobs": total,
            "jobs_by_outcome": by_outcome,
            "records_out": records_out,
            "failures": failures,
            "success_rate": round(1 - failures / total, 4) if total else None,
            "top_failing": [
                {"pipeline": str(r["pipeline_name"]), "failures": int(r["jobs"])} for r in failing
            ],
            "hourly": list(hours.values()),
        }

    def pipelines(self, window: TimeRange) -> Dict[str, Any]:
        runs = self.rows(
            "pipelines_runs",
            """SELECT pipeline_name, state, count() AS runs,
       sum(records_in) AS records_in, sum(records_out) AS records_out,
       max(completed_at) AS last_run_at
FROM {db}.executions FINAL
WHERE completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
GROUP BY pipeline_name, state""",
            window.params(),
        )
        last = self.rows(
            "pipelines_last",
            """SELECT pipeline_name, argMax(state, completed_at) AS last_state
FROM {db}.executions FINAL
WHERE completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
GROUP BY pipeline_name""",
            window.params(),
        )
        # A job cancelled before it ran did nothing: not a job of the pipeline's, nor a
        # duration of 0 ms.
        ran = {**window.hourly_params(), "cancelled": JobState.CANCELLED}
        jobs = self.rows(
            "pipelines_jobs",
            """SELECT pipeline_name, toStartOfDay(hour) AS day, sum(counted.jobs) AS jobs,
       sumIf(counted.jobs, outcome = {failed:String}) AS failures
FROM """
            + COUNTED
            + """
WHERE outcome != {cancelled:String}
GROUP BY pipeline_name, day
HAVING jobs > 0
ORDER BY day""",
            ran,
        )
        spread = self.rows(
            "pipelines_spread",
            """SELECT pipeline_name, quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_ms) AS q
FROM """
            + HOURLY
            + """
WHERE outcome != {cancelled:String}
GROUP BY pipeline_name""",
            ran,
        )
        found: Dict[str, Dict[str, Any]] = {}

        def entry(name: str) -> Dict[str, Any]:
            return found.setdefault(
                name,
                {
                    "pipeline": name,
                    "runs": 0,
                    "runs_by_state": {},
                    "success_rate": None,
                    "records_in": 0,
                    "records_out": 0,
                    "jobs": 0,
                    "job_p50_ms": None,
                    "job_p95_ms": None,
                    "failures": 0,
                    "last_run_at": None,
                    "last_state": None,
                    "daily_jobs": [],
                },
            )

        for row in runs:
            item = entry(str(row["pipeline_name"]))
            item["runs"] += int(row["runs"])
            item["runs_by_state"][str(row["state"])] = int(row["runs"])
            item["records_in"] += int(row["records_in"])
            item["records_out"] += int(row["records_out"])
            item["last_run_at"] = max(item["last_run_at"] or "", iso(row["last_run_at"]))
        for row in last:
            entry(str(row["pipeline_name"]))["last_state"] = str(row["last_state"])
        for row in jobs:
            item = entry(str(row["pipeline_name"]))
            item["jobs"] += int(row["jobs"])
            item["failures"] += int(row["failures"])
            item["daily_jobs"].append({"day": iso(row["day"]), "jobs": int(row["jobs"])})
        for row in spread:
            item = entry(str(row["pipeline_name"]))
            quantiles = cast(Sequence[Any], row["q"])
            item["job_p50_ms"], item["job_p95_ms"] = float_or_none(quantiles[0]), float_or_none(
                quantiles[1]
            )
        for item in found.values():
            if item["runs"]:
                completed = item["runs_by_state"].get(ExecutionState.COMPLETED, 0)
                item["success_rate"] = round(completed / item["runs"], 4)
        return {
            "window": window.window(),
            "pipelines": sorted(found.values(), key=lambda item: item["pipeline"]),
        }

    def _errors_by_type(self, name: str, pipeline: str, window: TimeRange, parts: int) -> List[Row]:
        params = {**window.params(), **_parts_params(window, parts), "pipeline": pipeline}
        return self.rows(name, _ERRORS_BY_TYPE, {**params, "failed": JobState.FAILED})

    def errors_across(self, window: TimeRange, parts: int) -> Dict[str, Any]:
        """Every pipeline's failures by error type, with how many fell in each of
        ``parts`` equal parts of the range. Every type, however many: cut to the most
        frequent, a type of this week is missing from the month that holds it."""
        rows = self._errors_by_type("errors", "", window, parts)

        def across(row: Mapping[str, Any]) -> Dict[str, Any]:
            return {
                **_error_type(row, parts),
                "pipelines": [str(name) for name in cast(Sequence[Any], row["pipelines"])],
            }

        return {"window": window.window(), "errors": [across(r) for r in rows]}

    # ----- one pipeline -------------------------------------------------------------

    def timeseries(
        self, pipeline: str, metric: str, interval: str, window: TimeRange
    ) -> Dict[str, Any]:
        if metric != P95 and metric not in METRICS:
            raise QueryError(f"metric is one of {', '.join((*METRICS, P95))}")
        if interval not in INTERVALS:
            raise QueryError(f"interval is one of {', '.join(INTERVALS)}")
        step = INTERVALS[interval]
        if (window.end - window.start).total_seconds() / step > MAX_POINTS:
            raise QueryError(f"at most {MAX_POINTS} points: a wider interval, or a shorter range")
        by_hour = step >= HOUR
        params: Dict[str, Any] = {**window.hourly_params(pipeline), "step": step}
        only, having = "", ""
        moment = "hour"
        if metric == P95:
            value, outcome = "quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_ms)[2]", None
            source = HOURLY
            if not by_hour:
                value, moment, source = (
                    "quantileTDigest(0.95)(duration_ms)",
                    "completed_at",
                    "{db}.job_outcomes",
                )
                only = """
  AND completed_at >= {start:DateTime64(3, 'UTC')}
  AND completed_at < {end:DateTime64(3, 'UTC')}"""
        else:
            value, outcome = METRICS[metric]
            source = COUNTED if by_hour else _COUNTED_JOBS
            having = "\nHAVING sum(jobs) > 0"
        if outcome is not None:
            only += "\n  AND outcome = {outcome:String}"
            params["outcome"] = outcome
        elif metric != "records_out":  # one cancelled while it sent did write records
            only += "\n  AND outcome != {cancelled:String}"
            params["cancelled"] = JobState.CANCELLED
        sql = f"""SELECT toStartOfInterval({moment}, toIntervalSecond({{step:UInt32}})) AS at,
       {value} AS value
FROM {source}
WHERE pipeline_name = {{pipeline:String}}{only}
GROUP BY at{having}
ORDER BY at"""
        rows = self.rows(f"timeseries_{metric}", sql, params)
        return {
            "window": window.window(),
            "pipeline": pipeline,
            "metric": metric,
            "interval": interval,
            "points": [{"at": iso(r["at"]), "value": float_or_none(r["value"])} for r in rows],
        }

    def errors(self, pipeline: str, window: TimeRange, parts: int) -> Dict[str, Any]:
        rows = self._errors_by_type("pipeline_errors", pipeline, window, parts)
        return {
            "window": window.window(),
            "pipeline": pipeline,
            "errors": [_error_type(r, parts) for r in rows],
        }

    def steps(self, pipeline: str, window: TimeRange) -> Dict[str, Any]:
        rows = self.rows(
            "pipeline_steps",
            """SELECT step_name, mode, count() AS runs,
       quantilesTDigest(0.5, 0.95, 0.99)(duration_ms) AS q,
       sum(records_in) AS records_in, sum(records_out) AS records_out,
       sum(records_skipped) AS records_skipped
FROM {db}.job_steps
WHERE pipeline_name = {pipeline:String}
  AND completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
GROUP BY step_name, mode
ORDER BY q[2] DESC, step_name
LIMIT 100""",
            {**window.params(), "pipeline": pipeline},
        )
        steps: List[Dict[str, Any]] = []
        for r in rows:
            quantiles = cast(Sequence[Any], r["q"])
            records_in = int(r["records_in"])
            steps.append(
                {
                    "step": str(r["step_name"]),
                    "mode": str(r["mode"]),
                    "runs": int(r["runs"]),
                    "p50_ms": float_or_none(quantiles[0]) or 0.0,
                    "p95_ms": float_or_none(quantiles[1]) or 0.0,
                    "p99_ms": float_or_none(quantiles[2]) or 0.0,
                    "records_in": records_in,
                    "records_out": int(r["records_out"]),
                    "records_skipped": int(r["records_skipped"]),
                    "skip_rate": (
                        round(int(r["records_skipped"]) / records_in, 4) if records_in else None
                    ),
                }
            )
        return {"window": window.window(), "pipeline": pipeline, "steps": steps}

    def skip_reasons(self, pipeline: str, window: TimeRange) -> Dict[str, Any]:
        params = {**window.params(), "pipeline": pipeline}
        records = self.rows(
            "skip_reasons_records",
            """SELECT step_name, reason, sum(n) AS count, max(completed_at) AS last_seen
FROM {db}.job_steps
ARRAY JOIN mapKeys(skip_reasons) AS reason, mapValues(skip_reasons) AS n
WHERE pipeline_name = {pipeline:String}
  AND completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
GROUP BY step_name, reason
ORDER BY count DESC, step_name, reason
LIMIT 100""",
            params,
        )
        jobs = self.rows(
            "skip_reasons_jobs",
            """SELECT skip_reason AS reason, count() AS count, max(completed_at) AS last_seen
FROM {db}.job_outcomes
WHERE pipeline_name = {pipeline:String}
  AND completed_at >= {start:DateTime64(3, 'UTC')} AND completed_at < {end:DateTime64(3, 'UTC')}
  AND outcome = {skipped:String}
GROUP BY reason
ORDER BY count DESC, reason
LIMIT 100""",
            {**params, "skipped": SKIPPED},
        )
        return {
            "window": window.window(),
            "pipeline": pipeline,
            "records": _reasons(records),
            "jobs": _reasons(jobs),
        }

    # ----- runs ---------------------------------------------------------------------

    def executions(
        self,
        window: TimeRange,
        filters: RunFilters,
        order: RunOrder,
        position: Optional[RunPosition],
        limit: int,
        now: datetime,
        idle: Mapping[str, int],
        without: Sequence[str] = (),
    ) -> List[Dict[str, Any]]:
        """Finished runs created in the range, in ``order``, after ``position`` when given and
        ``without`` these ids; ``limit`` rows at most. A run that ended after ``now`` lasted
        until then, and one of ``idle`` took as many milliseconds less: this table does not say
        when it lay ended."""
        value, kind = RUN_SORTS[order.sort]
        past, way = ("<", "DESC") if order.descending else (">", "ASC")
        params = {
            **window.params(),
            **_run_params(filters),
            "without": list(without),
            "limit": limit,
        }
        if order.sort == "duration":
            params.update(now=at(now), idle_ids=list(idle), idle_ms=list(idle.values()))
        after = ""
        if position is not None:
            by_time = isinstance(position.value, datetime)
            params["last"] = at(position.value) if by_time else position.value
            params["last_id"] = position.execution_id
            after = f"""
  AND ({value} {past} {{last:{kind}}}
       OR ({value} = {{last:{kind}}} AND execution_id {past} {{last_id:String}}))"""
        rows = self.rows(
            "executions",
            f"""SELECT {RUN_COLUMNS}
FROM {{db}}.executions FINAL
WHERE {_IN_RANGE}
  AND NOT has({{without:Array(String)}}, execution_id)
  AND (empty({{pipelines:Array(String)}}) OR has({{pipelines:Array(String)}}, pipeline_name))
  AND (empty({{states:Array(String)}}) OR has({{states:Array(String)}}, state))
  AND (empty({{triggers:Array(String)}}) OR has({{triggers:Array(String)}}, triggered_by))
  AND (empty({{jobs:Array(String)}})
       OR (has({{jobs:Array(String)}}, {{with_failed:String}}) AND {_WITH_FAILED})
       OR (has({{jobs:Array(String)}}, {{without_jobs:String}}) AND {_WITHOUT_JOBS})
       OR (has({{jobs:Array(String)}}, {{with_jobs:String}}) AND NOT {_WITHOUT_JOBS})){after}
ORDER BY {value} {way}, execution_id {way}
LIMIT {{limit:UInt32}}""",
            params,
        )
        return [history_execution(r) for r in rows]

    def run_groups(
        self, window: TimeRange, filters: RunFilters, without: Sequence[str] = ()
    ) -> List[RunGroup]:
        """The finished runs of the range that pass the filters on id and time, ``without``
        these ids, counted by everything else a list is filtered by."""
        params = {**window.params(), **_run_params(filters), "without": list(without)}
        rows = self.rows(
            "execution_counts",
            f"""SELECT pipeline_name, state, triggered_by, {_WITH_FAILED} AS failed,
       {_WITHOUT_JOBS} AS none, count() AS runs
FROM {{db}}.executions FINAL
WHERE {_IN_RANGE}
  AND NOT has({{without:Array(String)}}, execution_id)
GROUP BY pipeline_name, state, triggered_by, failed, none""",
            params,
        )
        return [
            RunGroup(
                r["pipeline_name"],
                r["state"],
                _blank_none(r["triggered_by"]),
                bool(r["failed"]),
                bool(r["none"]),
                int(r["runs"]),
            )
            for r in rows
        ]

    def execution(self, execution_id: str) -> Optional[Dict[str, Any]]:
        rows = self.rows(
            "execution",
            """SELECT """ + RUN_COLUMNS + """
FROM {db}.executions FINAL
WHERE execution_id = {execution_id:String}
LIMIT 1""",
            {"execution_id": execution_id},
        )
        return history_execution(rows[0]) if rows else None

    def execution_detail(self, execution: Mapping[str, Any]) -> Dict[str, Any]:
        """The breakdown of a run :meth:`execution` found. ``pipeline_name`` is in every
        filter: it leads the job table's sort key."""
        params = {
            "execution_id": execution["execution_id"],
            "pipeline": execution["pipeline_name"],
            "failed": JobState.FAILED,
            "cancelled": JobState.CANCELLED,
        }
        latest = self.rows(
            "execution_outcomes",
            """SELECT outcome, count() AS jobs FROM (
    SELECT job_id, argMax(outcome, completed_at) AS outcome
    FROM {db}.job_outcomes
    WHERE pipeline_name = {pipeline:String} AND execution_id = {execution_id:String}
    GROUP BY job_id
)
GROUP BY outcome""",
            params,
        )
        spread = self.rows(
            "execution_spread",
            """SELECT min(duration_ms) AS min_ms, quantiles(0.5, 0.9, 0.99)(duration_ms) AS q,
       max(duration_ms) AS max_ms, count() AS attempts
FROM {db}.job_outcomes
WHERE pipeline_name = {pipeline:String} AND execution_id = {execution_id:String}
  AND outcome != {cancelled:String}""",
            params,
        )
        # A cancelled job too: it may have failed before it was cancelled. A parked job retried
        # by hand keeps the count of its row before, which is then not counted again.
        failures = self.rows(
            "execution_failures",
            """SELECT countIf(outcome = {failed:String}) + sum(retry_count - if(
           arrayExists(e -> e.3 <= before, error_history), had, 0)) AS failures
FROM (
    SELECT outcome, retry_count, error_history,
           lagInFrame(completed_at) OVER attempts AS before,
           lagInFrame(retry_count) OVER attempts AS had
    FROM {db}.job_outcomes
    WHERE pipeline_name = {pipeline:String} AND execution_id = {execution_id:String}
    WINDOW attempts AS (PARTITION BY job_id ORDER BY completed_at
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)""",
            params,
        )
        slowest = self.rows(
            "execution_slowest",
            """SELECT job_id, outcome, duration_ms, records_output, completed_at
FROM {db}.job_outcomes
WHERE pipeline_name = {pipeline:String} AND execution_id = {execution_id:String}
ORDER BY duration_ms DESC, job_id
LIMIT 10""",
            params,
        )
        row = spread[0]  # as failures, an aggregate with no GROUP BY: always one row
        attempts = int(row["attempts"])
        quantiles = cast(Sequence[Any], row["q"])
        return {
            "execution": dict(execution),
            "jobs_by_outcome": {str(r["outcome"]): int(r["jobs"]) for r in latest},
            "failures": int(failures[0]["failures"]),
            "durations": {
                "min_ms": float_or_none(row["min_ms"]) if attempts else None,
                "p50_ms": float_or_none(quantiles[0]) if attempts else None,
                "p90_ms": float_or_none(quantiles[1]) if attempts else None,
                "p99_ms": float_or_none(quantiles[2]) if attempts else None,
                "max_ms": float_or_none(row["max_ms"]) if attempts else None,
            },
            "slowest_jobs": [
                {
                    "job_id": str(r["job_id"]),
                    "outcome": str(r["outcome"]),
                    "duration_ms": float(r["duration_ms"]),
                    "records_output": int(r["records_output"]),
                    "completed_at": iso(r["completed_at"]),
                }
                for r in slowest
            ],
        }

    def execution_jobs(
        self,
        execution: Mapping[str, Any],
        *,
        outcome: Optional[str],
        error_type: Optional[str],
        before: Optional[Tuple[datetime, str]],
        limit: int,
    ) -> List[Dict[str, Any]]:
        rows = self.rows(
            "execution_jobs",
            f"""SELECT {_JOB_FIELDS}
FROM {{db}}.job_outcomes
WHERE pipeline_name = {{pipeline:String}} AND execution_id = {{execution_id:String}}
  AND ({{outcome:String}} = '' OR outcome = {{outcome:String}})
  AND ({{error_type:String}} = '' OR error_type = {{error_type:String}}
       OR (error_type = '' AND {{error_type:String}} = {{no_type:String}}))
  AND ({{paged:UInt8}} = 0
       OR (completed_at, job_id)
          < ({{before_at:DateTime64(3, 'UTC')}}, {{before_id:String}}))
ORDER BY completed_at DESC, job_id DESC
LIMIT {{limit:UInt32}}""",
            {
                "execution_id": execution["execution_id"],
                "pipeline": execution["pipeline_name"],
                "outcome": outcome or "",
                "error_type": error_type or "",
                "no_type": NO_ERROR_TYPE,
                "paged": 1 if before else 0,
                "before_at": at(before[0] if before else datetime.now(timezone.utc)),
                "before_id": before[1] if before else "",
                "limit": limit,
            },
        )
        return [history_job(r) for r in rows]

    def lineage(self, execution_id: str, max_depth: int) -> Dict[str, Any]:
        """Every run started from ``execution_id``, level by level (one query a level, at
        most ``max_depth``), :data:`MAX_LINEAGE` runs at most. A request's id is its child
        run's, made from the job that asked: a run has one parent, so no run comes twice."""
        children: List[Dict[str, Any]] = []
        parents = [execution_id]
        truncated = False
        for _ in range(max_depth):
            rows = self.rows(
                "lineage",
                """SELECT s.child_execution_id AS execution_id, s.parent_execution_id,
       s.parent_job_id, s.target, s.status, s.records, s.depth, s.error,
       e.state AS state
FROM {db}.pipeline_starts AS s FINAL
LEFT JOIN (
    SELECT execution_id, state FROM {db}.executions FINAL
    WHERE parent_execution_id IN {parents:Array(String)}
) AS e ON e.execution_id = s.child_execution_id
WHERE s.parent_execution_id IN {parents:Array(String)}
ORDER BY s.depth, s.created_at, s.child_execution_id
LIMIT {limit:UInt32}""",
                {"parents": parents, "limit": MAX_LINEAGE - len(children) + 1},
            )
            level: List[str] = []
            for r in rows:
                child = str(r["execution_id"])
                if len(children) == MAX_LINEAGE:
                    truncated = True
                    break
                level.append(child)
                children.append(
                    {
                        "execution_id": child,
                        "parent_execution_id": str(r["parent_execution_id"]),
                        "parent_job_id": str(r["parent_job_id"]),
                        "pipeline": str(r["target"]),
                        "status": str(r["status"]),
                        "state": _blank_none(r["state"]),
                        "records": int(r["records"]),
                        "depth": int(r["depth"]),
                        "error": mask_error_text(_blank_none(r["error"])),
                    }
                )
            if truncated or not level:
                break
            parents = level
        return {"execution_id": execution_id, "children": children, "truncated": truncated}

    # ----- one job ------------------------------------------------------------------

    def job(self, job_id: str, execution: Optional[Mapping[str, Any]]) -> List[Dict[str, Any]]:
        """Every finished attempt of ``job_id``, newest first, each with its steps. With
        its run (``execution``) the read uses the tables' keys; without, it scans the
        history for the id."""
        where = "job_id = {job_id:String}"
        params: Dict[str, Any] = {"job_id": job_id}
        if execution is not None:
            where += (
                " AND pipeline_name = {pipeline:String}" " AND execution_id = {execution_id:String}"
            )
            params.update(
                pipeline=execution["pipeline_name"], execution_id=execution["execution_id"]
            )
        attempts = self.rows(
            "job",
            f"""SELECT {_JOB_FIELDS}, error_traceback, error_history, step_retries,
       started_pipelines, trace_id, trace_kept, error_trace_ids
FROM {{db}}.job_outcomes
WHERE {where}
ORDER BY completed_at DESC
LIMIT 20""",
            params,
        )
        if not attempts:
            return []
        # The attempts name the job's run and when they ended: the steps are read by the
        # table's keys, whichever way the job was found.
        ended = [a["completed_at"] for a in attempts]
        steps = self.rows(
            "job_steps",
            """SELECT completed_at, step_index, step_name, mode, concurrency, duration_ms,
       records_in, records_out, records_skipped, skip_reasons
FROM {db}.job_steps
WHERE pipeline_name = {pipeline:String}
  AND completed_at >= {first:DateTime64(3, 'UTC')}
  AND completed_at <= {last:DateTime64(3, 'UTC')}
  AND execution_id = {execution_id:String}
  AND job_id = {job_id:String}
ORDER BY completed_at DESC, step_index""",
            {
                "job_id": job_id,
                "pipeline": attempts[0]["pipeline_name"],
                "execution_id": attempts[0]["execution_id"],
                "first": at(min(ended)),
                "last": at(max(ended)),
            },
        )
        by_attempt: Dict[str, List[Dict[str, Any]]] = {}
        for s in steps:
            by_attempt.setdefault(iso(s["completed_at"]), []).append(
                {
                    "index": int(s["step_index"]),
                    "name": str(s["step_name"]),
                    "mode": str(s["mode"]),
                    "concurrency": None if s["concurrency"] is None else int(s["concurrency"]),
                    "duration_ms": float(s["duration_ms"]),
                    "records_in": int(s["records_in"]),
                    "records_out": int(s["records_out"]),
                    "records_skipped": int(s["records_skipped"]),
                    "skip_reasons": mask_url_passwords_in(
                        {
                            str(k): int(v)
                            for k, v in cast(Mapping[Any, Any], s["skip_reasons"]).items()
                        }
                    ),
                }
            )
        found: List[Dict[str, Any]] = []
        for r in attempts:
            attempt = history_job(r)
            attempt.update(
                error_traceback=mask_error_text(_blank_none(r["error_traceback"])),
                error_history=[
                    {**_error_entry(entry), "trace_id": _blank_none(trace_id)}
                    # Rows copied before the column was added have no trace ids.
                    for entry, trace_id in zip_longest(r["error_history"], r["error_trace_ids"])
                ],
                trace_id=_blank_none(r["trace_id"]),
                trace_kept=bool(r["trace_kept"]),
                step_retries=_counts(r["step_retries"]),
                started_pipelines=_counts(r["started_pipelines"]),
                steps=by_attempt.get(attempt["completed_at"], []),
            )
            found.append(attempt)
        return found


_JOB_FIELDS = """job_id, execution_id, pipeline_name, outcome, error_type, error_message,
       attempts, retry_count, records_input, records_output, records_skipped,
       records_deduplicated, destination_type, duration_ms, skip_reason, created_at,
       completed_at"""


def _error_type(row: Mapping[str, Any], parts: int) -> Dict[str, Any]:
    message, job_id, execution_id = cast(Sequence[Any], row["sample"])
    failed_jobs = int(row["failed_jobs"])
    over_time = [0] * parts
    for part, failures in zip(*cast(Sequence[Sequence[Any]], row["by_part"])):
        over_time[int(part)] = int(failures)
    return {
        "error_type": str(row["error_type"]) or NO_ERROR_TYPE,
        "failures": int(row["failures"]),
        "failed_jobs": failed_jobs,
        "runs": int(row["runs"]),
        "first_seen": iso(row["first_seen"]),
        "last_seen": iso(row["last_seen"]),
        "sample_message": mask_error_text(_blank_none(message)),
        # Without a failed job the message is of an attempt that worked later: no job to open.
        "sample_job_id": str(job_id) if failed_jobs else None,
        "sample_execution_id": str(execution_id) if failed_jobs else None,
        "over_time": over_time,
    }


def _error_entry(entry: Any) -> Dict[str, Any]:
    """One ``error_history`` element: clickhouse-connect reads a named tuple as a dict
    (``{type, message, at}``), a plain one as a tuple."""
    if isinstance(entry, Mapping):
        item = cast(Mapping[str, Any], entry)
        kind, message, at = item.get("type"), item.get("message"), item.get("at")
    else:
        kind, message, at = cast(Sequence[Any], entry)
    return {
        "type": str(kind),
        "message": mask_error_text(str(message)) or "",
        "at": maybe_iso(at),
    }


def _counts(value: Any) -> Dict[str, int]:
    return {str(k): int(v) for k, v in cast(Mapping[Any, Any], value).items()}


def history_execution(row: Mapping[str, Any]) -> Dict[str, Any]:
    """A copied run under the names of ``GET /executions``, counted as that list counts.

    The table keeps the jobs by history outcome, where a job dropped by ``SkipJob`` is
    ``skipped`` and a deduplicated one is neither completed; the execution row's
    ``jobs_completed`` (``execution.count_columns``) holds all three, so they are added
    back: a run's numbers must not change when it moves from Postgres to the history.
    """
    deduplicated = int(row["jobs_deduplicated"])
    return {
        "execution_id": str(row["execution_id"]),
        "pipeline_name": str(row["pipeline_name"]),
        "state": str(row["state"]),
        "source": "history",
        "triggered_by": _blank_none(row["triggered_by"]),
        "mode": _blank_none(row["mode"]),
        "parent_execution_id": _blank_none(row["parent_execution_id"]),
        "depth": int(row["depth"]),
        "total_jobs": int(row["total_jobs"]),
        "jobs_completed": int(row["jobs_completed"]) + int(row["jobs_skipped"]) + deduplicated,
        "jobs_failed": int(row["jobs_failed"]),
        "deduplicated_jobs": deduplicated,
        "records_in": int(row["records_in"]),
        "records_out": int(row["records_out"]),
        "records_skipped": int(row["records_skipped"]),
        "records_deduplicated": int(row["records_deduplicated"]),
        "error_message": mask_error_text(_blank_none(row["error_message"])),
        "created_at": iso(row["created_at"]),
        "started_at": maybe_iso(row["started_at"]),
        "completed_at": maybe_iso(row["completed_at"]),
    }


def _reasons(rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Reasons to skip, masked: a row copied by an older release holds what the step wrote.
    Those that become the same are one, seen last when the later was."""
    found: Dict[Tuple[Any, Any], Dict[str, Any]] = {}
    for row in rows:
        step = str(row["step_name"]) if "step_name" in row else None
        reason, seen = mask_url_passwords_in_text(str(row["reason"])), iso(row["last_seen"])
        known = found.setdefault(
            (step, reason), {"step": step, "reason": reason, "count": 0, "last_seen": seen}
        )
        known["count"] += int(row["count"])
        known["last_seen"] = max(known["last_seen"], seen)
    return sorted(found.values(), key=lambda one: -one["count"])


def history_job(row: Mapping[str, Any]) -> Dict[str, Any]:
    return {
        "job_id": str(row["job_id"]),
        "execution_id": str(row["execution_id"]),
        "pipeline_name": str(row["pipeline_name"]),
        "outcome": str(row["outcome"]),
        "error_type": _blank_none(row["error_type"]),
        "error_message": mask_error_text(_blank_none(row["error_message"])),
        "attempts": int(row["attempts"]),
        "retry_count": int(row["retry_count"]),
        "records_input": int(row["records_input"]),
        "records_output": int(row["records_output"]),
        "records_skipped": int(row["records_skipped"]),
        "records_deduplicated": int(row["records_deduplicated"]),
        "destination_type": _blank_none(row["destination_type"]),
        "duration_ms": float(row["duration_ms"]),
        "skip_reason": mask_url_passwords_in_text(_blank_none(row["skip_reason"])),
        "created_at": iso(row["created_at"]),
        "completed_at": iso(row["completed_at"]),
    }


# ----- cursors ----------------------------------------------------------------------


def encode_cursor(at: str, key: str) -> str:
    """The position after a row (its time, ISO, and its id) as an opaque string."""
    return base64.urlsafe_b64encode(f"{at}|{key}".encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> Tuple[datetime, str]:
    try:
        text = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        at, _, key = text.partition("|")
        return asked(datetime.fromisoformat(at)), key
    except (binascii.Error, UnicodeDecodeError, ValueError):
        raise QueryError("cursor is not one an answer gave") from None


def encode_run_cursor(position: RunPosition, order: RunOrder, now: datetime) -> str:
    """The position after a run in a list, with the order it is a position of and the time
    open runs are measured to, as an opaque string."""
    value = position.value.isoformat() if order.sort == "created_at" else position.value
    parts = [order.sort, order.descending, value, position.execution_id, iso(now)]
    return base64.urlsafe_b64encode(json.dumps(parts).encode()).decode().rstrip("=")


def decode_run_cursor(cursor: str, order: RunOrder) -> Tuple[RunPosition, datetime]:
    try:
        text = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        sort, descending, value, run_id, now = json.loads(text)
        if (sort, descending) != (order.sort, order.descending):
            raise QueryError("cursor is of a list in another order")
        by_time = order.sort == "created_at"
        kind = str if by_time or order.sort == "pipeline" else int
        if type(value) is not kind or type(run_id) is not str:
            raise ValueError("another type")
        if "\0" in f"{value}{run_id}".encode().decode():
            raise ValueError("a text neither store holds")
        value = asked(datetime.fromisoformat(str(value))) if by_time else value
        return RunPosition(value, run_id), asked(datetime.fromisoformat(now))
    except (binascii.Error, UnicodeDecodeError, ValueError, TypeError, RecursionError):
        raise QueryError("cursor is not one an answer gave") from None
