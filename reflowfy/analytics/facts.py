"""Postgres rows as history rows: one function per table, each value under the
name of its column.

Each takes the row as a route returns it (``public_row``: ``to_dict()`` through
``redact_row``), so nothing leaves Postgres that a route would not show: no job payload
or raw params, credentials masked in messages and tracebacks. The ``stats`` JSON is
exploded into typed columns here; a key missing from older rows becomes its zero.
:func:`fitted` then makes every value one its column can hold: ClickHouse refuses a whole
batch for one value, and the sync would send that batch again for ever.
"""

import json
from datetime import datetime, timezone
from functools import lru_cache, partial
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, cast

from reflowfy.analytics import schema
from reflowfy.store.states import JobState

#: One history row: column -> value.
Row = Dict[str, Any]

#: What a job's outcome is called in history. Postgres has no ``skipped`` state: a job
#: dropped with ``SkipJob`` is stored ``completed`` with ``stats.skip_reason``.
SKIPPED = "skipped"


def utc(moment: datetime) -> datetime:
    """A stored time (naive UTC, the database's clock) as an aware UTC datetime: the
    ClickHouse client reads a naive one in this process's local timezone."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _time(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    return utc(value if isinstance(value, datetime) else datetime.fromisoformat(str(value)))


def _required_time(value: Any, field: str) -> datetime:
    moment = _time(value)
    if moment is None:
        raise ValueError(f"a finished row has no {field}")
    return moment


def _int(value: Any) -> int:
    return int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else 0


def _str(value: Any) -> str:
    return "" if value is None else str(value)


def _counts(value: Any) -> Dict[str, int]:
    """A ``{name: count}`` map; anything else (absent, malformed) is empty."""
    if not isinstance(value, Mapping):
        return {}
    return {str(k): _int(v) for k, v in cast(Mapping[Any, Any], value).items()}


def _stats(row: Mapping[str, Any]) -> Dict[str, Any]:
    stats = row.get("stats")
    return dict(cast(Mapping[str, Any], stats)) if isinstance(stats, Mapping) else {}


def outcome_of(state: str, stats: Mapping[str, Any]) -> str:
    """``skipped`` for a job dropped by ``SkipJob``; otherwise its state."""
    if state == JobState.COMPLETED and stats.get("skip_reason"):
        return SKIPPED
    return state


def _truncated(text: Any, limit: int) -> str:
    value = _str(text)
    return value if len(value) <= limit else value[:limit] + "…"


def _error_history(value: Any) -> List[Tuple[str, str, Optional[datetime]]]:
    if not isinstance(value, list):
        return []
    entries: List[Tuple[str, str, Optional[datetime]]] = []
    for entry in cast(List[Any], value):
        if isinstance(entry, Mapping):
            item = cast(Mapping[str, Any], entry)
            entries.append(
                (_str(item.get("type")), _str(item.get("message")), _time(item.get("at")))
            )
    return entries


def _error_trace_ids(value: Any) -> List[str]:
    """The trace of each failed run of ``_error_history``, by position (blank: none)."""
    if not isinstance(value, list):
        return []
    return [
        _str(cast(Mapping[str, Any], entry).get("trace_id"))
        for entry in cast(List[Any], value)
        if isinstance(entry, Mapping)
    ]


def _started_runs(value: Any) -> Dict[str, int]:
    """``started_pipelines: {target: {runs, records}}`` as runs per target."""
    if not isinstance(value, Mapping):
        return {}
    runs: Dict[str, int] = {}
    for target, entry in cast(Mapping[Any, Any], value).items():
        if isinstance(entry, Mapping):
            runs[str(target)] = _int(cast(Mapping[str, Any], entry).get("runs"))
    return runs


def job_outcome_row(
    row: Mapping[str, Any], pipeline_name: str, depth: int, traceback_max_chars: int
) -> Row:
    """One finished job (``job_outcomes``), from ``Job.summary_dict`` redacted;
    ``pipeline_name`` and ``depth`` are its execution's. A job cancelled before it ran
    has no stats: zero counts."""
    stats = _stats(row)
    state = _str(row.get("state"))
    return {
        "job_id": _str(row.get("job_id")),
        "execution_id": _str(row.get("execution_id")),
        "pipeline_name": pipeline_name,
        "outcome": outcome_of(state, stats),
        "state": state,
        "error_type": _str(stats.get("error_type")),
        "error_message": _str(row.get("error_message")),
        "error_traceback": _truncated(row.get("error_traceback"), traceback_max_chars),
        "batch_number": _int(row.get("batch_number")),
        "attempts": _int(row.get("attempts")),
        "retry_count": _int(stats.get("retry_count")),
        "depth": depth,
        "records_input": _int(stats.get("records_input")),
        "records_output": _int(stats.get("records_output")),
        "records_skipped": _int(stats.get("records_skipped")),
        "records_deduplicated": _int(stats.get("records_deduplicated")),
        "destinations": _int(stats.get("destinations")),
        "destinations_failed_optional": _int(stats.get("destinations_failed_optional")),
        "destination_type": _str(stats.get("destination_type")),
        "duration_ms": float(stats.get("duration_seconds") or 0) * 1000,
        "destination_write_ms": float(stats.get("destination_write_time") or 0) * 1000,
        "step_retries": _counts(stats.get("step_retries")),
        "error_history": _error_history(stats.get("error_history")),
        "skip_reason": _str(stats.get("skip_reason")),
        "skip_reasons": _counts(stats.get("record_skip_reasons")),
        "started_pipelines": _started_runs(stats.get("started_pipelines")),
        "created_at": _required_time(row.get("created_at"), "created_at"),
        "dispatched_at": _time(row.get("dispatched_at")),
        "completed_at": _required_time(row.get("completed_at"), "completed_at"),
        "trace_id": _str(stats.get("trace_id")),
        "trace_kept": bool(stats.get("trace_kept")),
        "error_trace_ids": _error_trace_ids(stats.get("error_history")),
    }


def job_step_rows(row: Mapping[str, Any], pipeline_name: str) -> List[Row]:
    """Each step the job ran (``stats.steps``, ``job_steps``); none for a job
    that ran no step."""
    steps = _stats(row).get("steps")
    if not isinstance(steps, list):
        return []
    completed_at = _required_time(row.get("completed_at"), "completed_at")
    rows: List[Row] = []
    for index, entry in enumerate(cast(List[Any], steps)):
        if not isinstance(entry, Mapping):
            continue
        step = cast(Mapping[str, Any], entry)
        reasons = _counts(step.get("skip_reasons"))
        concurrency = step.get("concurrency")
        rows.append(
            {
                "job_id": _str(row.get("job_id")),
                "execution_id": _str(row.get("execution_id")),
                "pipeline_name": pipeline_name,
                "step_index": index,
                "step_name": _str(step.get("name")),
                "mode": _str(step.get("mode")),
                "concurrency": _int(concurrency) if concurrency is not None else None,
                "duration_ms": float(step.get("duration_ms") or 0),
                "records_in": _int(step.get("records_in")),
                "records_out": _int(step.get("records_out")),
                "records_skipped": sum(reasons.values()),
                "skip_reasons": reasons,
                "completed_at": completed_at,
            }
        )
    return rows


def execution_row(row: Mapping[str, Any], job_counts: Mapping[str, int]) -> Row:
    """One finished execution (``executions``). ``job_counts`` are its jobs
    by history outcome (``outcome_of``): the row's own counters have no cancelled or
    skipped."""
    params = row.get("runtime_params")
    return {
        "execution_id": _str(row.get("execution_id")),
        "pipeline_name": _str(row.get("pipeline_name")),
        "state": _str(row.get("state")),
        "triggered_by": _str(row.get("triggered_by")),
        "mode": _str(row.get("mode")),
        "parent_execution_id": _str(row.get("parent_execution_id")),
        "depth": _int(row.get("depth")),
        "no_data": bool(row.get("no_data")),
        "total_jobs": _int(row.get("total_jobs")),
        "jobs_completed": job_counts.get(JobState.COMPLETED, 0),
        "jobs_failed": job_counts.get(JobState.FAILED, 0),
        "jobs_deduplicated": job_counts.get(JobState.DEDUPLICATED, 0),
        "jobs_cancelled": job_counts.get(JobState.CANCELLED, 0),
        "jobs_skipped": job_counts.get(SKIPPED, 0),
        "records_in": _int(row.get("records_in")),
        "records_out": _int(row.get("records_out")),
        "records_skipped": _int(row.get("records_skipped")),
        "records_deduplicated": _int(row.get("records_deduplicated")),
        "rate_limit": row.get("rate_limit"),
        "record_rate_limit": row.get("record_rate_limit"),
        "error_message": _str(row.get("error_message")),
        "hook_error": _str(row.get("hook_error")),
        "params_redacted": json.dumps(
            params if params is not None else {}, sort_keys=True, default=str
        ),
        "created_at": _required_time(row.get("created_at"), "created_at"),
        "started_at": _time(row.get("started_at")),
        "completed_at": _required_time(row.get("completed_at"), "completed_at"),
    }


def pipeline_start_row(row: Mapping[str, Any]) -> Row:
    """One child-run request (``pipeline_starts``); its latest status wins."""
    return {
        "child_execution_id": _str(row.get("execution_id")),
        "parent_execution_id": _str(row.get("parent_execution_id")),
        "parent_job_id": _str(row.get("parent_job_id")),
        "target": _str(row.get("pipeline_name")),
        "status": _str(row.get("status")),
        "records": _int(row.get("records")),
        "depth": _int(row.get("depth")),
        "rate_limit": row.get("rate_limit"),
        "error": _str(row.get("error")),
        "created_at": _required_time(row.get("created_at"), "created_at"),
        "started_at": _time(row.get("started_at")),
        "updated_at": _required_time(row.get("updated_at"), "updated_at"),
    }


# ----- values their columns can hold ---------------------------------------------------

_Fit = Callable[[Any], Any]


def fitted(table: str, rows: Sequence[Row]) -> Tuple[List[Tuple[Any, ...]], Dict[str, int]]:
    """``rows`` in the order of ``schema.filled_columns``, with every value one its column
    can hold, and how many were changed, by column: a number past the column's range is its
    limit, and text that is not Unicode (half of a surrogate pair, from a cut emoji) has
    ``?`` in its place. A row that does not hold exactly the table's columns is a
    ``ValueError``."""
    fits = _fits(table)
    changed: Dict[str, int] = {}
    good: List[Tuple[Any, ...]] = []
    for row in rows:
        if row.keys() != fits.keys():
            raise ValueError(f"not {table}'s columns: {sorted(row.keys() ^ fits.keys())}")
        values = tuple(fit(row[column]) for column, fit in fits.items())
        for column, value in zip(fits, values):
            if value is not row[column]:
                changed[column] = changed.get(column, 0) + 1
        good.append(values)
    return good, changed


@lru_cache(maxsize=None)
def _fits(table: str) -> Dict[str, _Fit]:
    """What makes a value one its column can hold, by column in the order they are sent."""
    types = schema.column_types(table)
    return {column: _fit(types[column]) for column in schema.filled_columns(table)}


def _fit(kind: str) -> _Fit:
    """What makes a value one the ClickHouse type ``kind`` holds (the same object if it
    already is)."""
    outer, _, rest = kind.partition("(")
    inner = rest[:-1]
    if outer in ("LowCardinality", "Nullable"):
        return _fit(inner)
    if outer == "String":
        return _text
    if outer.startswith("UInt"):
        return partial(_within, 2 ** int(outer[4:]) - 1)
    if outer == "Array":
        return partial(_each, _fit(inner))
    if outer == "Tuple":  # (name type, ...)
        return partial(_fields, [_fit(f.split(" ", 1)[1]) for f in inner.split(", ")])
    if outer == "Map":
        key, value = inner.split(", ")
        return partial(_entries, _fit(key), _fit(value))
    return _as_is


def _as_is(value: Any) -> Any:
    return value


def _text(value: str) -> str:
    try:
        value.encode()
    except UnicodeEncodeError:
        return value.encode(errors="replace").decode()
    return value


def _within(top: int, value: Optional[int]) -> Optional[int]:
    return None if value is None else max(0, min(value, top))


def _each(fit: _Fit, value: List[Any]) -> List[Any]:
    fits = [fit(item) for item in value]
    return value if _same(value, fits) else fits


def _fields(fits: Sequence[_Fit], value: Tuple[Any, ...]) -> Tuple[Any, ...]:
    new = tuple(fit(item) for fit, item in zip(fits, value))
    return value if _same(value, new) else new


def _entries(key: _Fit, count: _Fit, value: Dict[Any, Any]) -> Dict[Any, Any]:
    keys, counts = [key(k) for k in value], [count(v) for v in value.values()]
    if _same(list(value), keys) and _same(list(value.values()), counts):
        return value
    return dict(zip(keys, counts))


def _same(old: Sequence[Any], new: Sequence[Any]) -> bool:
    return all(a is b for a, b in zip(old, new))
