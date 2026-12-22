"""Postgres rows as history rows: one function per table, in the column order of
``schema.*_COLUMNS``.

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

Row = Tuple[Any, ...]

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
    """One finished job (``schema.JOB_COLUMNS``), from ``Job.summary_dict`` redacted;
    ``pipeline_name`` and ``depth`` are its execution's. A job cancelled before it ran
    has no stats: zero counts."""
    stats = _stats(row)
    state = _str(row.get("state"))
    return (
        _str(row.get("job_id")),
        _str(row.get("execution_id")),
        pipeline_name,
        outcome_of(state, stats),
        state,
        _str(stats.get("error_type")),
        _str(row.get("error_message")),
        _truncated(row.get("error_traceback"), traceback_max_chars),
        _int(row.get("batch_number")),
        _int(row.get("attempts")),
        _int(stats.get("retry_count")),
        depth,
        _int(stats.get("records_input")),
        _int(stats.get("records_output")),
        _int(stats.get("records_skipped")),
        _int(stats.get("records_deduplicated")),
        _int(stats.get("destinations")),
        _int(stats.get("destinations_failed_optional")),
        _str(stats.get("destination_type")),
        float(stats.get("duration_seconds") or 0) * 1000,
        float(stats.get("destination_write_time") or 0) * 1000,
        _counts(stats.get("step_retries")),
        _error_history(stats.get("error_history")),
        _str(stats.get("skip_reason")),
        _counts(stats.get("record_skip_reasons")),
        _started_runs(stats.get("started_pipelines")),
        _required_time(row.get("created_at"), "created_at"),
        _time(row.get("dispatched_at")),
        _required_time(row.get("completed_at"), "completed_at"),
        _str(stats.get("trace_id")),
        bool(stats.get("trace_kept")),
        _error_trace_ids(stats.get("error_history")),
    )


def job_step_rows(row: Mapping[str, Any], pipeline_name: str) -> List[Row]:
    """Each step the job ran (``stats.steps``, ``schema.STEP_COLUMNS``); none for a job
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
            (
                _str(row.get("job_id")),
                _str(row.get("execution_id")),
                pipeline_name,
                index,
                _str(step.get("name")),
                _str(step.get("mode")),
                _int(concurrency) if concurrency is not None else None,
                float(step.get("duration_ms") or 0),
                _int(step.get("records_in")),
                _int(step.get("records_out")),
                sum(reasons.values()),
                reasons,
                completed_at,
            )
        )
    return rows


def execution_row(row: Mapping[str, Any], job_counts: Mapping[str, int]) -> Row:
    """One finished execution (``schema.EXECUTION_COLUMNS``). ``job_counts`` are its jobs
    by history outcome (``outcome_of``): the row's own counters have no cancelled or
    skipped."""
    params = row.get("runtime_params")
    return (
        _str(row.get("execution_id")),
        _str(row.get("pipeline_name")),
        _str(row.get("state")),
        _str(row.get("triggered_by")),
        _str(row.get("mode")),
        _str(row.get("parent_execution_id")),
        _int(row.get("depth")),
        bool(row.get("no_data")),
        _int(row.get("total_jobs")),
        job_counts.get(JobState.COMPLETED, 0),
        job_counts.get(JobState.FAILED, 0),
        job_counts.get(JobState.DEDUPLICATED, 0),
        job_counts.get(JobState.CANCELLED, 0),
        job_counts.get(SKIPPED, 0),
        _int(row.get("records_in")),
        _int(row.get("records_out")),
        _int(row.get("records_skipped")),
        _int(row.get("records_deduplicated")),
        row.get("rate_limit"),
        row.get("record_rate_limit"),
        _str(row.get("error_message")),
        _str(row.get("hook_error")),
        json.dumps(params if params is not None else {}, sort_keys=True, default=str),
        _required_time(row.get("created_at"), "created_at"),
        _time(row.get("started_at")),
        _required_time(row.get("completed_at"), "completed_at"),
    )


def pipeline_start_row(row: Mapping[str, Any]) -> Row:
    """One child-run request (``schema.START_COLUMNS``); its latest status wins."""
    return (
        _str(row.get("execution_id")),
        _str(row.get("parent_execution_id")),
        _str(row.get("parent_job_id")),
        _str(row.get("pipeline_name")),
        _str(row.get("status")),
        _int(row.get("records")),
        _int(row.get("depth")),
        row.get("rate_limit"),
        _str(row.get("error")),
        _required_time(row.get("created_at"), "created_at"),
        _time(row.get("started_at")),
        _required_time(row.get("updated_at"), "updated_at"),
    )


# ----- values their columns can hold ---------------------------------------------------

_Fit = Callable[[Any], Any]


def fitted(table: str, rows: Sequence[Row]) -> Tuple[List[Row], Dict[str, int]]:
    """``rows`` with every value one its column can hold, and how many were changed, by
    column: a number past the column's range is its limit, and text that is not Unicode
    (half of a surrogate pair, from a cut emoji) has ``?`` in its place."""
    fits = _fits(table)
    changed: Dict[str, int] = {}
    good: List[Row] = []
    for row in rows:
        values = list(row)
        for index, column, fit in fits:
            values[index] = fit(row[index])
            if values[index] is not row[index]:
                changed[column] = changed.get(column, 0) + 1
        good.append(tuple(values))
    return good, changed


@lru_cache(maxsize=None)
def _fits(table: str) -> List[Tuple[int, str, _Fit]]:
    """The columns of ``table`` a value may not fit: position, name and what makes it."""
    types = schema.column_types(table)
    fits = [(i, column, _fit(types[column])) for i, column in enumerate(schema.COLUMNS[table])]
    return [one for one in fits if one[2] is not _as_is]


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
