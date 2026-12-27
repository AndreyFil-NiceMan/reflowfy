"""What the jobs table says over time, for the console: jobs finished per minute of one
execution, jobs and records per hour or per step of a range across all of them, failed jobs
grouped by error type, and a job's payload with its long lists cut short.

Every grouping is done by the database (one query per answer, never a row per job), over
``jobs.completed_at`` (``idx_jobs_completed_at``) or one execution's recent jobs
(``idx_jobs_execution_completed_at``). Times are naive UTC, as stored.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple, cast

from sqlalchemy import extract, func, select, union_all
from sqlalchemy.orm import Session

from reflowfy.core.secrets import mask_error_text
from reflowfy.store.db_clock import database_now
from reflowfy.store.models import Execution, Job
from reflowfy.store.states import JobState

#: How many items of a list in a job payload the console is shown (a push job holds its records).
PAYLOAD_LIST_SHOWN = 20

#: A failed job's error type, as the worker stored it in the job's stats (None before it did).
ERROR_TYPE = Job.stats["error_type"].as_string()


def naive_utc(moment: datetime) -> datetime:
    """Times are stored as naive UTC; a query value with an offset is converted. One that
    leaves the calendar on the way is the calendar's end, as far as any stored time goes."""
    if moment.tzinfo is None:
        return moment
    try:
        return moment.astimezone(timezone.utc).replace(tzinfo=None)
    except OverflowError:
        return datetime.min if moment.year == 1 else datetime.max


def _bucket(seconds: int) -> Any:
    """The number of the ``seconds``-long interval ``completed_at`` falls in, since 1970."""
    return func.floor(extract("epoch", Job.completed_at) / seconds)


def _at(epoch_seconds: int) -> datetime:
    """The naive UTC time ``epoch_seconds`` after 1970."""
    return datetime.fromtimestamp(epoch_seconds, timezone.utc).replace(tzinfo=None)


def _epoch(at: datetime) -> float:
    return at.replace(tzinfo=timezone.utc).timestamp()


def finished_per_minute(
    db: Session, execution_id: str, minutes: int = 30, now: Optional[datetime] = None
) -> List[int]:
    """Jobs of the execution that finished in each of the last ``minutes`` minutes, oldest
    first; the last entry is the minute in progress."""
    now = now or database_now(db)  # completed_at is the database's clock
    current = int(_epoch(now) // 60)
    first = current - minutes + 1
    bucket = _bucket(60)
    rows = (
        db.query(bucket, func.count())
        .filter(
            Job.execution_id == execution_id,
            Job.state.in_(JobState.FINISHED),
            Job.completed_at >= _at(first * 60),
        )
        .group_by(bucket)
        .all()
    )
    counts = {int(b): int(n) for b, n in rows}
    return [counts.get(m, 0) for m in range(first, current + 1)]


def _finished_jobs(
    db: Session, start: datetime, end: datetime, by: Sequence[Any], *sums: Any
) -> Sequence[Any]:
    """The jobs that finished in ``[start, end)``, in one read: rows of (``*by``, state, jobs,
    records sent, ``*sums``), a group each. ``by`` may name the job's execution.

    The records sent are ``processed_records``, which the worker writes with the stats:
    parsing the stats JSON of every job in a range is most of what such a read costs. Not a
    failed job's: ``/retry-failed`` clears the stats alone, so a job whose worker is then
    lost still has the count of its try before. Its stats say it, in a SELECT of their own,
    or every job's stats would be carried through the grouping (sorted on disk).
    """

    def of(states: Sequence[str], sent: Any) -> Any:
        return (
            select(*by, Job.state, func.count(), func.coalesce(func.sum(sent), 0), *sums)
            .select_from(Job)
            # Every job has its execution; an outer join is one Postgres leaves out when
            # `by` does not name it.
            .outerjoin(Execution, Execution.execution_id == Job.execution_id)
            .where(Job.completed_at >= start, Job.completed_at < end, Job.state.in_(states))
            .group_by(*by, Job.state)
        )

    succeeded = [state for state in JobState.FINISHED if state != JobState.FAILED]
    return db.execute(
        union_all(
            of(succeeded, Job.processed_records),
            of([JobState.FAILED], Job.stats["records_output"].as_integer()),
        )
    ).all()


def hourly(db: Session, since: datetime, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    """Jobs finished in each hour from ``since`` to now (the last hour in progress), by
    outcome, with the records they fetched and sent."""
    now = now or database_now(db)  # completed_at is the database's clock
    first, last = int(_epoch(since) // 3600), int(_epoch(now) // 3600)
    rows = _finished_jobs(
        db,
        since,
        _at((last + 1) * 3600),  # not one finished after `now`
        [_bucket(3600)],
        func.coalesce(func.sum(Job.stats["records_input"].as_integer()), 0),
    )
    hours: Dict[int, Dict[str, Any]] = {
        h: {
            "hour": _at(h * 3600).isoformat(),
            **{finished: 0 for finished in JobState.FINISHED},
            "records_in": 0,
            "records_out": 0,
        }
        for h in range(first, last + 1)
    }
    for b, state, count, records_out, records_in in rows:
        entry = hours[int(b)]
        entry[state] += int(count)
        entry["records_in"] += int(records_in)
        entry["records_out"] += int(records_out)
    return list(hours.values())


def steps_of(since: datetime, until: datetime, step: int) -> range:
    """The numbers (since 1970) of the ``step``-second intervals ``[since, until)`` touches."""
    return range(int(_epoch(since) // step), math.ceil(_epoch(until) / step))


def timeline(db: Session, since: datetime, until: datetime, step: int) -> Dict[str, Any]:
    """The jobs that finished in ``[since, until)``, by outcome with the records they sent:
    in all, per ``step`` seconds (whole steps since 1970, so the first and the last bucket
    may reach past the range but count only what is in it), per pipeline, and in the range
    as long just before."""

    def counted(rows: Sequence[Any]) -> Dict[str, int]:
        """(..., state, jobs, records) rows added up."""
        total = {**{state: 0 for state in JobState.FINISHED}, "records_out": 0}
        for *_, state, jobs, sent in rows:
            total[state] += int(jobs)
            total["records_out"] += int(sent)
        return total

    # One read, so the steps and the pipelines add up to the same total.
    in_range = _finished_jobs(db, since, until, [_bucket(step), Execution.pipeline_name])
    per_step: Dict[int, List[Any]] = {}
    per_pipeline: Dict[str, List[Any]] = {}
    for row in in_range:
        per_step.setdefault(int(row[0]), []).append(row)
        per_pipeline.setdefault(str(row[1]), []).append(row)
    before = _finished_jobs(db, since - (until - since), since, [])
    return {
        "total": counted(in_range),
        "before": counted(before),
        "buckets": [
            {"at": _at(n * step).isoformat(), **counted(per_step.get(n, []))}
            for n in steps_of(since, until, step)
        ],
        "pipelines": [
            {"pipeline": name, **counted(rows)} for name, rows in sorted(per_pipeline.items())
        ],
    }


def failures_over_time(
    db: Session,
    since: datetime,
    until: datetime,
    parts: int,
    *,
    pipeline: Optional[str] = None,
    error_type: Optional[str] = None,
) -> Dict[Optional[str], Dict[int, int]]:
    """The failed jobs of :func:`error_groups` by error type, in each of the ``parts`` equal
    parts of ``[since, until)`` that has any (0 is the oldest)."""
    seconds = (until - since).total_seconds() / parts
    part = func.floor((extract("epoch", Job.completed_at) - _epoch(since)) / seconds)
    query = db.query(ERROR_TYPE, part, func.count()).filter(
        *_failed_jobs(pipeline, error_type, since, until)
    )
    if pipeline is not None:
        query = query.join(Execution, Execution.execution_id == Job.execution_id)
    found: Dict[Optional[str], Dict[int, int]] = {}
    for kind, n, count in query.group_by(ERROR_TYPE, part).all():
        # A time a rounding error away from an edge stays inside the range.
        inside = min(max(int(n), 0), parts - 1)
        counts = found.setdefault(kind, {})
        counts[inside] = counts.get(inside, 0) + int(count)
    return found


def _failed_jobs(
    pipeline: Optional[str],
    error_type: Optional[str],
    since: Optional[datetime],
    until: Optional[datetime],
) -> List[Any]:
    """The filters both error reads share (``pipeline`` needs the execution joined)."""
    filters: List[Any] = [Job.state == JobState.FAILED]
    if pipeline is not None:
        filters.append(Execution.pipeline_name == pipeline)
    if error_type is not None:
        filters.append(ERROR_TYPE == error_type)
    if since is not None:
        filters.append(Job.completed_at >= since)
    if until is not None:
        filters.append(Job.completed_at < until)
    return filters


def error_groups(
    db: Session,
    *,
    execution_id: Optional[str] = None,
    pipeline: Optional[str] = None,
    error_type: Optional[str] = None,
    since: Optional[datetime] = None,
    until: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Failed jobs grouped by error type, the largest group first: how many, when the
    first and the last failed, in how many executions, the pipelines they belong to, and one
    job of each with its execution and (masked) message. ``error_type`` is None for a job
    with no type in its stats: one failed by the lease sweep (its worker was lost), or from
    before the worker stored it.
    """
    query = (
        db.query(
            ERROR_TYPE,
            Execution.pipeline_name,
            func.count(),
            func.count(func.distinct(Job.execution_id)),
            func.min(Job.completed_at),
            func.max(Job.completed_at),
            func.min(Job.job_id),
        )
        .join(Execution, Execution.execution_id == Job.execution_id)
        .filter(*_failed_jobs(pipeline, error_type, since, until))
    )
    if execution_id is not None:
        query = query.filter(Job.execution_id == execution_id)

    groups: Dict[Optional[str], Dict[str, Any]] = {}
    for kind, name, count, runs, first, last, sample in query.group_by(
        ERROR_TYPE, Execution.pipeline_name
    ).all():
        group = groups.setdefault(
            kind,
            {
                "error_type": kind,
                "count": 0,
                "executions": 0,
                "pipelines": [],
                "first_failed_at": first,
                "last_failed_at": last,
                "sample_job_id": sample,
            },
        )
        group["count"] += int(count)
        group["executions"] += int(runs)  # an execution belongs to one pipeline
        group["pipelines"].append(name)
        # A failed job's completed_at may be NULL (failed before it was set): ignored.
        times = [t for t in (group["first_failed_at"], first) if t is not None]
        group["first_failed_at"] = min(times, default=None)
        times = [t for t in (group["last_failed_at"], last) if t is not None]
        group["last_failed_at"] = max(times, default=None)
        group["sample_job_id"] = min(group["sample_job_id"], sample)

    samples = _samples(db, [g["sample_job_id"] for g in groups.values()]) if groups else {}
    ordered = sorted(groups.values(), key=lambda g: (-g["count"], g["error_type"] or ""))
    for group in ordered:
        group["pipelines"] = sorted(group["pipelines"])
        group["sample_execution_id"], group["sample_error_message"] = samples.get(
            group["sample_job_id"], (None, None)
        )
        for key in ("first_failed_at", "last_failed_at"):
            group[key] = group[key].isoformat() if group[key] else None
    return ordered


def _samples(db: Session, job_ids: Sequence[str]) -> Dict[str, Tuple[str, Optional[str]]]:
    """Each job's execution and its (masked) error message."""
    rows = (
        db.query(Job.job_id, Job.execution_id, Job.error_message)
        .filter(Job.job_id.in_(job_ids))
        .all()
    )
    return {job_id: (execution, mask_error_text(message)) for job_id, execution, message in rows}


def payload_preview(payload: Any, shown: int = PAYLOAD_LIST_SHOWN) -> Any:
    """``payload`` with every list longer than ``shown`` cut to its first ``shown`` items,
    and ``_truncated`` on the top level naming each cut list's path and its full length
    (``{"source.config.records": 1200}``). Nothing else changes."""
    cut: Dict[str, int] = {}

    def walk(value: Any, path: str) -> Any:
        if isinstance(value, dict):
            items = cast(Dict[str, Any], value).items()
            return {k: walk(v, f"{path}.{k}" if path else k) for k, v in items}
        if isinstance(value, list):
            values = cast(List[Any], value)
            if len(values) > shown:
                cut[path] = len(values)
                values = values[:shown]
            return [walk(v, f"{path}[]") for v in values]
        return value

    preview: Any = walk(payload, "")
    if cut and isinstance(preview, dict):
        cast(Dict[str, Any], preview)["_truncated"] = cut
    return cast(Any, preview)
