"""What the jobs table says over time, for the console: jobs finished per minute of one
execution, jobs and records per hour across all of them, failed jobs grouped by error type,
and a job's payload with its long lists cut short.

Every grouping is done by the database (one query per answer, never a row per job), over
``jobs.completed_at`` (``idx_jobs_completed_at``) or one execution's recent jobs
(``idx_jobs_execution_completed_at``). Times are naive UTC, as stored.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple, cast

from sqlalchemy import extract, func
from sqlalchemy.orm import Session

from reflowfy.core.secrets import mask_error_text
from reflowfy.store.db_clock import database_now
from reflowfy.store.models import Execution, Job
from reflowfy.store.states import JobState

#: How many items of a list in a job payload the console is shown (a push job holds its records).
PAYLOAD_LIST_SHOWN = 20

#: A failed job's error type, as the worker stored it in the job's stats (None before it did).
_ERROR_TYPE = Job.stats["error_type"].as_string()

#: Finished, whatever the outcome: what a rate counts.
_FINISHED = (JobState.COMPLETED, JobState.FAILED, JobState.DEDUPLICATED)


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def naive_utc(moment: datetime) -> datetime:
    """Times are stored as naive UTC; a query value with an offset is converted."""
    if moment.tzinfo is None:
        return moment
    return moment.astimezone(timezone.utc).replace(tzinfo=None)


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
            Job.state.in_(_FINISHED),
            Job.completed_at >= _at(first * 60),
        )
        .group_by(bucket)
        .all()
    )
    counts = {int(b): int(n) for b, n in rows}
    return [counts.get(m, 0) for m in range(first, current + 1)]


def hourly(db: Session, since: datetime, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    """Jobs finished in each hour from ``since`` to now (the last hour in progress), by
    outcome, with the records they fetched and sent."""
    now = now or database_now(db)  # completed_at is the database's clock
    first, last = int(_epoch(since) // 3600), int(_epoch(now) // 3600)
    bucket = _bucket(3600)
    rows = (
        db.query(
            bucket,
            Job.state,
            func.count(),
            func.coalesce(func.sum(Job.stats["records_input"].as_integer()), 0),
            func.coalesce(func.sum(Job.stats["records_output"].as_integer()), 0),
        )
        .filter(
            Job.completed_at >= since,
            Job.completed_at < _at((last + 1) * 3600),  # not one finished after `now`
            Job.state.in_(_FINISHED),
        )
        .group_by(bucket, Job.state)
        .all()
    )
    hours: Dict[int, Dict[str, Any]] = {
        h: {
            "hour": _at(h * 3600).isoformat(),
            **{finished: 0 for finished in _FINISHED},
            "records_in": 0,
            "records_out": 0,
        }
        for h in range(first, last + 1)
    }
    for b, state, count, records_in, records_out in rows:
        entry = hours[int(b)]
        entry[state] += int(count)
        entry["records_in"] += int(records_in)
        entry["records_out"] += int(records_out)
    return list(hours.values())


def error_groups(
    db: Session,
    *,
    execution_id: Optional[str] = None,
    pipeline: Optional[str] = None,
    error_type: Optional[str] = None,
    since: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Failed jobs grouped by error type, the largest group first: how many, when the
    first and the last failed, in how many executions, the pipelines they belong to, and one
    job of each with its execution and (masked) message. ``error_type`` is None for a job
    with no type in its stats: one failed by the lease sweep (its worker was lost), or from
    before the worker stored it.
    """
    query = (
        db.query(
            _ERROR_TYPE,
            Execution.pipeline_name,
            func.count(),
            func.count(func.distinct(Job.execution_id)),
            func.min(Job.completed_at),
            func.max(Job.completed_at),
            func.min(Job.job_id),
        )
        .join(Execution, Execution.execution_id == Job.execution_id)
        .filter(Job.state == JobState.FAILED)
    )
    if execution_id is not None:
        query = query.filter(Job.execution_id == execution_id)
    if pipeline is not None:
        query = query.filter(Execution.pipeline_name == pipeline)
    if error_type is not None:
        query = query.filter(_ERROR_TYPE == error_type)
    if since is not None:
        query = query.filter(Job.completed_at >= since)

    groups: Dict[Optional[str], Dict[str, Any]] = {}
    for kind, name, count, runs, first, last, sample in query.group_by(
        _ERROR_TYPE, Execution.pipeline_name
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
