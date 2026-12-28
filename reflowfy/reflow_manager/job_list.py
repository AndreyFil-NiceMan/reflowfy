"""The list of one execution's jobs: its filters, its orders and the counts beside it.

``GET /executions/{id}/jobs`` and ``/jobs/counts``. What a job read, how long it took and its
error type are in its ``stats`` JSON, so an order or a filter by them reads the jobs of that
execution, and of no other.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Literal, Tuple

from sqlalchemy import ColumnElement, case, func, or_, select
from sqlalchemy.orm import Session

from reflowfy.reflow_manager.execution_list import millis_between
from reflowfy.reflow_manager.job_history import ERROR_TYPE
from reflowfy.store.models import Job
from reflowfy.store.states import JobState

#: ``records`` is what a job read from its source, ``duration`` what its last try took.
JobSort = Literal["created_at", "records", "duration"]

#: The largest number of digits that always fits ``jobs.batch_number``.
_BATCH_DIGITS = 9


@dataclass(frozen=True)
class JobFilters:
    """Each empty one lets every job pass; of several values one is enough."""

    states: Tuple[str, ...] = ()
    #: Error types as the worker stored them; "" is a failed job without one.
    error_types: Tuple[str, ...] = ()
    #: How the job id begins, in any case, or the number of its batch.
    job: str = ""


def _error_type() -> ColumnElement[Any]:
    """The type of the error a job has now, "" for a failed one without a type, else NULL.
    Its stats are read only where there is an error: most jobs have none."""
    return case(
        (Job.error_message.is_not(None), func.coalesce(ERROR_TYPE, _untyped())),
        else_=_untyped(),
    )


def _untyped() -> ColumnElement[Any]:
    return case((Job.state == JobState.FAILED, ""))


def _is_job(text: str) -> ColumnElement[bool]:
    by_id = func.lower(Job.job_id).startswith(text.lower(), autoescape=True)
    if text.isascii() and text.isdigit() and len(text) <= _BATCH_DIGITS:
        return or_(by_id, Job.batch_number == int(text))
    return by_id


def _of(execution_id: str, filters: JobFilters) -> List[ColumnElement[bool]]:
    """The execution's jobs that pass the filter by id: what every count is of."""
    where: List[ColumnElement[bool]] = [Job.execution_id == execution_id]
    if filters.job:
        where.append(_is_job(filters.job))
    return where


def passing(execution_id: str, filters: JobFilters) -> List[ColumnElement[bool]]:
    where = _of(execution_id, filters)
    if filters.states:
        where.append(Job.state.in_(filters.states))
    if filters.error_types:
        where.append(_error_type().in_(filters.error_types))
    return where


def in_order(sort: JobSort, descending: bool) -> Tuple[ColumnElement[Any], ...]:
    """Jobs with nothing to sort by (not run yet, or that read nothing) come last both ways;
    jobs with the same value go by id, so that pages are stable: a plan saves its jobs in bulk,
    with equal ``created_at``."""
    if sort == "created_at":
        # The two columns of ix_jobs_page, in its direction or against it.
        by: Tuple[ColumnElement[Any], ...] = (Job.created_at.expression, Job.job_id.expression)
        return tuple(column.desc() for column in by) if descending else by
    # 0 is shown as nothing too.
    value: ColumnElement[Any] = func.nullif(
        Job.stats["records_input"].as_float() if sort == "records" else _seconds(), 0
    )
    return (value.desc() if descending else value.asc()).nulls_last(), Job.job_id.expression


def _seconds() -> ColumnElement[Any]:
    """What the worker measured, else from the dispatch to the end of a job that was started
    (its worker died with the measure)."""
    began = func.coalesce(Job.dispatched_at, Job.created_at)
    return func.coalesce(
        Job.stats["duration_seconds"].as_float(),
        case((Job.attempts > 0, millis_between(began, Job.completed_at) / 1000.0)),
    )


def count_jobs(db: Session, execution_id: str, filters: JobFilters) -> Dict[str, Any]:
    """What ``GET /executions/{id}/jobs/counts`` answers: how many jobs the list holds, and how
    many each choice of a filter would show with the other filters as they are."""
    # The error type is labelled in a subquery: Postgres groups by a column, not by an
    # expression with parameters in it.
    jobs = (
        select(Job.state, _error_type().label("error")).where(*_of(execution_id, filters))
    ).subquery()
    total = 0
    states: Dict[str, int] = {}
    error_types: Dict[str, int] = {}
    for state, error, count in db.execute(
        select(jobs.c.state, jobs.c.error, func.count()).group_by(jobs.c.state, jobs.c.error)
    ):
        in_state = not filters.states or state in filters.states
        with_error = not filters.error_types or error in filters.error_types
        if in_state and with_error:
            total += count
        if with_error:
            states[state] = states.get(state, 0) + count
        if in_state and error is not None:
            error_types[error] = error_types.get(error, 0) + count
    return {"total": total, "states": states, "error_types": error_types}
