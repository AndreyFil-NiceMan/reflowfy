"""The Postgres side of a list of runs: filters, any order, pages and counts.

``GET /executions/page`` is all of it; ``GET /analytics/executions`` merges it with ClickHouse's
(``analytics.queries``), so a value a list is sorted by is the same number in both: times to
the millisecond, a missing record count 0, names and ids by their bytes. A page goes on
after the value its last run had when it was listed (the cursor holds it), not the value the
run has by then: records and jobs of an open run change, and the runs between the two values
would be on no page.
"""

from datetime import datetime, timedelta
from typing import Any, List, Optional, Sequence, Tuple

from sqlalchemy import ColumnElement, and_, case, exists, func, literal, not_, or_, select
from sqlalchemy import DateTime as SqlDateTime
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session
from sqlalchemy.sql.expression import FunctionElement
from sqlalchemy.types import BigInteger, String

from reflowfy.contracts.run_list import (
    WITH_FAILED_JOBS,
    WITH_JOBS,
    WITHOUT_JOBS,
    RunFilters,
    RunGroup,
    RunOrder,
    RunPosition,
)
from reflowfy.store.models import Execution, Job
from reflowfy.store.states import ExecutionState, JobState

MILLISECOND = timedelta(milliseconds=1)


class millis_between(FunctionElement[int]):
    """Milliseconds from the first time to the second, each cut to the millisecond as the
    history keeps it."""

    type = BigInteger()
    inherit_cache = True
    name = "millis_between"


@compiles(millis_between, "postgresql")
def _postgres_millis_between(element: millis_between, compiler: Any, **kw: Any) -> str:
    start, end = (compiler.process(clause, **kw) for clause in element.clauses)
    return (
        f"(floor(extract(epoch FROM {end}) * 1000)::bigint"
        f" - floor(extract(epoch FROM {start}) * 1000)::bigint)"
    )


@compiles(millis_between)
def _sqlite_millis_between(element: millis_between, compiler: Any, **kw: Any) -> str:
    start, end = (compiler.process(clause, **kw) for clause in element.clauses)
    return f"CAST(round((julianday({end}) - julianday({start})) * 86400000) AS INTEGER)"


class by_bytes(FunctionElement[str]):
    """A text in the order of its bytes, as ClickHouse and Python order it: the database's own
    collation may put "_" and capitals elsewhere."""

    type = String()
    inherit_cache = True
    name = "by_bytes"


@compiles(by_bytes, "postgresql")
def _postgres_by_bytes(element: by_bytes, compiler: Any, **kw: Any) -> str:
    return f'({compiler.process(element.clauses, **kw)} COLLATE "C")'


@compiles(by_bytes)
def _sqlite_by_bytes(element: by_bytes, compiler: Any, **kw: Any) -> str:
    text: str = compiler.process(element.clauses, **kw)
    return text


#: What runs with the same value go by.
RUN_ID = by_bytes(Execution.execution_id)


def _with_failed_jobs() -> ColumnElement[bool]:
    """Its jobs say so, as they do in the row a list shows (``live_rows``): the count on the
    run itself is written while it is driven, so a run cancelled with jobs in hand, or that
    broke while it sent them, keeps an old one."""
    return exists().where(Job.execution_id == Execution.execution_id, Job.state == JobState.FAILED)


def _without_jobs() -> ColumnElement[bool]:
    return and_(Execution.state == ExecutionState.COMPLETED, Execution.total_jobs == 0)


def _has_id(text: str) -> ColumnElement[bool]:
    """The id begins so, or the part of it the console shows does: every run of a schedule is
    ``sched-<its name>-<8 hex>`` and every one of the DLQ ``dlq-<hex>``."""
    run_id = Execution.execution_id
    ending = func.substr(run_id, func.length(run_id) - 7)
    return or_(
        func.lower(run_id).startswith(text, autoescape=True),
        run_id.startswith(f"dlq-{text}", autoescape=True),
        and_(run_id.startswith("sched-"), ending.startswith(text, autoescape=True)),
    )


def _by_id_and_time(filters: RunFilters) -> List[ColumnElement[bool]]:
    where: List[ColumnElement[bool]] = []
    if filters.id_prefix:
        where.append(_has_id(filters.id_prefix.lower()))
    if filters.active_since is not None:
        ended = Execution.completed_at
        where.append(or_(ended.is_(None), ended >= filters.active_since))
    return where


def passing(filters: RunFilters) -> List[ColumnElement[bool]]:
    """The conditions of ``filters`` on ``Execution``."""
    where = _by_id_and_time(filters)
    if filters.pipelines:
        where.append(Execution.pipeline_name.in_(filters.pipelines))
    if filters.states:
        where.append(Execution.state.in_(filters.states))
    if filters.triggers:
        where.append(Execution.triggered_by.in_(filters.triggers))
    if filters.jobs:
        by_jobs = {
            WITH_FAILED_JOBS: _with_failed_jobs(),
            WITHOUT_JOBS: _without_jobs(),
            WITH_JOBS: not_(_without_jobs()),
        }
        where.append(or_(*(by_jobs[one] for one in filters.jobs)))
    return where


def sort_value(order: RunOrder, now: datetime) -> ColumnElement[Any]:
    """What ``order`` sorts by. A run lasts from its start (its creation, when it had
    not started by ``now``) until its end, and until ``now`` at most, so a run that starts or
    ends between two pages keeps its place. The time it lay ended before a retry is not part
    of it."""
    if order.sort == "pipeline":
        return by_bytes(Execution.pipeline_name)
    if order.sort == "jobs":
        return Execution.total_jobs.expression
    if order.sort == "records_out":
        return func.coalesce(Execution.records_out, 0)
    if order.sort == "duration":
        started, ended = Execution.started_at, Execution.completed_at
        lasted = millis_between(
            case((started <= now, started), else_=Execution.created_at),
            case((ended < now, ended), else_=literal(now, SqlDateTime())),
        )
        return lasted - func.coalesce(Execution.idle_ms, 0)
    return Execution.created_at.expression


def in_order(value: ColumnElement[Any], order: RunOrder) -> Tuple[ColumnElement[Any], ...]:
    """Newest first is the order of ``idx_executions_created_at``: only runs created in the
    same moment are left to sort."""
    return (value.desc(), RUN_ID.desc()) if order.descending else (value.asc(), RUN_ID.asc())


def after(value: ColumnElement[Any], position: RunPosition, order: RunOrder) -> ColumnElement[bool]:
    """The runs listed after ``position``."""
    at, run_id = position
    if order.descending:
        return or_(value < at, and_(value == at, RUN_ID < run_id))
    return or_(value > at, and_(value == at, RUN_ID > run_id))


def run_groups(db: Session, filters: RunFilters, where: Sequence[Any]) -> List[RunGroup]:
    """The runs that pass ``where`` and the filters on id and time, counted by everything
    else a list is filtered by (``contracts.run_list.count_runs`` reads them)."""
    failed, none = _with_failed_jobs().label("failed"), _without_jobs().label("none")
    # The two are labelled in a subquery: Postgres groups by a column, not by an EXISTS.
    runs = (
        select(Execution.pipeline_name, Execution.state, Execution.triggered_by, failed, none)
        .where(*where, *_by_id_and_time(filters))
        .subquery()
    )
    rows = db.execute(select(*runs.c, func.count()).group_by(*runs.c))
    return [RunGroup(r[0], r[1], r[2], bool(r[3]), bool(r[4]), r[5]) for r in rows]


def created_in(since: Optional[datetime], until: Optional[datetime]) -> List[ColumnElement[bool]]:
    where: List[ColumnElement[bool]] = []
    if since is not None:
        where.append(Execution.created_at >= since)
    if until is not None:
        where.append(Execution.created_at < until)
    return where
