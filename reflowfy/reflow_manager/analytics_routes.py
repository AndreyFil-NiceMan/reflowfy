"""``/analytics/*``: run history from ClickHouse (``ANALYTICS_ENABLED``), for the console.

Each route asks one function of :mod:`reflowfy.analytics.queries`; nothing a request holds
becomes SQL. Runs still going live in Postgres, so ``GET /analytics/executions`` merges
them in: a run that is open, or that ended after the sync's watermark (not copied yet), is
``source: live``, every other ``source: history``. Runs end, are copied and are retried
while a request is answered, so which store answers for which run is decided once, before
either is asked (:func:`_stores`): each run is in the answer once.

With analytics off every route answers 404 saying how to turn it on; ClickHouse not
answering is a 503. Traces and platform metrics need telemetry (``TELEMETRY_ENABLED`` and
the collector): with it off their routes answer ``available: false`` and say so.

The routes are plain ``def``: FastAPI runs them in its threadpool, so a ClickHouse read
never blocks the event loop.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
)

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import ColumnElement, and_, func, or_, select
from sqlalchemy.orm import Session

from reflowfy.analytics import telemetry_queries
from reflowfy.analytics.client import connect_reader
from reflowfy.analytics.facts import SKIPPED
from reflowfy.analytics.queries import (
    DEFAULT_PAGE,
    MAX_PAGE,
    HistoryUnavailable,
    Queries,
    QueryError,
    TimeRange,
    decode_cursor,
    decode_run_cursor,
    encode_cursor,
    encode_run_cursor,
)
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.analytics.times import aware, iso, to_ms
from reflowfy.contracts.analytics import (
    AnalyticsOverview,
    AnalyticsStatus,
    ErrorsHistory,
    HistoryExecution,
    HistoryExecutionDetail,
    HistoryExecutionPage,
    HistoryJobDetail,
    HistoryJobPage,
    JobTrace,
    Lineage,
    PipelineErrors,
    PipelineHistoryList,
    PipelineSkipReasons,
    PipelineSteps,
    SystemUsage,
    TimeSeries,
)
from reflowfy.contracts.executions import RunCounts
from reflowfy.contracts.run_list import (
    RunFilters,
    RunOrder,
    RunPosition,
    RunSort,
    SortOrder,
    count_runs,
)
from reflowfy.core.pipeline_starts import max_depth
from reflowfy.reflow_manager.analytics_sync import (
    EXECUTIONS,
    Key,
    not_copied,
    sync_status,
    watermarks,
)
from reflowfy.reflow_manager.database import DBRoute, get_db
from reflowfy.reflow_manager.execution import live_rows
from reflowfy.reflow_manager.execution_list import (
    MILLISECOND,
    RUN_ID,
    after,
    created_in,
    in_order,
    passing,
    run_groups,
    sort_value,
)
from reflowfy.reflow_manager.job_history import naive_utc
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.redaction import public_row, redact_row
from reflowfy.reflow_manager.route_errors import refused
from reflowfy.reflow_manager.run_filters import run_filters
from reflowfy.store.db_clock import database_now
from reflowfy.store.idle import idle_millis
from reflowfy.store.models import Execution
from reflowfy.store.states import JobState

router = APIRouter(prefix="/analytics", tags=["Analytics"], route_class=DBRoute)

#: What a finished job attempt is called in history (``facts.outcome_of``).
OUTCOMES = (*JobState.ENDED, SKIPPED)

T = TypeVar("T")

OFF = (
    "Analytics is off: set ANALYTICS_ENABLED=true and CLICKHOUSE_URL on the manager, "
    "and run `reflowfy analytics init` once"
)
NO_TELEMETRY = "telemetry is off: run the collector and set TELEMETRY_ENABLED=true on the manager"

FROM = Query(None, alias="from", description="Start of the range (UTC); default: a day before `to`")
TO = Query(None, alias="to", description="End of the range (UTC, exclusive); default: now")
PARTS = Query(24, ge=1, le=100, description="`over_time` holds this many counts")


def get_settings() -> AnalyticsSettings:
    """The settings, or a 404 saying how to turn analytics on."""
    settings = AnalyticsSettings.from_env()
    if not settings.enabled:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=OFF)
    return settings


def get_queries(settings: AnalyticsSettings = Depends(get_settings)) -> Iterator[Queries]:
    """One reader for the request: its first read connects, the end of the request closes."""
    queries = Queries(settings.database, lambda: connect_reader(settings))
    try:
        yield queries
    finally:
        queries.close()


def _window(
    settings: AnalyticsSettings,
    start: Optional[datetime],
    end: Optional[datetime],
    max_days: Optional[int] = None,
) -> TimeRange:
    try:
        return TimeRange.of(start, end, max_days or settings.range_days)
    except QueryError as exc:
        raise refused(422, exc)


def _ask(call: Callable[[], T]) -> T:
    """``call``'s answer; a request the history cannot answer as asked is a 422, a
    ClickHouse that does not answer a 503."""
    try:
        return call()
    except QueryError as exc:
        raise refused(422, exc)
    except HistoryUnavailable as exc:
        raise refused(status.HTTP_503_SERVICE_UNAVAILABLE, exc)


def _cursor(cursor: Optional[str]) -> Optional[Tuple[datetime, str]]:
    return None if cursor is None else _ask(lambda: decode_cursor(cursor))


def _listed(name: str, value: Optional[str], allowed: Sequence[str]) -> Optional[str]:
    """A filter that names one of a known few: any other value is a 422 naming them, not
    an empty answer that reads as "nothing happened"."""
    if value is not None and value not in allowed:
        raise HTTPException(status_code=422, detail=f"{name} is one of {', '.join(allowed)}")
    return value


def _history_execution(queries: Queries, execution_id: str) -> Dict[str, Any]:
    found = _ask(lambda: queries.execution(execution_id))
    if found is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                "Execution not in the history: still running, not copied yet (see "
                "/analytics/status) or past the retention"
            ),
        )
    return found


# ----- status -----------------------------------------------------------------------


@router.get("/status", response_model=AnalyticsStatus, response_model_exclude_unset=True)
def analytics_status(
    settings: AnalyticsSettings = Depends(get_settings), db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """How far the history is behind Postgres, stream by stream, and the sync's last
    failure. Read from Postgres: it answers while ClickHouse is down."""
    return sync_status(db, settings)


# ----- across pipelines -------------------------------------------------------------


@router.get("/overview", response_model=AnalyticsOverview, response_model_exclude_unset=True)
def analytics_overview(
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """Every pipeline's jobs by outcome, records sent and failures over the range, hour by
    hour, and the pipelines that failed most."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.overview(window))


@router.get("/errors", response_model=ErrorsHistory, response_model_exclude_unset=True)
def analytics_errors(
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    parts: int = PARTS,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """Every pipeline's failures by error type, as `/pipelines/{pipeline_name}/errors` has
    one's, with the pipelines and the failures in each equal part of the range."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.errors_across(window, parts))


@router.get("/pipelines", response_model=PipelineHistoryList, response_model_exclude_unset=True)
def analytics_pipelines(
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """Per pipeline: runs that ended in the range by state, success rate, records, job
    time (p50/p95), the last run and jobs per day."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.pipelines(window))


# ----- one pipeline -----------------------------------------------------------------


@router.get(
    "/pipelines/{pipeline_name}/timeseries",
    response_model=TimeSeries,
    response_model_exclude_unset=True,
)
def analytics_timeseries(
    pipeline_name: str,
    metric: str = Query("jobs", description="jobs, records_out, failures or p95_duration"),
    interval: str = Query("1h", description="5m, 15m, 1h, 6h or 1d"),
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """One metric of the pipeline's jobs per interval (an hour or more from the hourly
    rollup, shorter from the jobs)."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.timeseries(pipeline_name, metric, interval, window))


@router.get(
    "/pipelines/{pipeline_name}/errors",
    response_model=PipelineErrors,
    response_model_exclude_unset=True,
)
def analytics_pipeline_errors(
    pipeline_name: str,
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    parts: int = PARTS,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """The pipeline's failures by error type: counts, runs affected, first and last seen,
    the failures in each equal part of the range, and a sample: the message (masked) of the
    newest job that is still failed with it, with that job and its run. When there is none, the
    message of the newest failure, with no job."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.errors(pipeline_name, window, parts))


@router.get(
    "/pipelines/{pipeline_name}/steps",
    response_model=PipelineSteps,
    response_model_exclude_unset=True,
)
def analytics_pipeline_steps(
    pipeline_name: str,
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """Each step's time (p50/p95/p99), records in and out and skip rate, slowest first."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.steps(pipeline_name, window))


@router.get(
    "/pipelines/{pipeline_name}/skip-reasons",
    response_model=PipelineSkipReasons,
    response_model_exclude_unset=True,
)
def analytics_skip_reasons(
    pipeline_name: str,
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """Why records were skipped (by step) and jobs dropped (``SkipJob``), most first."""
    window = _window(settings, start, end)
    return _ask(lambda: queries.skip_reasons(pipeline_name, window))


# ----- runs -------------------------------------------------------------------------


#: Ids one ClickHouse statement names, so that its address stays short.
IDS_ASKED = 200


@dataclass(frozen=True)
class _Stores:
    """Which store answers for which runs of a range: no run is in both, and none in neither."""

    #: The executions stream's watermark.
    mark: Optional[Key]
    #: The runs Postgres answers for.
    postgres: ColumnElement[bool]
    #: The ranges ClickHouse answers for, each without the runs named: Postgres has those.
    history: List[Tuple[TimeRange, List[str]]]


def _stores(db: Session, window: TimeRange, settings: AnalyticsSettings) -> _Stores:
    """Decided by what never changes of a run, its creation and its id, since the stores are
    read one after the other while runs end, are copied and are retried.

    Created after the watermark, a run cannot have been copied: Postgres answers. Of those
    created before it Postgres answers for the ones named here: open, or ended at most the
    sync's overlap before the watermark (one committed late may not be copied yet). History may
    have a copy of them, older or made meanwhile. It answers for every other, also one that is
    retried from here on: its copy stays. Before the first copy, history can only hold runs of a
    database before this one.
    """
    mark = watermarks(db)[EXECUTIONS]
    if mark is None:
        first = db.execute(select(func.min(Execution.created_at))).scalar()
        until = window.end if first is None else to_ms(first)
        surely_copied = None
    else:
        until = to_ms(mark[0]) + MILLISECOND
        surely_copied = (mark[0] - timedelta(seconds=settings.sync_overlap_seconds), "")
    # As ClickHouse reads them: a run must be in the range in both stores, or in neither.
    start, end = to_ms(window.start), min(to_ms(window.end), until)
    before = select(Execution.created_at, Execution.execution_id).where(
        not_copied(surely_copied), *created_in(naive_utc(start), naive_utc(end))
    )
    named = sorted((to_ms(created), run_id) for created, run_id in db.execute(before))
    history: List[Tuple[TimeRange, List[str]]] = []
    for i in range(0, len(named) or 1, IDS_ASKED):
        # Split by creation: each run is in one part, whatever is copied between two statements.
        stop = named[i + IDS_ASKED][0] if i + IDS_ASKED < len(named) else end
        if start < stop:
            ids = [run_id for created, run_id in named if start <= created < stop]
            history.append((TimeRange(start, stop), ids))
            start = stop
    postgres = and_(
        or_(
            Execution.created_at >= naive_utc(until),
            Execution.execution_id.in_([run_id for _, run_id in named]),
        ),
        *created_in(naive_utc(to_ms(window.start)), naive_utc(to_ms(window.end))),
    )
    return _Stores(mark, postgres, history)


def _idle_periods(stored: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """A row's ``idle_periods`` with their times as history writes them."""
    times = ("ended_at", "reopened_at")
    return [{**p, **{k: iso(datetime.fromisoformat(p[k])) for k in times}} for p in stored]


def _with_postgres_facts(db: Session, page: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The page, its runs read from ClickHouse with what only Postgres has of them: ClickHouse
    has no column for these, and takes a run seconds after it ended."""
    copied = {
        row["execution_id"]: datetime.fromisoformat(row["completed_at"])
        for row in page
        if "idle_periods" not in row
    }
    kept = select(
        Execution.execution_id,
        Execution.idle_periods,
        Execution.records_failed,
        Execution.reason,
    ).where(Execution.execution_id.in_(copied))
    known = {
        run_id: {
            # Retried since history was read, the run has one more, from the end listed here on.
            "idle_periods": [
                period
                for period in _idle_periods(periods or [])
                if datetime.fromisoformat(period["ended_at"]) < copied[run_id]
            ],
            "records_failed": failed,
            "reason": reason,
        }
        for run_id, periods, failed, reason in db.execute(kept)
    }
    db.commit()
    return [{**row, **known.get(row["execution_id"], {})} for row in page]


#: The most retried runs whose idle time ClickHouse is told, so that the statement's address
#: stays short.
MOST_IDLE = 200


def _idle_of_retried(db: Session, window: TimeRange) -> Dict[str, int]:
    """How long the runs created in the range lay ended before a retry, for ClickHouse to order
    them by duration: the ``MOST_IDLE`` that did for longest (any other is ordered with that time,
    as the docs say)."""
    longest = (
        select(Execution.execution_id, Execution.idle_ms)
        .where(
            Execution.idle_ms > 0,
            *created_in(naive_utc(window.start), naive_utc(window.end)),
        )
        .order_by(Execution.idle_ms.desc(), Execution.execution_id)
        .limit(MOST_IDLE)
    )
    found = {run_id: ms or 0 for run_id, ms in db.execute(longest)}
    db.commit()
    return found


def _as_history(row: Dict[str, Any], live: bool) -> Dict[str, Any]:
    """A Postgres run (its redacted ``summary_dict``) in the shape of a history one, its
    times at ClickHouse's precision so the two order alike. ``live``: not copied yet."""

    def ms(value: Any) -> Optional[str]:
        return None if value is None else iso(to_ms(datetime.fromisoformat(str(value))))

    times = ("created_at", "started_at", "completed_at")
    return {
        **{name: row[name] for name in HistoryExecution.model_fields if name != "source"},
        **{name: ms(row[name]) for name in times},
        "idle_periods": _idle_periods(row["idle_periods"]),
        "source": "live" if live else "history",
    }


def _live_executions(
    db: Session,
    stores: _Stores,
    filters: RunFilters,
    order: RunOrder,
    position: Optional[RunPosition],
    limit: int,
    now: datetime,
) -> List[Dict[str, Any]]:
    """The first ``limit`` runs of the range that Postgres answers for, in the list's
    order. ClickHouse keeps milliseconds and Postgres microseconds, and the two stores are
    paged by one cursor, so in a list by creation the millisecond is the key here too: a run
    created in the cursor's millisecond is after it by its id alone, and when the rows read end
    inside a millisecond the rest of that millisecond is read as well (ordered by the
    microsecond, the cut could keep a run that the list's order puts after one it left out,
    which then was on no page)."""
    query = select(Execution, not_copied(stores.mark)).where(stores.postgres, *passing(filters))
    value = sort_value(order, naive_utc(now))
    by_creation = order.sort == "created_at"
    if position is not None and by_creation:
        at, last_id = naive_utc(to_ms(position.value)), position.execution_id
        in_it = and_(Execution.created_at >= at, Execution.created_at < at + MILLISECOND)
        if order.descending:
            past = or_(Execution.created_at < at, and_(in_it, RUN_ID < last_id))
        else:
            past = or_(
                Execution.created_at >= at + MILLISECOND,
                and_(in_it, RUN_ID > last_id),
            )
        query = query.where(past)
    elif position is not None:
        query = query.where(after(value, position, order))
    first = query.order_by(*in_order(value, order)).limit(limit)
    found = {e.execution_id: (e, live) for e, live in db.execute(first)}
    if by_creation and len(found) == limit:
        end = min if order.descending else max
        last = naive_utc(to_ms(end(e.created_at for e, _ in found.values())))
        same_millisecond = query.where(
            Execution.created_at >= last, Execution.created_at < last + MILLISECOND
        )
        found.update({e.execution_id: (e, live) for e, live in db.execute(same_millisecond)})
    rows = live_rows(db, [redact_row(e.summary_dict()) for e, _ in found.values()])
    db.commit()
    listed = [_as_history(row, bool(found[row["execution_id"]][1])) for row in rows]
    listed.sort(key=lambda row: _position(row, order, now, {}), reverse=order.descending)
    return listed[:limit]


def _position(
    row: Mapping[str, Any], order: RunOrder, now: datetime, idle: Mapping[str, int]
) -> RunPosition:
    """Where a run is in the list, as both stores order it: ``idle`` is what ClickHouse was
    told, and a row from Postgres has its own."""
    value: Any
    if order.sort == "pipeline":
        value = row["pipeline_name"]
    elif order.sort == "jobs":
        value = row["total_jobs"]
    elif order.sort == "records_out":
        value = row["records_out"] or 0
    else:
        value = datetime.fromisoformat(row["created_at"])
        if order.sort == "duration":
            started, ended = row["started_at"], row["completed_at"]
            end = to_ms(now)
            if started and to_ms(datetime.fromisoformat(started)) <= end:
                value = datetime.fromisoformat(started)
            if ended:
                end = min(end, datetime.fromisoformat(ended))
            value = (end - value) // MILLISECOND
            if "idle_periods" in row:
                value -= idle_millis(row["idle_periods"])
            else:
                value -= idle.get(row["execution_id"], 0)
    return RunPosition(value, row["execution_id"])


@router.get("/executions", response_model=HistoryExecutionPage, response_model_exclude_unset=True)
def analytics_executions(
    filters: RunFilters = Depends(run_filters),
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    sort: RunSort = Query("created_at", description="duration: from start to end, or to now"),
    order: SortOrder = Query("desc"),
    cursor: Optional[str] = Query(
        None, description="`next_cursor` of the page before, in the same order"
    ),
    limit: int = Query(DEFAULT_PAGE, ge=1, le=MAX_PAGE),
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Every run created in the range, newest first unless ``sort`` and ``order`` say
    otherwise, open ones from Postgres and finished ones from ClickHouse, each once."""
    window = _window(settings, start, end)
    by = RunOrder(sort, order == "desc")
    # An open run lasts until the first page was read, on every page after it too.
    position, now = (
        (None, aware(database_now(db)))
        if cursor is None
        else _ask(lambda: decode_run_cursor(cursor, by))
    )

    idle = _idle_of_retried(db, window) if by.sort == "duration" else {}
    stores = _stores(db, window, settings)

    def placed(row: Dict[str, Any]) -> RunPosition:
        return _position(row, by, now, idle)

    rows = _live_executions(db, stores, filters, by, position, limit + 1, now)
    for part, ids in stores.history:
        rows += _ask(
            lambda: queries.executions(part, filters, by, position, limit + 1, now, idle, ids)
        )
    found = sorted(rows, key=placed, reverse=by.descending)[: limit + 1]
    page, rest = found[:limit], found[limit:]
    return {
        "window": window.window(),
        "executions": _with_postgres_facts(db, page),
        "next_cursor": encode_run_cursor(placed(page[-1]), by, now) if rest else None,
    }


@router.get("/executions/counts", response_model=RunCounts)
def analytics_execution_counts(
    filters: RunFilters = Depends(run_filters),
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """How many runs ``GET /analytics/executions`` lists with these filters, and how many
    each choice of a filter would show with the others as they are."""
    window = _window(settings, start, end)
    stores = _stores(db, window, settings)
    groups = run_groups(db, filters, [stores.postgres])
    db.commit()
    for part, ids in stores.history:
        groups += _ask(lambda: queries.run_groups(part, filters, ids))
    return count_runs(groups, filters)


@router.get(
    "/executions/{execution_id}",
    response_model=HistoryExecutionDetail,
    response_model_exclude_unset=True,
)
def analytics_execution(
    execution_id: str, queries: Queries = Depends(get_queries)
) -> Dict[str, Any]:
    """A finished run as history keeps it: its jobs by latest outcome, failures, the
    spread of job times and the slowest jobs."""
    execution = _history_execution(queries, execution_id)
    return _ask(lambda: queries.execution_detail(execution))


@router.get(
    "/executions/{execution_id}/jobs",
    response_model=HistoryJobPage,
    response_model_exclude_unset=True,
)
def analytics_execution_jobs(
    execution_id: str,
    outcome: Optional[str] = Query(
        None, description="completed, failed, deduplicated, cancelled or skipped"
    ),
    error_type: Optional[str] = Query(None, description="Only failures of this error type"),
    cursor: Optional[str] = Query(None, description="`next_cursor` of the page before"),
    limit: int = Query(DEFAULT_PAGE, ge=1, le=MAX_PAGE),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """The run's finished job attempts, newest first: found after Postgres purged them."""
    _listed("outcome", outcome, OUTCOMES)
    execution = _history_execution(queries, execution_id)
    before = _cursor(cursor)
    rows = _ask(
        lambda: queries.execution_jobs(
            execution, outcome=outcome, error_type=error_type, before=before, limit=limit + 1
        )
    )
    page = rows[:limit]
    return {
        "execution_id": execution_id,
        "jobs": page,
        "next_cursor": (
            encode_cursor(page[-1]["completed_at"], page[-1]["job_id"])
            if len(rows) > limit
            else None
        ),
    }


@router.get(
    "/executions/{execution_id}/lineage",
    response_model=Lineage,
    response_model_exclude_unset=True,
)
def analytics_lineage(execution_id: str, queries: Queries = Depends(get_queries)) -> Dict[str, Any]:
    """Every run started from this one (``start_pipeline``), level by level, with each
    request's status and the child run's state."""
    return _ask(lambda: queries.lineage(execution_id, max_depth()))


# ----- one job ----------------------------------------------------------------------


@router.get("/jobs/{job_id}", response_model=HistoryJobDetail, response_model_exclude_unset=True)
def analytics_job(
    job_id: str,
    execution_id: Optional[str] = Query(
        None, description="The job's run: the read then uses the tables' keys"
    ),
    queries: Queries = Depends(get_queries),
) -> Dict[str, Any]:
    """Every finished attempt of the job, newest first, with its steps, error history and
    traceback (cut, masked)."""
    execution = _history_execution(queries, execution_id) if execution_id else None
    attempts = _ask(lambda: queries.job(job_id, execution))
    if not attempts:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not in the history")
    return {"job_id": job_id, "attempts": attempts}


def get_telemetry(settings: AnalyticsSettings = Depends(get_settings)) -> Iterator[Queries]:
    """A reader of the telemetry database, as ``get_queries`` is of the history."""
    queries = Queries(settings.telemetry_database, lambda: connect_reader(settings))
    try:
        yield queries
    finally:
        queries.close()


def _live_traces(job: Mapping[str, Any]) -> Tuple[bool, List[Dict[str, Any]]]:
    """``(ran traced, its kept traces, newest first)`` from a job row's stats."""
    stats: Mapping[str, Any] = job.get("stats") or {}
    refs: List[Dict[str, Any]] = []
    if stats.get("trace_kept"):
        refs.append({"trace_id": stats["trace_id"], "error_type": stats.get("error_type")})
    for entry in reversed(stats.get("error_history") or []):
        refs.append({"trace_id": entry.get("trace_id"), "error_type": entry.get("type")})
    return bool(stats.get("trace_id")), _distinct(refs)


def _history_traces(attempts: Sequence[Mapping[str, Any]]) -> Tuple[bool, List[Dict[str, Any]]]:
    """The same from the job's attempts in the history."""
    refs: List[Dict[str, Any]] = []
    for attempt in attempts:
        if attempt["trace_kept"]:
            refs.append({"trace_id": attempt["trace_id"], "error_type": attempt["error_type"]})
        for entry in reversed(attempt["error_history"]):
            refs.append({"trace_id": entry["trace_id"], "error_type": entry["type"]})
    return any(a["trace_id"] for a in attempts), _distinct(refs)


def _distinct(refs: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Each trace once: a job that failed for good has its last one in both places."""
    found: Dict[str, Dict[str, Any]] = {}
    for ref in refs:
        if ref["trace_id"]:
            found.setdefault(ref["trace_id"], ref)
    return list(found.values())


@router.get("/jobs/{job_id}/trace", response_model=JobTrace, response_model_exclude_unset=True)
def analytics_job_trace(
    job_id: str,
    trace_id: Optional[str] = Query(
        None, description="One of the job's `traces` (a run that was retried); default: the newest"
    ),
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
    telemetry: Queries = Depends(get_telemetry),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """What the job did, span by span: its fetch, each step, and every send. Failed jobs
    always have one (unless the deployment turned that off), others by the sample."""
    if not settings.telemetry:
        return {"available": False, "reason": NO_TELEMETRY}
    row = JobManager(db).get_job(job_id)
    # The row holds the job's last run only: /retry-failed clears it, the retention sweep
    # deletes it. The history has every finished one.
    run: Optional[Dict[str, Any]] = None
    live_traced, finished = False, True
    live: List[Dict[str, Any]] = []
    if row is not None:
        name = select(Execution.pipeline_name).where(Execution.execution_id == row.execution_id)
        run = {"pipeline_name": db.scalar(name), "execution_id": row.execution_id}
        live_traced, live = _live_traces(public_row(row))
        finished = row.state in JobState.ENDED
    db.commit()  # ClickHouse may take seconds: no Postgres connection waits with it
    attempts = _ask(lambda: queries.job(job_id, run))
    if run is None and not attempts:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    traced, traces = _history_traces(attempts)
    traced, traces = traced or live_traced, _distinct([*live, *traces])
    if trace_id is not None and trace_id not in {t["trace_id"] for t in traces}:
        raise HTTPException(status_code=422, detail="trace_id is one of the job's traces")
    if not traces:
        if not finished:
            reason = "the job has not finished"
        elif traced:
            reason = "this job's trace was not kept (sampling)"
        else:
            reason = "the job was not traced"
        return {"available": False, "reason": reason, "traces": []}
    shown = trace_id or str(traces[0]["trace_id"])
    spans, truncated = _ask(lambda: telemetry_queries.spans(telemetry, shown))
    if not spans:
        return {
            "available": False,
            "reason": "the trace has not arrived yet, or is past the retention",
            "trace_id": shown,
            "traces": traces,
        }
    return {
        "available": True,
        "trace_id": shown,
        "traces": traces,
        "spans": spans,
        "truncated": truncated,
    }


@router.get("/system", response_model=SystemUsage, response_model_exclude_unset=True)
def analytics_system(
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    settings: AnalyticsSettings = Depends(get_settings),
    telemetry: Queries = Depends(get_telemetry),
) -> Dict[str, Any]:
    """CPU, memory and dropped log lines of every service process over the range, and the
    DLQ's depth (``GET /system/health`` has the platform as it is now)."""
    if not settings.telemetry:
        return {"available": False, "reason": NO_TELEMETRY}
    window = _window(
        settings, start, end, settings.max_range_days or settings.telemetry_retention_days
    )
    return _ask(lambda: telemetry_queries.system(telemetry, window))
