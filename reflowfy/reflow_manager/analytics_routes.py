"""``/analytics/*``: run history from ClickHouse (``ANALYTICS_ENABLED``), for the console.

Each route asks one function of :mod:`reflowfy.analytics.queries`; nothing a request holds
becomes SQL. Runs still going live in Postgres, so ``GET /analytics/executions`` merges
them in: a run that is open, or that ended after the sync's watermark (not copied yet),
comes from Postgres (``source: live``), every other from ClickHouse (``source:
history``), and a run in both is shown once, as Postgres has it.

With analytics off every route answers 404 saying how to turn it on; ClickHouse not
answering is a 503. Traces and platform metrics need telemetry (``TELEMETRY_ENABLED`` and
the collector): with it off their routes answer ``available: false`` and say so.

The routes are plain ``def``: FastAPI runs them in its threadpool, so a ClickHouse read
never blocks the event loop.
"""

import logging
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
    Set,
    Tuple,
    TypeVar,
)

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import ColumnElement, and_, or_, select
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
    asked,
    decode_cursor,
    encode_cursor,
    to_ms,
)
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.contracts.analytics import (
    AnalyticsOverview,
    AnalyticsStatus,
    ErrorsHistory,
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
from reflowfy.core.pipeline_starts import max_depth
from reflowfy.core.secrets import mask_error_text
from reflowfy.reflow_manager.database import DBRoute, get_db
from reflowfy.reflow_manager.execution import with_live_counts
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.redaction import public_row, redact_row
from reflowfy.store.models import Execution
from reflowfy.store.states import ExecutionState, ExecutionTrigger, JobState

router = APIRouter(prefix="/analytics", tags=["Analytics"], route_class=DBRoute)
logger = logging.getLogger(__name__)

#: What a finished job attempt is called in history (``facts.outcome_of``).
OUTCOMES = (*JobState.FINISHED, JobState.CANCELLED, SKIPPED)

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
        raise HTTPException(status_code=422, detail=str(exc))


def _ask(call: Callable[[], T]) -> T:
    """``call``'s answer; a request the history cannot answer as asked is a 422, a
    ClickHouse that does not answer a 503."""
    try:
        return call()
    except QueryError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except HistoryUnavailable as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc))


def _cursor(cursor: Optional[str]) -> Optional[Tuple[datetime, str]]:
    return None if cursor is None else _ask(lambda: decode_cursor(cursor))


def _states(state: Optional[str]) -> List[str]:
    states = [s for s in (state or "").split(",") if s]
    for one in states:
        _listed("state", one, ExecutionState.ALL, "one or more of")
    return states


def _listed(
    name: str, value: Optional[str], allowed: Sequence[str], what: str = "one of"
) -> Optional[str]:
    """A filter that names one of a known few: any other value is a 422 naming them, not
    an empty answer that reads as "nothing happened"."""
    if value is not None and value not in allowed:
        raise HTTPException(status_code=422, detail=f"{name} is {what} {', '.join(allowed)}")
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
    from reflowfy.reflow_manager.analytics_sync import sync_status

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
    the latest message (masked) and the job it came from, the failures in each equal part
    of the range."""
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


def _live_row(summary: Dict[str, Any], job_counts: Mapping[str, int]) -> Dict[str, Any]:
    """A Postgres run (its ``summary_dict``) in the shape of a history one, its times at
    ClickHouse's precision so the two order alike. Its job counters are read from the jobs
    table (``job_counts``, per state), as ``GET /executions`` reads them: the row's own are
    written only at drive-loop checkpoints, so a running run would list none finished."""
    row = redact_row(with_live_counts(summary, job_counts))

    def ms(value: Any) -> Optional[str]:
        return None if value is None else to_ms(datetime.fromisoformat(str(value))).isoformat()

    return {
        "execution_id": row["execution_id"],
        "pipeline_name": row["pipeline_name"],
        "state": row["state"],
        "source": "live",
        "triggered_by": row.get("triggered_by"),
        "mode": row.get("mode"),
        "parent_execution_id": row.get("parent_execution_id"),
        "depth": row.get("depth") or 0,
        "total_jobs": row.get("total_jobs") or 0,
        "jobs_completed": row.get("jobs_completed") or 0,
        "jobs_failed": row.get("jobs_failed") or 0,
        "deduplicated_jobs": row.get("deduplicated_jobs") or 0,
        "records_in": row.get("records_in"),
        "records_out": row.get("records_out"),
        "records_skipped": row.get("records_skipped"),
        "records_deduplicated": row.get("records_deduplicated"),
        "error_message": mask_error_text(row.get("error_message")),
        "created_at": ms(row["created_at"]),
        "started_at": ms(row.get("started_at")),
        "completed_at": ms(row.get("completed_at")),
    }


def _not_copied(db: Session) -> ColumnElement[bool]:
    """The runs history does not hold as they are now: open ones, and ended ones past the
    executions stream's watermark."""
    from reflowfy.reflow_manager.analytics_sync import EXECUTIONS, after_key, watermarks

    return or_(
        Execution.state.in_(ExecutionState.ACTIVE),
        and_(
            Execution.state.in_(ExecutionState.TERMINAL),
            after_key(Execution.completed_at, Execution.execution_id, watermarks(db)[EXECUTIONS]),
        ),
    )


def _naive(moment: datetime) -> datetime:
    return moment.replace(tzinfo=None)  # stored as naive UTC


MILLISECOND = timedelta(milliseconds=1)


def _live_executions(
    db: Session,
    window: TimeRange,
    *,
    pipeline: Optional[str],
    states: Sequence[str],
    triggered_by: Optional[str],
    before: Optional[Tuple[datetime, str]],
    limit: int,
    active_since: Optional[datetime],
) -> List[Dict[str, Any]]:
    """The first ``limit`` runs of the range that history does not have yet, in the list's
    order: ``(created_at to the millisecond, id)``, newest first. ClickHouse keeps
    milliseconds and Postgres microseconds, and the two stores are paged by one cursor,
    so the millisecond is the key here too: a run created in the cursor's millisecond is
    before it by its id alone, and when the rows read end inside a millisecond the rest of
    that millisecond is read as well (ordered by the microsecond, the cut could keep a run
    that the list's order puts after one it left out, which then was on no page)."""
    query = select(Execution).where(
        _not_copied(db),
        Execution.created_at >= _naive(window.start),
        Execution.created_at < _naive(window.end),
    )
    if pipeline:
        query = query.where(Execution.pipeline_name == pipeline)
    if states:
        query = query.where(Execution.state.in_(states))
    if triggered_by:
        query = query.where(Execution.triggered_by == triggered_by)
    if active_since is not None:
        ended = Execution.completed_at
        query = query.where(or_(ended.is_(None), ended >= _naive(active_since)))
    if before is not None:
        at, before_id = _naive(to_ms(before[0])), before[1]
        query = query.where(
            or_(
                Execution.created_at < at,
                and_(Execution.created_at < at + MILLISECOND, Execution.execution_id < before_id),
            )
        )
    newest = query.order_by(Execution.created_at.desc(), Execution.execution_id.desc())
    found = {e.execution_id: e for e in db.execute(newest.limit(limit)).scalars()}
    if len(found) == limit:
        last = _naive(to_ms(min(e.created_at for e in found.values())))
        same_millisecond = query.where(
            Execution.created_at >= last, Execution.created_at < last + MILLISECOND
        )
        found.update({e.execution_id: e for e in db.execute(same_millisecond).scalars()})
    summaries = {execution_id: e.summary_dict() for execution_id, e in found.items()}
    counts = JobManager(db).counts_by_execution(list(summaries))
    rows = [_live_row(row, counts.get(execution_id, {})) for execution_id, row in summaries.items()]
    db.commit()
    return sorted(rows, key=_list_key, reverse=True)[:limit]


def _changed_since_copied(db: Session, execution_ids: Sequence[str]) -> Set[str]:
    """Of these runs history returned, the ones Postgres holds newer than their copy
    (reopened by ``/retry-failed``, or ended again since): history's row of such a run is
    not the run any more, so it is not listed from there."""
    if not execution_ids:
        return set()
    changed = db.execute(
        select(Execution.execution_id).where(
            Execution.execution_id.in_(execution_ids), _not_copied(db)
        )
    ).scalars()
    found = set(changed)
    db.commit()
    return found


def _list_key(row: Mapping[str, Any]) -> Tuple[datetime, str]:
    return (datetime.fromisoformat(row["created_at"]), row["execution_id"])


@router.get("/executions", response_model=HistoryExecutionPage, response_model_exclude_unset=True)
def analytics_executions(
    pipeline: Optional[str] = Query(None, description="Only this pipeline's runs"),
    state: Optional[str] = Query(None, description="Comma-separated execution states"),
    triggered_by: Optional[str] = Query(
        None, description=f"Only runs started this way: {', '.join(ExecutionTrigger.ALL)}"
    ),
    start: Optional[datetime] = FROM,
    end: Optional[datetime] = TO,
    active_since: Optional[datetime] = Query(
        None, description="Only runs still open, or ended at or after (UTC)"
    ),
    cursor: Optional[str] = Query(None, description="`next_cursor` of the page before"),
    limit: int = Query(DEFAULT_PAGE, ge=1, le=MAX_PAGE),
    settings: AnalyticsSettings = Depends(get_settings),
    queries: Queries = Depends(get_queries),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Every run created in the range, newest first, open ones from Postgres and finished
    ones from ClickHouse, each once."""
    window = _window(settings, start, end)
    states = _states(state)
    _listed("triggered_by", triggered_by, ExecutionTrigger.ALL)
    before = _cursor(cursor)
    filters: Dict[str, Any] = {
        "pipeline": pipeline,
        "states": states,
        "triggered_by": triggered_by,
        "before": before,
        "limit": limit + 1,
        "active_since": _ask(lambda: asked(active_since)) if active_since else None,
    }
    live = _live_executions(db, window, **filters)
    history = _ask(lambda: queries.executions(window, **filters))
    # A run both stores returned is shown as Postgres has it. A run only history returned
    # that Postgres holds newer (it no longer passes the filters there) is not shown.
    stale = _changed_since_copied(db, [row["execution_id"] for row in history])
    merged: Dict[str, Dict[str, Any]] = {row["execution_id"]: row for row in history}
    merged.update({row["execution_id"]: row for row in live})
    shown = {row["execution_id"] for row in live}
    ordered = sorted(merged.values(), key=_list_key, reverse=True)
    read = ordered[:limit]
    more = len(ordered) > limit
    page = [row for row in read if row["execution_id"] in shown or row["execution_id"] not in stale]
    if len(page) < len(read):
        logger.debug(
            "History list: %d run(s) changed since their copy left out",
            len(read) - len(page),
            extra={"event": "analytics_stale_rows_hidden", "runs": len(read) - len(page)},
        )
    return {
        "window": window.window(),
        "executions": page,
        "next_cursor": (
            encode_cursor(read[-1]["created_at"], read[-1]["execution_id"]) if more else None
        ),
    }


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
        finished = row.state in OUTCOMES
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
