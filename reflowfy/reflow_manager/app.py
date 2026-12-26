"""FastAPI application for ReflowManager service."""

import base64
import binascii
import json
import logging
import os
import socket
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, AsyncGenerator, Callable, Dict, List, Literal, Optional, Tuple, cast
from fastapi import FastAPI, HTTPException, Depends, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DataError, IntegrityError
from sqlalchemy.orm import Session
from dotenv import load_dotenv

from reflowfy.core.request_checks import install_request_checks

# Load .env file if present
load_dotenv()

from reflowfy import __version__  # noqa: E402

from reflowfy.core.api_auth import install_api_auth  # noqa: E402
from reflowfy.reflow_manager.redaction import public_row, redact_row  # noqa: E402
from reflowfy.observability.context import bind_log_context  # noqa: E402
from reflowfy.observability.logging import setup_logging  # noqa: E402
from reflowfy.reflow_manager.database import get_db, init_db, engine, SessionLocal  # noqa: E402
from reflowfy.reflow_manager.rate_scheduler import router as budget_router  # noqa: E402
from reflowfy.reflow_manager.manager import ReflowManager  # noqa: E402
from reflowfy.reflow_manager.execution import ExecutionManager  # noqa: E402
from reflowfy.reflow_manager import lifecycle  # noqa: E402
from reflowfy.core.kafka_settings import KafkaSettings  # noqa: E402
from reflowfy.reflow_manager.factory import execution_mode, make_manager  # noqa: E402
from reflowfy.reflow_manager.pipeline_runner import PipelineRunner  # noqa: E402
from reflowfy.reflow_manager.schemas import (  # noqa: E402
    ChangeRateLimitsRequest,
    ErrorGroup,
    ExecutionAction,
    ExecutionRow,
    ExecutionStats,
    ExecutionSummary,
    FailedJob,
    FailedJobPage,
    JobRow,
    PipelineInfo,
    RetryFailedAnswer,
    RunAccepted,
    RunFoundRecordsRequest,
    SystemHealth,
    UpdateExecutionStateRequest,
    RunPipelineRequest,
)
from reflowfy.reflow_manager.dlq_routes import router as dlq_router  # noqa: E402
from reflowfy.reflow_manager.stats_routes import router as stats_router  # noqa: E402
from reflowfy.reflow_manager.schedule_routes import router as schedule_router  # noqa: E402
from reflowfy.reflow_manager.start_poller import (  # noqa: E402
    init_start_poller,
    stop_start_poller,
)
from reflowfy.reflow_manager.dlq_scheduler import (  # noqa: E402
    init_dlq_scheduler,
    stop_dlq_scheduler,
)
from reflowfy.reflow_manager.pipeline_scheduler import (  # noqa: E402
    init_pipeline_scheduler,
    stop_pipeline_scheduler,
)
from reflowfy.reflow_manager.content_dedup_scheduler import (  # noqa: E402
    init_content_dedup_scheduler,
    stop_content_dedup_scheduler,
)

# Named explicitly: the Dockerfiles start this with `python -m`, where __name__ is "__main__" and a
# logger named after it sits outside the "reflowfy" logger the JSON/Elasticsearch handlers hang off.
logger = logging.getLogger("reflowfy.reflow_manager.app")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Run startup initialization and graceful shutdown around the app's lifetime."""
    await _startup()
    from reflowfy.reflow_manager.supervisor import supervise

    try:
        # Stopped first: a run it took over during _shutdown would miss the hand-over.
        async with supervise(SessionLocal):
            yield
    finally:
        await _shutdown()


app = FastAPI(
    title="ReflowManager",
    description="Pipeline state management and rate limiting service",
    version=__version__,
    lifespan=lifespan,
)

# Set before the first route: `database.DBRoute`, as on every router of this service (a plain
# `def`, its connection back before the answer).
app.router.route_class = stats_router.route_class

# Optional bearer token (REFLOWFY_API_TOKEN). Added before CORS so CORS stays outermost
# and a 401 still carries its headers.
install_api_auth(app, service="reflow-manager")
install_request_checks(app)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    # Auth is a bearer header a caller sets itself, never a cookie: with credentials
    # allowed, "*" made Starlette echo any origin back with allow-credentials.
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(budget_router)
app.include_router(dlq_router)
app.include_router(stats_router)
app.include_router(schedule_router)


def _include_analytics_routes() -> None:
    """``/analytics/*`` (run history from ClickHouse); each answers 404 while analytics
    is off."""
    from reflowfy.reflow_manager.analytics_routes import router as analytics_router

    app.include_router(analytics_router)


_include_analytics_routes()


def _include_event_routes() -> None:
    """``GET /events``: the executions as they change (the console's live updates)."""
    from reflowfy.reflow_manager.event_routes import router as event_router

    app.include_router(event_router)


_include_event_routes()


def _include_archaeologist_routes() -> None:
    """``/archaeologist/*``: a push pipeline's records, found in Elasticsearch (its run
    route is below, beside ``/run``)."""
    from reflowfy.reflow_manager.archaeologist import router as archaeologist_router

    app.include_router(archaeologist_router)


_include_archaeologist_routes()

# Observability: expose Prometheus /metrics and instrument tracing.
from fastapi import Response  # noqa: E402
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest  # noqa: E402
from reflowfy.observability.tracing import init_tracing, instrument_fastapi  # noqa: E402
from reflowfy.store.leases import JobLeases  # noqa: E402
from reflowfy.store.states import ExecutionState, JobState  # noqa: E402
from reflowfy.reflow_manager.start import (  # noqa: E402
    InvalidParametersError,
    PipelineNotFoundError,
    check_runnable,
    drive_execution,
)


@app.get("/metrics")
def metrics_endpoint() -> Response:
    """Prometheus scrape endpoint (served directly — no mount redirect)."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


instrument_fastapi(app)  # its spans go to the tracer _startup sets


def _pipeline_runner_factory() -> PipelineRunner:
    """Build a PipelineRunner on a fresh session for background schedulers."""
    return make_manager(SessionLocal()).pipeline_runner


def get_reflow_manager(db: Session = Depends(get_db)) -> ReflowManager:
    """Get ReflowManager instance with database session."""
    return make_manager(db)


# ===== Health Check =====

_db_ready: bool = False  # set to True after successful init_db()
# Background components that failed to start: /health reports "degraded" and names them.
_failed_components: List[str] = []


def _components_failing() -> List[str]:
    """Those that did not start, and a scheduler that runs but not all it should."""
    from reflowfy.reflow_manager.pipeline_scheduler import get_pipeline_scheduler

    failing = list(_failed_components)
    scheduler = get_pipeline_scheduler()
    if scheduler is not None and not scheduler.up_to_date:
        failing.append(scheduler.label)
    return failing


@app.get("/health")
async def health_check() -> Any:
    """Health check endpoint. Returns 503 until the DB is initialized."""
    if not _db_ready:
        return JSONResponse(
            status_code=503,
            content={"status": "starting", "service": "reflow-manager", "version": __version__},
        )
    failing = _components_failing()
    if failing:
        # 200, not 503: the API itself works and a restart would not fix a bad schedule
        # row, but a scheduler that is not running must not look healthy.
        return {
            "status": "degraded",
            "service": "reflow-manager",
            "version": __version__,
            "failed_components": failing,
        }
    return {
        "status": "healthy",
        "service": "reflow-manager",
        "version": __version__,
    }


@app.get("/system/health", response_model=SystemHealth, response_model_exclude_unset=True)
async def system_health() -> Dict[str, Any]:
    """The platform part by part: this manager, Postgres, Kafka and the workers
    (distributed mode), each ok / degraded / down (``system_health.py``)."""
    from reflowfy.core.kafka_settings import KafkaSettings, connection_kwargs
    from reflowfy.reflow_manager import system_health

    failed = _components_failing()
    if not _db_ready:
        status, detail = system_health.DOWN, "starting: database not initialized yet"
    elif failed:
        status, detail = system_health.DEGRADED, f"not running: {', '.join(failed)}"
    else:
        status, detail = system_health.OK, f"reflow-manager {__version__}"
    component = {
        "name": "manager",
        "status": status,
        "version": __version__,
        "failed_components": failed,
        "detail": detail,
    }
    mode = execution_mode()
    kafka: Optional[Dict[str, Any]] = None
    if mode == "distributed":
        settings = KafkaSettings.from_env()
        kafka = {
            # Called by the probe: settings it refuses are Kafka's part of the report.
            "connect": lambda: connection_kwargs(
                settings.bootstrap_servers,
                security_protocol=settings.security_protocol,
                sasl_mechanism=settings.sasl_mechanism,
                sasl_username=settings.sasl_username,
                sasl_password=settings.sasl_password,
            ),
            "topic": settings.topic,
            "group_id": settings.group_id,
        }
    report = await system_health.collect(
        mode=mode, manager=component, session_factory=SessionLocal, kafka=kafka
    )
    # The variable as set, so a misspelt one shows.
    return {**report, "mode": os.getenv("EXECUTION_MODE", mode)}


# ===== Pipeline Registry =====


# Plain defs: to_dict calls the pipeline's own hooks (once each), which may block, so
# FastAPI runs these in its threadpool instead of on the event loop.
@app.get(
    "/pipelines/{pipeline_name}", response_model=PipelineInfo, response_model_exclude_unset=True
)
def get_pipeline(pipeline_name: str) -> Dict[str, Any]:
    """Get metadata for a registered pipeline by name."""
    from reflowfy.core.registry import pipeline_registry

    pipeline = pipeline_registry.get(pipeline_name)
    if not pipeline:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                f"Pipeline '{pipeline_name}' not found in registry"
                f"{pipeline_registry.describe_missing(pipeline_name)}"
            ),
        )
    return pipeline.to_dict()


@app.get("/pipelines", response_model=List[PipelineInfo], response_model_exclude_unset=True)
def list_pipelines() -> List[Dict[str, Any]]:
    """List all registered pipelines."""
    from reflowfy.core.registry import pipeline_registry

    return [p.to_dict() for p in pipeline_registry.list_all()]


# ===== Execution Management =====

#: Most executions one page of ``GET /executions`` returns.
EXECUTION_PAGE_MAX = 500


def _naive_utc(moment: datetime) -> datetime:
    """``created_at`` is stored as naive UTC; a query value with an offset is converted."""
    from reflowfy.reflow_manager.job_history import naive_utc

    return naive_utc(moment)


@app.patch(
    "/executions/{execution_id}/state",
    response_model=ExecutionRow,
    response_model_exclude_unset=True,
)
def update_execution_state(
    execution_id: str,
    request: UpdateExecutionStateRequest,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Administrative override of an execution's state: ``failed`` or ``cancelled`` only.

    This used to set any string and any transition: ``running -> completed`` while a loop was
    still dispatching, ``completed -> running`` with nothing driving it, or a state that does
    not exist (which every loop reads as "stop"). Those states have owners — ``completed`` is
    set by the system once every job finished, ``paused``/``running`` by ``/pause`` and
    ``/resume`` (which also restart the dispatch loop), a retry by ``/retry-failed``. What is
    left is force-failing a run that is stuck (with ``error_message``) and cancelling it.
    """
    if request.state not in ExecutionManager.STATES:
        raise HTTPException(
            status_code=422,  # Unprocessable Content
            detail=f"Unknown state '{request.state}'; states are {list(ExecutionManager.STATES)}",
        )
    if request.state not in (ExecutionState.FAILED, ExecutionState.CANCELLED):
        raise HTTPException(
            status_code=422,  # Unprocessable Content
            detail=(
                f"State '{request.state}' cannot be set directly. Use POST /executions/{{id}}/pause "
                "or /resume; '/retry-failed' reopens a failed run; 'completed' is set by the "
                "system when every job has finished. This endpoint only sets 'failed' or "
                "'cancelled'."
            ),
        )
    execution = manager.get_execution(execution_id)
    if not execution:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' not found",
        )
    if execution.state in ExecutionManager.TERMINAL_STATES:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Execution '{execution_id}' is already {execution.state}",
        )
    # The check above can be overtaken (the drive loop settling it meanwhile): the
    # transition is a compare-and-set and answers 409 when it loses.
    if request.state == ExecutionState.CANCELLED:
        cancelled = manager.cancel_execution(execution_id)
        if cancelled is None:
            raise _already_finished(execution_id)
        return _live_row(manager, cancelled.execution)
    failed = manager.force_fail_execution(execution_id, request.error_message)
    if failed is None:
        raise _already_finished(execution_id)
    return _live_row(manager, failed.execution)


def _already_finished(execution_id: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail=f"Execution '{execution_id}' has already finished",
    )


@app.post(
    "/executions/{execution_id}/cancel",
    response_model=ExecutionAction,
    response_model_exclude_unset=True,
)
def cancel_execution(
    execution_id: str,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Cancel an execution that has not finished.

    Dispatching and planning stop (within about a second, or when a blocking source call
    returns), and every job no worker has started is marked ``cancelled``; messages already
    in Kafka are skipped by the workers. Jobs that are already running finish — they cannot be
    interrupted — so a little more may still be delivered after this returns. Under a record
    rate limit (``record_rate_limit``) a running job stops at its next wait for tokens.
    """
    if not manager.get_execution(execution_id):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' not found",
        )
    cancelled = manager.cancel_execution(execution_id)
    if cancelled is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Execution '{execution_id}' has already finished",
        )
    return {
        "message": "Execution cancelled",
        "cancelled_jobs": cancelled.cancelled_jobs,
        "execution": _live_row(manager, cancelled.execution),
    }


@app.patch("/executions/{execution_id}/rate-limit")
def change_rate_limits(
    execution_id: str,
    request: ChangeRateLimitsRequest,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Change a running, paused or still-planning execution's rate limits.

    ``rate_limit`` (jobs per minute) and/or ``record_rate_limit`` (records per minute, all
    workers together); a field left out keeps its rate, 0 or null lifts that limit. It
    applies within about a second: the dispatch loop follows the new job rate, and every
    job a worker sends from then on — those already queued in Kafka included — takes from
    the record bucket at the new rate. A job that started sending with no record limit at
    all finishes unpaced. Saved on the execution, so a resume keeps it. A finished
    execution answers 409.
    """
    from reflowfy.reflow_manager.rate_limiter import RateChangeRefused

    changes = {field: getattr(request, field) for field in request.model_fields_set}
    if not changes:
        raise HTTPException(
            status_code=422,  # Unprocessable Content
            detail="Give rate_limit and/or record_rate_limit (per minute; 0 lifts the limit)",
        )
    try:
        return manager.change_rate_limits(execution_id, changes)
    except RateChangeRefused as e:
        raise HTTPException(status_code=e.status_code, detail=str(e)) from None


@app.post(
    "/executions/{execution_id}/pause",
    response_model=ExecutionAction,
    response_model_exclude_unset=True,
)
def pause_execution(
    execution_id: str,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Pause an execution: no new jobs are sent (within about a second, or one
    rate-limit token wait); jobs already in flight still finish."""
    if not manager.get_execution(execution_id):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' not found",
        )
    execution = manager.pause_execution(execution_id)
    if not execution:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Execution '{execution_id}' is not running",
        )

    return {"message": "Execution paused", "execution": _live_row(manager, execution)}


@app.post(
    "/executions/{execution_id}/resume",
    response_model=ExecutionAction,
    response_model_exclude_unset=True,
)
def resume_execution(
    execution_id: str,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Resume a paused execution: mark it running and restart its dispatch loop.

    The loop of a paused execution exits within about a second of the pause, so
    the state change alone would leave nothing sending. If the old loop is still
    winding down, the new one stands by on the execution's dispatch lease instead of
    doubling the rate.
    """
    if not manager.get_execution(execution_id):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' not found",
        )
    execution = manager.resume_execution(execution_id)
    if not execution:
        # 409 as /pause answers: it was one 400 "not found or not paused" for both.
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Execution '{execution_id}' is not paused",
        )

    _resume_on_thread_of_its_own(execution_id)
    return {"message": "Execution resumed", "execution": _live_row(manager, execution)}


@app.post(
    "/executions/{execution_id}/retry-failed",
    response_model=RetryFailedAnswer,
    response_model_exclude_unset=True,
)
def retry_failed_jobs(
    execution_id: str,
    error_contains: Optional[str] = None,
    error_type: Optional[str] = Query(
        None,
        description="Only the jobs GET /executions/{id}/errors?group=error_type counts under "
        "this type; empty (error_type=) for its group without a type",
    ),
    force: bool = Query(False, description="Retry even while history is not synced yet"),
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Re-run an execution's failed jobs (optionally only those whose error contains
    ``error_contains``, or of one ``error_type``) and resume dispatching.

    Retried jobs run again from scratch: a job that had already written part of its
    records to the destination before failing writes them a second time. With
    ``enable_duplicate_records=false`` (content dedup) it leaves out the records the
    destination had acknowledged.

    With analytics on, a retry clears the failures it re-runs, so it answers 409 while
    one is not in ClickHouse yet (seconds, unless ClickHouse is down); ``force=true``
    retries anyway, and those failures are missing from history.
    """
    execution = manager.get_execution(execution_id)
    if not execution:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' not found",
        )
    if execution.state == ExecutionState.PAUSED:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Execution '{execution_id}' is paused; resume it first",
        )

    # The stored row's id, not the request's: it is logged (log injection, Sonar S5145).
    _check_history_synced(manager, execution.execution_id, error_contains, error_type, force)
    requeued, reopened = manager.retry_failed(execution_id, error_contains, error_type)
    if reopened:
        _resume_on_thread_of_its_own(execution_id)
    return {"execution_id": execution_id, "requeued": requeued}


def _check_history_synced(
    manager: ReflowManager,
    execution_id: str,
    error_contains: Optional[str],
    error_type: Optional[str],
    force: bool,
) -> None:
    """409 while a failed job the retry would requeue is not in ClickHouse; with ``force``
    log and count what history loses instead. It asks ClickHouse and waits for the sync, so
    only a route that runs in a thread may call it."""
    from reflowfy.observability import metrics
    from reflowfy.reflow_manager.analytics_sync import failed_jobs_waiting

    waiting = failed_jobs_waiting(manager.db, execution_id, error_contains, error_type)
    if not waiting:
        return
    if not force:
        logger.info(
            "Retry of %s refused: %d failed job(s) not in ClickHouse yet",
            execution_id,
            waiting,
            extra={"event": "analytics_retry_waiting_for_sync", "jobs_waiting": waiting},
        )
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"History of {waiting} failed job(s) is not synced yet; try again in a "
                "moment, or retry with force=true to leave them out of history"
            ),
        )
    logger.warning(
        "Retry of %s forced: %d failed job(s) leave history unsynced",
        execution_id,
        waiting,
        extra={"event": "analytics_history_skipped", "jobs_skipped": waiting},
    )
    metrics.analytics_rows_dropped_total.labels(stream="jobs").inc(waiting)


def _listed(name: str, value: Optional[str], allowed: Tuple[str, ...]) -> List[str]:
    """A comma-separated filter's values; a 422 naming the first one not in ``allowed``.

    "" and "," alike mean no filter: an empty list would filter everything out.
    """
    values = [v.strip() for v in (value or "").split(",") if v.strip()]
    unknown = sorted(set(values) - set(allowed))
    if unknown:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Unknown {name} '{unknown[0]}': one of {', '.join(sorted(allowed))}",
        )
    return values


@app.get("/executions", response_model=List[ExecutionSummary], response_model_exclude_unset=True)
def list_executions(
    pipeline: Optional[str] = None,
    state: Optional[str] = Query(None, description="One state, or several comma-separated"),
    triggered_by: Optional[str] = Query(
        None, description="What started it (api, schedule, dlq, …), one or several comma-separated"
    ),
    since: Optional[datetime] = Query(None, description="Created at or after (UTC)"),
    until: Optional[datetime] = Query(None, description="Created before (UTC)"),
    active_since: Optional[datetime] = Query(
        None, description="Still open, or ended at or after (UTC)"
    ),
    limit: int = Query(50, ge=1, le=EXECUTION_PAGE_MAX),
    offset: int = Query(0, ge=0),
    before: Optional[str] = Query(None, description="Only executions listed after this one"),
    latest: bool = Query(False, description="Only the newest execution of each pipeline"),
    manager: ReflowManager = Depends(get_reflow_manager),
) -> List[Dict[str, Any]]:
    """Executions, newest first; ``pipeline``, ``state``, ``triggered_by``, ``since``,
    ``until`` and ``active_since`` filter, ``limit``/``offset`` page.

    ``before`` (the last execution id of the previous page) pages on ``(created_at,
    execution_id)`` instead, so a run started while you page does not shift the pages.
    Without this route an execution was reachable only by an id kept from its ``/run``
    answer. Rows leave out ``runtime_params`` (``/executions/{id}/stats`` has them).
    """
    from reflowfy.store.states import ExecutionTrigger

    states = _listed("state", state, ExecutionState.ALL)
    triggers = _listed("triggered_by", triggered_by, ExecutionTrigger.ALL)
    from reflowfy.reflow_manager.execution import ExecutionPage, with_live_counts

    page = ExecutionPage(
        pipeline=pipeline,
        states=states,
        triggers=triggers,
        since=_naive_utc(since) if since else None,
        until=_naive_utc(until) if until else None,
        active_since=_naive_utc(active_since) if active_since else None,
        before=before,
        latest=latest,
    )
    try:
        rows = manager.execution_manager.list_executions(page, limit=limit, offset=offset)
    except LookupError as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(e))
    counts = manager.job_manager.counts_by_execution([row.execution_id for row in rows])
    return [
        redact_row(with_live_counts(row.summary_dict(), counts.get(row.execution_id, {})))
        for row in rows
    ]


def _live_row(manager: ReflowManager, execution: Any) -> Dict[str, Any]:
    """:func:`public_row` with the job counters read from the jobs table: the row's own
    are written only at drive-loop checkpoints, so pause and cancel echoed stale ones."""
    from reflowfy.reflow_manager.execution import with_live_counts

    counts = manager.job_manager.counts_by_execution([execution.execution_id])
    return with_live_counts(public_row(execution), counts.get(execution.execution_id, {}))


# ===== Jobs =====


def _validate_job_state(state: Optional[str]) -> None:
    if state is not None and state not in JobState.ALL:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Unknown job state '{state}': one of {', '.join(sorted(JobState.ALL))}",
        )


def _decode_job_cursor(cursor: Optional[str]) -> Optional[Tuple[datetime, str]]:
    if cursor is None:
        return None
    try:
        values = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
        if not isinstance(values, list) or len(cast(List[Any], values)) != 2:
            raise ValueError("expected a timestamp and job ID")
        created_at, job_id = cast(List[Any], values)
        if not isinstance(created_at, str) or not isinstance(job_id, str) or len(job_id) > 255:
            raise ValueError("invalid timestamp or job ID")
        position = datetime.fromisoformat(created_at)
        if position.tzinfo is not None or position.isoformat() != created_at:
            raise ValueError("invalid timestamp")
        return position, job_id
    except (ValueError, binascii.Error, RecursionError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="Invalid job cursor"
        ) from exc


def _require_execution(manager: ReflowManager, execution_id: str) -> None:
    if not manager.get_execution(execution_id):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' not found",
        )


#: Most failed jobs one ``/errors`` answer holds: 200k of them took the manager 2 GB.
MAX_ERRORS = 1000


def _masked(error: object) -> str:
    """An error's text without the passwords and the data it quotes."""
    from reflowfy.core.secrets import mask_error_text

    return mask_error_text(str(error)) or ""


def _job_error_row(job: Any) -> Dict[str, Any]:
    from reflowfy.core.secrets import mask_error_text

    return {
        "job_id": job.job_id,
        "batch_number": job.batch_number,
        "error_message": mask_error_text(job.error_message),
        "error_traceback": mask_error_text(job.error_traceback),
        "failed_at": job.completed_at.isoformat() if job.completed_at else None,
    }


def _job_page(
    manager: ReflowManager,
    execution_id: str,
    state: Optional[str],
    limit: int,
    cursor: Optional[str],
    *,
    errors_only: bool = False,
) -> Dict[str, Any]:
    after = _decode_job_cursor(cursor)
    jobs, has_more = manager.job_manager.get_job_page(
        execution_id, state, limit, after, errors_only=errors_only
    )
    if not jobs:
        _require_execution(manager, execution_id)
    next_cursor = None
    if has_more:
        last = jobs[-1]
        position = json.dumps([last.created_at.isoformat(), last.job_id]).encode("utf-8")
        next_cursor = base64.urlsafe_b64encode(position).decode("ascii")
    serialize = _job_error_row if errors_only else public_row
    return {"items": [serialize(job) for job in jobs], "next_cursor": next_cursor}


@app.get(
    "/executions/{execution_id}/jobs",
    response_model=List[JobRow],
    response_model_exclude_unset=True,
)
def get_jobs(
    execution_id: str,
    state: Optional[str] = None,
    limit: Optional[int] = Query(None, ge=1),
    offset: int = Query(0, ge=0),
    compact: bool = Query(
        False,
        description="Cut every list in job_payload longer than 20 items (a push job's "
        "records) to its first 20, naming each cut list and its length in _truncated",
    ),
    manager: ReflowManager = Depends(get_reflow_manager),
) -> List[Dict[str, Any]]:
    """Get jobs for an execution, oldest first; ``limit``/``offset`` page through them.

    Without ``limit`` every job is returned, as before: for a run of millions of jobs,
    page instead. ``/executions/{id}/stats`` has the count of each state, for the pages.
    """
    _validate_job_state(state)
    jobs = manager.job_manager.get_jobs(execution_id, state, limit=limit, offset=offset)
    if not jobs:
        _require_execution(manager, execution_id)
    return [_compact_row(job) if compact else public_row(job) for job in jobs]


def _compact_row(job: Any) -> Dict[str, Any]:
    """A job's row with every long list of its payload cut (``compact=true``)."""
    from reflowfy.reflow_manager.job_history import payload_preview

    row = public_row(job)
    row["job_payload"] = payload_preview(row["job_payload"])
    return row


@app.get("/executions/{execution_id}/jobs/page")
def get_jobs_page(
    execution_id: str,
    state: Optional[str] = None,
    limit: int = Query(100, ge=1, le=1000),
    cursor: Optional[str] = Query(None, max_length=4096),
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Get one page of jobs, oldest first."""
    _validate_job_state(state)
    return _job_page(manager, execution_id, state, limit, cursor)


# After /jobs/page: the first route that matches answers.
@app.get(
    "/executions/{execution_id}/jobs/{job_id}",
    response_model=JobRow,
    response_model_exclude_unset=True,
)
def get_job(
    execution_id: str,
    job_id: str,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """One job of an execution, as ``/executions/{id}/jobs?compact=true`` lists it."""
    job = manager.job_manager.get_job(job_id)
    if job is None or job.execution_id != execution_id:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Execution '{execution_id}' has no job '{job_id}'",
        )
    return _compact_row(job)


@app.get(
    "/executions/{execution_id}/errors",
    response_model=List[ErrorGroup] | List[FailedJob],
    response_model_exclude_unset=True,
)
def get_execution_errors(
    execution_id: str,
    group: Optional[Literal["error_type"]] = Query(
        None,
        description="error_type: one row per error type (count, first and last failure, "
        "a sample job and its message) instead of one per failed job",
    ),
    limit: int = Query(MAX_ERRORS, ge=1, le=MAX_ERRORS),
    offset: int = Query(0, ge=0),
    manager: ReflowManager = Depends(get_reflow_manager),
) -> List[Dict[str, Any]]:
    """Failed jobs with their error messages and tracebacks, oldest first, at most 1000,
    or with ``group=error_type`` the failures grouped by type.

    ``limit``/``offset`` page through the rest; ``/errors/page`` says whether there is more.
    """
    if group is not None:
        from reflowfy.reflow_manager.job_history import error_groups

        _require_execution(manager, execution_id)
        return error_groups(manager.db, execution_id=execution_id)

    failed_jobs = manager.job_manager.get_job_errors(execution_id, limit=limit, offset=offset)
    if len(failed_jobs) == MAX_ERRORS:
        logger.info(
            "Answered the first %d failed jobs of the page asked for; the rest take `offset`",
            MAX_ERRORS,
            extra={"event": "execution_errors_capped", "execution_id": execution_id},
        )
    if not failed_jobs:
        _require_execution(manager, execution_id)
    return [_job_error_row(job) for job in failed_jobs]


@app.get(
    "/executions/{execution_id}/errors/page",
    response_model=FailedJobPage,
    response_model_exclude_unset=True,
)
def get_execution_errors_page(
    execution_id: str,
    limit: int = Query(100, ge=1, le=1000),
    cursor: Optional[str] = Query(None, max_length=4096),
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Get one page of failed jobs with their error messages and tracebacks."""
    return _job_page(manager, execution_id, JobState.FAILED, limit, cursor, errors_only=True)


# ===== Pipeline Execution (New Simplified API) =====


@app.post("/run", status_code=status.HTTP_202_ACCEPTED)
def run_pipeline(
    request: RunPipelineRequest,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """
    Run a pipeline.

    Returns immediately with 202 Accepted and execution details.
    Job splitting and dispatching happens in the background.

    Use GET /executions/{execution_id} to check progress.
    """
    import uuid

    try:
        # Generate execution ID if not provided
        execution_id = request.execution_id or str(uuid.uuid4())

        # Reject what can never run now, with a 4xx, instead of accepting it (202) and
        # failing in the background where the caller has to go and look.
        runtime_params = request.runtime_params or {}
        try:
            pipeline = check_runnable(request.pipeline_name, runtime_params)
        except PipelineNotFoundError as exc:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        except InvalidParametersError as exc:
            raise HTTPException(status_code=422, detail=str(exc))  # Unprocessable Content
        from reflowfy.reflow_manager import factory

        no_kafka = factory.distributed_unavailable(request.mode)
        if no_kafka:
            logger.info(
                "Run refused: %s",
                no_kafka,
                extra={"event": "run_refused_no_kafka", "pipeline_name": request.pipeline_name},
            )
            raise HTTPException(status_code=422, detail=no_kafka)

        manager = make_manager(db)
        if manager.get_execution(execution_id):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Execution '{execution_id}' already exists",
            )

        # A parameter the pipeline does not declare is ignored, which makes a typo
        # (`totl=5`) run silently on defaults. Say so in the response. Only for pipelines
        # that declare parameters at all: an untyped legacy pipeline reads whatever it likes.
        # A PushPipeline's `records` is not in define_parameters() but is its input: every
        # push run of one that declared any parameter was told `records` was ignored.
        declared = {p.name for p in pipeline.define_parameters()}
        declared |= set(pipeline.execution_only_params) if declared else set()
        unknown = sorted(
            k for k in runtime_params if declared and k not in declared and not k.startswith("_")
        )
        if unknown:
            logger.warning(
                "Run of %s passed undeclared parameter(s) %s; they are ignored by the pipeline's "
                "own declaration",
                request.pipeline_name,
                unknown,
                extra={
                    "event": "run_undeclared_params",
                    "execution_id": execution_id,
                    "pipeline_name": request.pipeline_name,
                },
            )

        from reflowfy.store.states import ExecutionTrigger

        # Create initial execution record (pending state)
        manager.create_execution(
            execution_id=execution_id,
            pipeline_name=request.pipeline_name,
            runtime_params=request.runtime_params or {},
            rate_limit=request.rate_limit,
            record_rate_limit=request.record_rate_limit,
            triggered_by=ExecutionTrigger.API,
            reason=request.reason,
        )

        logger.info(
            "Run accepted",
            extra={
                "event": "run_accepted",
                "execution_id": execution_id,
                "pipeline_name": request.pipeline_name,
                "mode": request.mode,
                "rate_limit": request.rate_limit,
                "record_rate_limit": request.record_rate_limit,
                "has_reason": request.reason is not None,
                "param_count": len(runtime_params),
            },
        )

        # Plan and dispatch on a thread of the run's own, not a BackgroundTask
        # (on_thread_of_its_own says why).
        from reflowfy.reflow_manager.start import on_thread_of_its_own

        def dispatch() -> None:
            _dispatch_pipeline_jobs(
                execution_id=execution_id,
                pipeline_name=request.pipeline_name,
                runtime_params=runtime_params,
                rate_limit_override=request.rate_limit,
                mode=request.mode,
                enable_duplicate_records=request.enable_duplicate_records,
            )

        on_thread_of_its_own(execution_id, dispatch)

        # Return immediately with execution details
        accepted: Dict[str, Any] = {
            "execution_id": execution_id,
            "pipeline_name": request.pipeline_name,
            # The mode the run uses: the request's, else this manager's EXECUTION_MODE.
            "mode": request.mode or execution_mode(),
            "state": ExecutionState.PENDING,  # "running" once the background task starts
            "message": "Pipeline execution accepted. Jobs are being dispatched in background.",
            "status_url": f"/executions/{execution_id}/stats",
        }
        if unknown:
            accepted["warnings"] = [f"parameters not declared by the pipeline (ignored): {unknown}"]
        return accepted

    except HTTPException:
        raise

    except IntegrityError:
        # Two requests with the same execution_id raced past the existence check above.
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Execution '{request.execution_id}' already exists",
        )

    except DataError as exc:
        # A value PostgreSQL cannot hold (a NaN parameter): the caller's to correct. Its
        # first line alone: the rest is the statement.
        db.rollback()
        first_line = str(exc.orig).strip().partition("\n")[0]
        raise HTTPException(
            status_code=422,
            detail=f"The run cannot be stored: {_masked(first_line)}",
        )

    except Exception as e:
        logger.exception(
            "Failed to start pipeline %s",
            request.pipeline_name,
            extra={"event": "run_failed", "pipeline_name": request.pipeline_name},
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to start pipeline: {_masked(e)}",
        )


@app.post(
    "/archaeologist/run",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=RunAccepted,
    response_model_exclude_unset=True,
)
def run_found_records(
    request: RunFoundRecordsRequest, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """Run a push pipeline with the records a search found (``POST /archaeologist/search``),
    exactly those: they are read again from the same point in time."""
    from reflowfy.reflow_manager import archaeologist

    loaded = archaeologist.loaded_run(request)
    accepted = run_pipeline(loaded.run, db)
    loaded.started(accepted["execution_id"])
    return accepted


@bind_log_context("execution_id", "pipeline_name")
def _dispatch_pipeline_jobs(
    execution_id: str,
    pipeline_name: str,
    runtime_params: Dict[str, Any],
    rate_limit_override: Optional[float] = None,
    mode: Optional[str] = None,
    enable_duplicate_records: Optional[bool] = None,
) -> None:
    """On its own thread: plan and drive the execution ``/run`` just created."""
    drive_execution(
        SessionLocal(),
        lambda db: make_manager(db, mode=mode),
        execution_id,
        pipeline_name,
        runtime_params,
        log=logger,
        rate_limit_override=rate_limit_override,
        enable_duplicate_records=enable_duplicate_records,
    )


# ===== Statistics =====


@app.get(
    "/executions/{execution_id}/stats",
    response_model=ExecutionStats,
    response_model_exclude_unset=True,
)
def get_execution_stats(
    execution_id: str,
    manager: ReflowManager = Depends(get_reflow_manager),
) -> Dict[str, Any]:
    """Get detailed execution statistics."""
    try:
        stats = manager.get_execution_stats(execution_id)

        if not stats:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Execution '{execution_id}' not found",
            )

        return redact_row(stats)
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(
            "Error fetching execution stats",
            extra={"event": "stats_error", "execution_id": execution_id},
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error fetching execution stats: {_masked(e)}",
        )


async def _startup() -> None:
    """Initialize database and load pipelines on startup."""
    setup_logging(service_name="reflow-manager")
    init_tracing(service_name="reflow-manager")  # after logging: it logs its settings
    logger.info(
        "Starting ReflowManager service (version %s)",
        __version__,
        extra={"event": "service_start"},
    )

    # Initialize database (retries internally until DB is ready)
    global _db_ready
    logger.info("Initializing database...", extra={"event": "db_init"})
    init_db()
    _db_ready = True
    logger.info("Database initialized", extra={"event": "db_ready"})

    # Load pipelines using global discovery (module from PIPELINE_MODULE env)
    from reflowfy.core.pipeline_discovery import discover_and_load_pipelines

    discover_and_load_pipelines()

    kafka = KafkaSettings.from_env()
    logger.info(
        "Kafka=%s topic=%s auth=%s",
        kafka.bootstrap_servers,
        kafka.topic,
        kafka.describe_auth(),
        extra={"event": "service_config"},
    )
    JobLeases.from_env().warn_if_inconsistent(logger)

    # Lifecycle hooks fire on every terminal transition from here on
    # (before recovery, which can settle executions).
    lifecycle.install()

    logger.info("Checking for interrupted executions...", extra={"event": "recovery_check"})
    await _recover_interrupted_executions()

    _failed_components.clear()
    _start_component("DLQ Scheduler", lambda: init_dlq_scheduler(_pipeline_runner_factory))
    _start_component(
        "Pipeline Scheduler", lambda: init_pipeline_scheduler(_pipeline_runner_factory)
    )
    _start_component("Pipeline Start Poller", lambda: init_start_poller(_pipeline_runner_factory))
    from reflowfy.reflow_manager.analytics_sync import init_analytics_sync

    # Before the retention sweeper, which sweeps at once: with no sync registered yet its
    # first sweep held nothing, and deleted runs whose history was not copied
    _start_component("Analytics Sync", init_analytics_sync)
    _start_component("Content Dedup Sweeper", init_content_dedup_scheduler)
    _start_component("Hook Sweeper", lambda: lifecycle.init_hook_sweeper(engine))


def _start_component(name: str, start: Callable[[], Any]) -> None:
    """Start one background component; a failure is logged and shows on /health."""
    try:
        start()
        logger.info("%s initialized", name, extra={"event": "scheduler_ready"})
    except Exception:
        _failed_components.append(name)
        logger.exception("Failed to initialize %s", name, extra={"event": "scheduler_init_failed"})


async def _recover_interrupted_executions() -> None:
    """Find and resume any executions that were interrupted by a crash."""
    db = SessionLocal()
    try:
        manager = make_manager(db)

        # Dispatch leases held by an earlier process on this host died with it (a
        # container restart keeps the hostname). Free them so recovery resumes now
        # instead of standing by until the dead loop's heartbeat goes stale.
        released = manager.execution_manager.release_drivers_on_host(socket.gethostname())
        if released:
            logger.info(
                "Released %d dispatch lease(s) left by a previous process",
                released,
                extra={"event": "driver_leases_released", "leases_released": released},
            )

        interrupted = manager.execution_manager.get_interrupted_executions()

        if not interrupted:
            logger.info("No interrupted executions found", extra={"event": "recovery_none"})
            return

        logger.info(
            "Found %d interrupted execution(s)",
            len(interrupted),
            extra={"event": "recovery_found", "executions_interrupted": len(interrupted)},
        )

        # Resume each in a background thread (don't block startup)
        for execution in interrupted:
            logger.info(
                "Scheduling resume",
                extra={
                    "event": "recovery_resume_scheduled",
                    "execution_id": execution.execution_id,
                    "pipeline_name": execution.pipeline_name,
                    "state": execution.state,
                },
            )
            _resume_on_thread_of_its_own(execution.execution_id)

        logger.info(
            "Scheduled %d execution(s) for recovery",
            len(interrupted),
            extra={"event": "recovery_scheduled"},
        )

    finally:
        db.close()


def _resume_on_thread_of_its_own(execution_id: str) -> None:
    """Restart an execution's dispatch loop on a thread of the run's own."""
    from reflowfy.reflow_manager.start import on_thread_of_its_own

    on_thread_of_its_own(execution_id, lambda: _resume_execution_sync(execution_id))


@bind_log_context("execution_id")
def _resume_execution_sync(execution_id: str) -> None:
    """Resume an execution (on a thread of its own: _resume_on_thread_of_its_own)."""
    from reflowfy.reflow_manager.start import fail_unless_driven
    from reflowfy.store.db_errors import PERMANENT_DB_ERRORS, TRANSIENT_DB_ERRORS

    db = SessionLocal()
    try:
        # The mode it was planned for, not this manager's: a mode=local run went on over
        # Kafka. None on a run from before the column.
        execution = ExecutionManager(db).get_execution(execution_id)
        manager = make_manager(db, mode=execution.mode if execution else None)
        manager.pipeline_runner.resume_execution(execution_id)
    except PERMANENT_DB_ERRORS as exc:
        logger.exception("Failed to resume execution", extra={"event": "resume_failed"})
        fail_unless_driven(db, execution_id, exc)
    except TRANSIENT_DB_ERRORS:
        # Before resume_execution's own retries. The jobs are safe in the database: the run
        # stays open for the next recovery.
        logger.exception("Failed to resume execution", extra={"event": "resume_failed"})
    except Exception as exc:
        logger.exception("Failed to resume execution", extra={"event": "resume_failed"})
        fail_unless_driven(db, execution_id, exc)
    finally:
        db.close()


async def _shutdown() -> None:
    """Gracefully stop background schedulers on service shutdown."""
    logger.info("Shutting down ReflowManager service", extra={"event": "service_stop"})
    stop_pipeline_scheduler()
    stop_dlq_scheduler()
    stop_start_poller()
    stop_content_dedup_scheduler()
    lifecycle.stop_hook_sweeper()
    # Nothing starts a run any more: hand the ones in flight over (start.stop_runs).
    import asyncio

    from reflowfy.reflow_manager.start import stop_runs

    # In a thread: the wait (up to RUN_STOP_TIMEOUT_SECONDS) must not freeze this loop.
    await asyncio.to_thread(stop_runs, timeout=float(os.getenv("RUN_STOP_TIMEOUT_SECONDS", "20")))
    # Let lifecycle hooks in flight finish (each is bounded by HOOK_TIMEOUT_SECONDS).
    if not lifecycle.wait_for_hooks(timeout=lifecycle.hook_timeout_seconds() + 5):
        logger.warning(
            "Shutting down with lifecycle hooks still running",
            extra={"event": "hooks_abandoned"},
        )
    # Last: the runs and hooks above may still have finished rows to send.
    from reflowfy.reflow_manager.analytics_sync import stop_analytics_sync

    stop_analytics_sync()
    from reflowfy.observability.tracing import shutdown_tracing

    await asyncio.to_thread(shutdown_tracing)
    logger.info("Shutdown complete", extra={"event": "service_stopped"})


# Main entry point
def main() -> None:
    """Run the FastAPI application."""
    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "8001"))

    logger.info(
        "ReflowManager service starting on http://%s:%d",
        host,
        port,
        extra={"event": "service_listen"},
    )
    from reflowfy.core.serving import serve

    serve(app, host, port)
    from reflowfy.observability.tracing import flush_tracing

    # Leave now, without Python's own shutdown: it refuses new threads while a run that
    # outlasted the hand-over still goes on in its own, so in local mode the job in hand ended
    # `failed` ("cannot schedule new futures after shutdown"). Cut off instead, it is requeued
    # by the next manager.
    flush_tracing()
    logging.shutdown()
    os._exit(0)


if __name__ == "__main__":
    main()
