"""Schedule management routes for ReflowManager."""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func
from sqlalchemy.orm import Session

from reflowfy.contracts import ArchiveList, ScheduleChange, ScheduleList
from reflowfy.contracts.schedules import ArchivedRun
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.reflow_manager.database import DBRoute, get_db
from reflowfy.reflow_manager.execution import live_job_counts
from reflowfy.reflow_manager.pipeline_scheduler import next_run_after
from reflowfy.store.models import DLQJobArchive, Execution, PipelineSchedule
from reflowfy.store.states import ExecutionState, ScheduleEnabled

logger = logging.getLogger(__name__)

router = APIRouter(route_class=DBRoute)


class PauseScheduleRequest(BaseModel):
    """Optional body of a pause: why, shown on the schedule until it is resumed."""

    model_config = ConfigDict(extra="forbid")

    reason: Optional[str] = Field(default=None, max_length=500)


#: How many fire times ``GET /schedules?upcoming=`` may ask for, per schedule.
UPCOMING_MAX = 20


@router.get("/schedules", response_model=ScheduleList, response_model_exclude_unset=True)
def list_schedules(
    upcoming: int = Query(
        0,
        ge=0,
        le=UPCOMING_MAX,
        description="Also list each schedule's next N fire times (upcoming_runs), from "
        "next_run_at on; a paused schedule has none",
    ),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """List all pipeline schedule entries, each with the state of the execution it last
    started (``last_execution_state``, None before its first run or once that execution
    is purged)."""
    rows = (
        db.query(PipelineSchedule, Execution.state)
        .outerjoin(Execution, Execution.execution_id == PipelineSchedule.last_execution_id)
        .order_by(PipelineSchedule.pipeline_name, PipelineSchedule.schedule_name)
        .all()
    )
    schedules: List[Dict[str, Any]] = []
    for row, last_state in rows:
        data = public_row(row)
        data["last_execution_state"] = last_state
        if upcoming:
            data["upcoming_runs"] = _upcoming(row, upcoming)
        schedules.append(data)
    return {"schedules": schedules, "total": len(rows)}


def _upcoming(row: PipelineSchedule, count: int) -> List[str]:
    """The schedule's next ``count`` fire times: ``next_run_at`` and the cron times after
    it. Empty for a paused schedule (the poll skips it; resume picks a new time) and for one
    no longer declared in code (``enabled`` false: the poll skips it too). At most
    ``UPCOMING_MAX``, whoever calls it: the bound is this function's, not only the route's."""
    if row.paused or row.enabled != ScheduleEnabled.TRUE:
        return []
    times = [row.next_run_at]
    for _ in range(min(count, UPCOMING_MAX) - 1):
        times.append(next_run_after(row.cron_expression, times[-1]))
    return [t.isoformat() for t in times]


@router.get("/schedules/{pipeline_name}")
def get_schedule(pipeline_name: str, db: Session = Depends(get_db)) -> Dict[str, Any]:
    """Get all named schedules for a pipeline, each with last-execution enrichment."""
    rows = (
        db.query(PipelineSchedule)
        .filter(PipelineSchedule.pipeline_name == pipeline_name)
        .order_by(PipelineSchedule.schedule_name)
        .all()
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Schedule '{pipeline_name}' not found")

    schedules: List[Dict[str, Any]] = []
    for row in rows:
        data = public_row(row)
        if row.last_execution_id:
            exec_row = (
                db.query(Execution).filter(Execution.execution_id == row.last_execution_id).first()
            )
            if exec_row:
                counts = live_job_counts(db, [row.last_execution_id])[row.last_execution_id]
                data["last_execution_state"] = exec_row.state
                data["last_execution_jobs_completed"] = counts["jobs_completed"]
                data["last_execution_jobs_failed"] = counts["jobs_failed"]
        schedules.append(data)

    return {"pipeline_name": pipeline_name, "schedules": schedules}


@router.get("/schedules/{pipeline_name}/stats")
def get_schedule_stats(pipeline_name: str, db: Session = Depends(get_db)) -> Dict[str, Any]:
    """Execution history stats for a scheduled pipeline, across all its named schedules."""
    rows = (
        db.query(PipelineSchedule)
        .filter(PipelineSchedule.pipeline_name == pipeline_name)
        .order_by(PipelineSchedule.schedule_name)
        .all()
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Schedule '{pipeline_name}' not found")

    # Execution counts have no schedule_name, so they stay pipeline-wide.
    counts = (
        db.query(Execution.state, func.count(Execution.execution_id))
        .filter(Execution.pipeline_name == pipeline_name)
        .group_by(Execution.state)
        .all()
    )
    by_state = {state: cnt for state, cnt in counts}
    total = sum(by_state.values())

    schedules: List[Dict[str, Any]] = []
    for row in rows:
        last_exec_state = None
        if row.last_execution_id:
            exec_row = (
                db.query(Execution).filter(Execution.execution_id == row.last_execution_id).first()
            )
            last_exec_state = exec_row.state if exec_row else None

        schedules.append(
            {
                "schedule_name": row.schedule_name,
                "cron_expression": row.cron_expression,
                "next_run_at": row.next_run_at.isoformat() if row.next_run_at else None,
                "enabled": row.enabled == ScheduleEnabled.TRUE,
                "paused": bool(row.paused),
                "last_execution_id": row.last_execution_id,
                "last_execution_state": last_exec_state,
                "last_triggered_at": (
                    row.last_triggered_at.isoformat() if row.last_triggered_at else None
                ),
            }
        )

    return {
        "pipeline_name": pipeline_name,
        "total_executions": total,
        "completed_executions": by_state.get(ExecutionState.COMPLETED, 0),
        "failed_executions": by_state.get(ExecutionState.FAILED, 0),
        "running_executions": by_state.get(ExecutionState.RUNNING, 0),
        "pending_executions": by_state.get(ExecutionState.PENDING, 0),
        "schedules": schedules,
    }


def _locked_schedules(
    db: Session, pipeline_name: str, schedule_name: Optional[str]
) -> List[PipelineSchedule]:
    """The schedules a pause/resume acts on, row-locked until the commit (404 if none).

    The lock is what makes the change safe against the scheduler: its poll takes due
    rows ``FOR UPDATE SKIP LOCKED``, so it either fired a row before this call locked
    it, or skips it now and sees the new ``paused`` on its next poll.
    """
    query = db.query(PipelineSchedule).filter(PipelineSchedule.pipeline_name == pipeline_name)
    if schedule_name is not None:
        query = query.filter(PipelineSchedule.schedule_name == schedule_name)
    rows = query.order_by(PipelineSchedule.schedule_name).with_for_update().all()
    if not rows:
        what = (
            f"'{pipeline_name}'"
            if schedule_name is None
            else f"'{schedule_name}' of '{pipeline_name}'"
        )
        raise HTTPException(status_code=404, detail=f"Schedule {what} not found")
    return rows


def _pause(
    db: Session, pipeline_name: str, schedule_name: Optional[str], reason: Optional[str]
) -> Dict[str, Any]:
    rows = _locked_schedules(db, pipeline_name, schedule_name)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    changed = [row for row in rows if not row.paused]  # already paused: left as it was
    for row in changed:
        row.paused, row.paused_at, row.paused_reason = True, now, reason
    db.commit()
    # The names logged are the stored row's, not the request's, and the reason (free text
    # from the caller, kept on the row) is not logged: a line break in it would forge a log
    # line.
    for row in changed:
        logger.info(
            "Paused schedule '%s' of '%s': it will not fire until resumed",
            row.schedule_name,
            row.pipeline_name,
            extra={
                "event": "schedule_paused",
                "pipeline_name": row.pipeline_name,
                "schedule_name": row.schedule_name,
                "has_reason": reason is not None,
            },
        )
    return _changed_response(pipeline_name, rows, changed)


def _resume(db: Session, pipeline_name: str, schedule_name: Optional[str]) -> Dict[str, Any]:
    rows = _locked_schedules(db, pipeline_name, schedule_name)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    changed = [row for row in rows if row.paused]
    for row in changed:
        row.paused, row.paused_at, row.paused_reason = False, None, None
        # From now, not the old next_run_at: one paused past its time would fire at once.
        row.next_run_at = next_run_after(row.cron_expression, now)
    db.commit()
    for row in changed:
        logger.info(
            "Resumed schedule '%s' of '%s': next run at %s",
            row.schedule_name,
            row.pipeline_name,
            row.next_run_at.isoformat(),
            extra={
                "event": "schedule_resumed",
                "pipeline_name": row.pipeline_name,
                "schedule_name": row.schedule_name,
            },
        )
    return _changed_response(pipeline_name, rows, changed)


def _changed_response(
    pipeline_name: str, rows: List[PipelineSchedule], changed: List[PipelineSchedule]
) -> Dict[str, Any]:
    return {
        "pipeline_name": pipeline_name,
        "changed": [row.schedule_name for row in changed],
        "schedules": [public_row(row) for row in rows],
    }


@router.post(
    "/schedules/{pipeline_name}/pause",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
def pause_pipeline_schedules(
    pipeline_name: str,
    request: Optional[PauseScheduleRequest] = Body(default=None),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Pause every schedule of a pipeline: no cron run starts until it is resumed.

    A manual ``/run`` still works. Pausing a schedule that is already paused changes
    nothing (``changed`` lists the ones this call paused). The pause survives restarts.
    """
    return _pause(db, pipeline_name, None, request.reason if request else None)


@router.post(
    "/schedules/{pipeline_name}/resume",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
def resume_pipeline_schedules(pipeline_name: str, db: Session = Depends(get_db)) -> Dict[str, Any]:
    """Resume every schedule of a pipeline; each next fires at its next cron time from now."""
    return _resume(db, pipeline_name, None)


@router.post(
    "/schedules/{pipeline_name}/{schedule_name:path}/pause",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
def pause_schedule(
    pipeline_name: str,
    schedule_name: str,
    request: Optional[PauseScheduleRequest] = Body(default=None),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Pause one named schedule of a pipeline (see ``POST /schedules/{pipeline}/pause``)."""
    return _pause(db, pipeline_name, schedule_name, request.reason if request else None)


@router.post(
    "/schedules/{pipeline_name}/{schedule_name:path}/resume",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
def resume_schedule(
    pipeline_name: str, schedule_name: str, db: Session = Depends(get_db)
) -> Dict[str, Any]:
    """Resume one named schedule; it next fires at its next cron time from now."""
    return _resume(db, pipeline_name, schedule_name)


@router.get("/archive/jobs", response_model=ArchiveList, response_model_exclude_unset=True)
def list_archived_jobs(
    pipeline_name: Optional[str] = None,
    limit: int = Query(100, ge=1),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """List permanently failed DLQ jobs from the archive (exceeded max_retries)."""
    limit = min(limit, 500)
    query = db.query(DLQJobArchive)
    if pipeline_name:
        query = query.filter(DLQJobArchive.pipeline_name == pipeline_name)
    total = query.count()
    jobs = query.order_by(DLQJobArchive.archived_at.desc()).offset(offset).limit(limit).all()
    return {
        "jobs": [public_row(j) for j in jobs],
        "total": total,
        "limit": limit,
        "offset": offset,
    }


@router.get("/archive/jobs/{job_id}", response_model=ArchivedRun, response_model_exclude_unset=True)
def get_archived_job(job_id: int, db: Session = Depends(get_db)) -> Dict[str, Any]:
    """Get a single archived (permanently failed) DLQ job by ID."""
    job = db.query(DLQJobArchive).filter(DLQJobArchive.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail=f"Archived job {job_id} not found")
    return public_row(job)
