"""Statistics API routes for ReflowManager."""

from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session
from sqlalchemy import func, case, desc

from reflowfy.contracts import ErrorReport, JobsTimeline, Overview
from reflowfy.reflow_manager.database import DBRoute, get_db
from reflowfy.reflow_manager.execution import live_job_counts
from reflowfy.store.models import Execution, Job, DLQJob, DLQJobArchive
from reflowfy.store.states import DLQStatus, ExecutionState, JobState
from reflowfy.core.secrets import mask_error_text
from reflowfy.reflow_manager.job_history import (
    error_groups,
    failures_over_time,
    hourly,
    naive_utc,
    steps_of,
    timeline,
)
from reflowfy.store.db_clock import database_now

router = APIRouter(prefix="/stats", tags=["Stats"], route_class=DBRoute)


# ===== 1. Global Overview =====


@router.get("/overview", response_model=Overview, response_model_exclude_unset=True)
def get_overview_stats(
    since: Optional[datetime] = Query(
        None,
        description="Also return `since` and `hourly`: the jobs finished in each hour from "
        "this time (UTC) to now, by outcome, with the records they fetched and sent",
    ),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """
    Global dashboard statistics across all pipelines.

    Returns total executions, jobs by state, success rate, and DLQ summary; with
    ``since``, also hourly job and record counts from then on.
    """
    # Execution counts by state
    exec_rows = (
        db.query(
            Execution.state,
            func.count(Execution.execution_id),
        )
        .group_by(Execution.state)
        .all()
    )

    executions_by_state: Dict[str, Any] = {}
    total_executions = 0
    for state, count in exec_rows:
        executions_by_state[state] = count
        total_executions += count

    # Job counts by state
    job_rows = (
        db.query(
            Job.state,
            func.count(Job.job_id),
        )
        .group_by(Job.state)
        .all()
    )

    jobs_by_state: Dict[str, Any] = {}
    total_jobs = 0
    for state, count in job_rows:
        jobs_by_state[state] = count
        total_jobs += count

    # Success rate
    completed_jobs = jobs_by_state.get(JobState.COMPLETED, 0)
    failed_jobs = jobs_by_state.get(JobState.FAILED, 0)
    finished = completed_jobs + failed_jobs
    success_rate = round((completed_jobs / finished) * 100, 2) if finished > 0 else 100.0

    # DLQ summary
    dlq_rows = (
        db.query(
            DLQJob.status,
            func.count(DLQJob.id),
        )
        .group_by(DLQJob.status)
        .all()
    )

    dlq_by_status: Dict[str, Any] = {}
    for dlq_status, count in dlq_rows:
        dlq_by_status[dlq_status] = count

    overview: Dict[str, Any] = {
        "total_executions": total_executions,
        "executions_by_state": executions_by_state,
        "total_jobs": total_jobs,
        "jobs_by_state": jobs_by_state,
        "success_rate": success_rate,
        "dlq": dlq_by_status,
    }
    if since is not None:
        start = _since(since, db)
        overview["since"] = start.isoformat()
        overview["hourly"] = hourly(db, start)
    return overview


def _since(moment: datetime, db: Session) -> datetime:
    """A ``since`` at most 31 days back: the hourly buckets and the error groups read the
    jobs table, which is not a history store. Back from the database's now, the clock the
    buckets are cut on, not this process's."""
    start = naive_utc(moment)
    if start < database_now(db) - timedelta(days=MAX_SINCE_DAYS):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"since is at most {MAX_SINCE_DAYS} days back",
        )
    return start


#: How far back ``since`` may reach.
MAX_SINCE_DAYS = 31

#: The most buckets one ``/stats/timeline`` answer holds.
MAX_BUCKETS = 500


def _range(since: datetime, until: Optional[datetime], db: Session) -> Tuple[datetime, datetime]:
    """``[since, until)``, ending now at the latest; a 422 when it is empty."""
    start, end = _since(since, db), database_now(db)
    if until is not None:
        end = min(naive_utc(until), end)
    if start >= end:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="since must be before until and now",
        )
    return start, end


@router.get("/timeline", response_model=JobsTimeline, response_model_exclude_unset=True)
def get_timeline(
    since: datetime = Query(description="Finished at or after (UTC), at most 31 days back"),
    until: Optional[datetime] = Query(None, description="Finished before (UTC); default: now"),
    step: int = Query(3600, ge=1, le=86400, description="Seconds per bucket; at most 500 buckets"),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """The jobs that finished in a range, by outcome, with the records they sent: in all,
    per step, per pipeline, and in the range as long just before it."""
    start, end = _range(since, until, db)
    if len(steps_of(start, end, step)) > MAX_BUCKETS:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"at most {MAX_BUCKETS} buckets: a longer step, or a shorter range",
        )
    return {
        "since": start.isoformat(),
        "until": end.isoformat(),
        "step_seconds": step,
        **timeline(db, start, end, step),
    }


# ===== 2. Per-Pipeline Breakdown =====


@router.get("/pipelines")
def get_pipeline_stats(db: Session = Depends(get_db)) -> Dict[str, Any]:
    """
    Statistics grouped by pipeline name.

    Returns execution counts, job totals, and success rate per pipeline.
    """
    # Execution counts per pipeline
    exec_rows = (
        db.query(
            Execution.pipeline_name,
            Execution.state,
            func.count(Execution.execution_id),
            func.max(Execution.created_at).label("last_execution_at"),
        )
        .group_by(
            Execution.pipeline_name,
            Execution.state,
        )
        .all()
    )

    # Build per-pipeline map
    pipelines: Dict[str, Any] = {}
    for pipeline_name, state, count, last_at in exec_rows:
        if pipeline_name not in pipelines:
            pipelines[pipeline_name] = {
                "pipeline_name": pipeline_name,
                "total_executions": 0,
                "last_execution_at": None,
                "executions_by_state": {},
            }
        p = pipelines[pipeline_name]
        p["total_executions"] += count
        p["executions_by_state"][state] = count
        if last_at and (p["last_execution_at"] is None or last_at > p["last_execution_at"]):
            p["last_execution_at"] = last_at

    # Job counts per pipeline (via join)
    job_rows = (
        db.query(
            Execution.pipeline_name,
            func.count(Job.job_id).label("total_jobs"),
            func.sum(case((Job.state == JobState.COMPLETED, 1), else_=0)).label("jobs_completed"),
            func.sum(case((Job.state == JobState.FAILED, 1), else_=0)).label("jobs_failed"),
        )
        .join(
            Job,
            Job.execution_id == Execution.execution_id,
        )
        .group_by(Execution.pipeline_name)
        .all()
    )

    for pipeline_name, total_jobs, completed, failed in job_rows:
        p = pipelines.get(pipeline_name)
        if p:
            completed_int = int(completed or 0)
            failed_int = int(failed or 0)
            finished = completed_int + failed_int
            p["total_jobs"] = total_jobs
            p["jobs_completed"] = completed_int
            p["jobs_failed"] = failed_int
            p["success_rate"] = (
                round((completed_int / finished) * 100, 2) if finished > 0 else 100.0
            )

    # Ensure all pipelines have job fields
    for p in pipelines.values():
        p.setdefault("total_jobs", 0)
        p.setdefault("jobs_completed", 0)
        p.setdefault("jobs_failed", 0)
        p.setdefault("success_rate", 100.0)
        if p["last_execution_at"]:
            p["last_execution_at"] = p["last_execution_at"].isoformat()

    return {"pipelines": list(pipelines.values())}


# ===== 3. Single Pipeline Detail =====


@router.get("/pipelines/{pipeline_name}")
def get_pipeline_detail(
    pipeline_name: str,
    limit: int = Query(10, ge=1),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """
    Detailed statistics for a single pipeline, including recent executions.

    A plain ``def``, run in the threadpool: a pipeline with no executions is described
    with ``to_dict()``, which calls the pipeline's own hooks (once) and may block.

    Args:
        pipeline_name: Name of the pipeline
        limit: Number of recent executions to return (default 10)
    """
    # Check pipeline exists in execution history
    exec_count = (
        db.query(func.count(Execution.execution_id))
        .filter(
            Execution.pipeline_name == pipeline_name,
        )
        .scalar()
    )

    if exec_count == 0:
        # No executions yet — try the pipeline registry for static metadata
        from reflowfy.core.registry import pipeline_registry

        pipeline_obj = pipeline_registry.get(pipeline_name)
        if not pipeline_obj:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Pipeline '{pipeline_name}' not found in registry or execution history",
            )
        pipeline_meta = pipeline_obj.to_dict()
        return {
            "pipeline_name": pipeline_name,
            "total_executions": 0,
            "executions_by_state": {},
            "total_jobs": 0,
            "jobs_completed": 0,
            "jobs_failed": 0,
            "success_rate": 100.0,
            "recent_executions": [],
            **{k: v for k, v in pipeline_meta.items() if k != "name"},
        }

    # Execution counts by state
    exec_rows = (
        db.query(
            Execution.state,
            func.count(Execution.execution_id),
        )
        .filter(
            Execution.pipeline_name == pipeline_name,
        )
        .group_by(Execution.state)
        .all()
    )

    executions_by_state: Dict[str, Any] = {}
    total_executions = 0
    for state, count in exec_rows:
        executions_by_state[state] = count
        total_executions += count

    # Job counts
    job_row = (
        db.query(
            func.count(Job.job_id).label("total_jobs"),
            func.sum(case((Job.state == JobState.COMPLETED, 1), else_=0)).label("jobs_completed"),
            func.sum(case((Job.state == JobState.FAILED, 1), else_=0)).label("jobs_failed"),
        )
        .join(
            Execution,
            Execution.execution_id == Job.execution_id,
        )
        .filter(
            Execution.pipeline_name == pipeline_name,
        )
        .first()
    )

    total_jobs = job_row.total_jobs if job_row else 0
    jobs_completed = int(job_row.jobs_completed or 0) if job_row else 0
    jobs_failed = int(job_row.jobs_failed or 0) if job_row else 0
    finished = jobs_completed + jobs_failed
    success_rate = round((jobs_completed / finished) * 100, 2) if finished > 0 else 100.0

    # Recent executions
    recent = (
        db.query(Execution)
        .filter(
            Execution.pipeline_name == pipeline_name,
        )
        .order_by(desc(Execution.created_at))
        .limit(limit)
        .all()
    )

    rows: List[Dict[str, Any]] = [
        {
            "execution_id": ex.execution_id,
            "state": ex.state,
            "total_jobs": ex.total_jobs,
            "created_at": ex.created_at.isoformat() if ex.created_at else None,
            "completed_at": ex.completed_at.isoformat() if ex.completed_at else None,
            "error_message": mask_error_text(ex.error_message),
        }
        for ex in recent
    ]
    live = live_job_counts(db, [row["execution_id"] for row in rows])
    recent_executions: List[Dict[str, Any]] = [{**row, **live[row["execution_id"]]} for row in rows]

    return {
        "pipeline_name": pipeline_name,
        "total_executions": total_executions,
        "executions_by_state": executions_by_state,
        "total_jobs": total_jobs,
        "jobs_completed": jobs_completed,
        "jobs_failed": jobs_failed,
        "success_rate": success_rate,
        "recent_executions": recent_executions,
    }


# ===== 4. Failure Summary =====


@router.get("/failures")
def get_failure_stats(
    pipeline_name: Optional[str] = None,
    limit: int = Query(20, ge=1),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """
    Recent failures across all (or a specific) pipeline.

    Args:
        pipeline_name: Optional filter by pipeline
        limit: Number of failed executions to return (default 20)
    """
    query = db.query(Execution).filter(Execution.state == ExecutionState.FAILED)
    if pipeline_name:
        query = query.filter(Execution.pipeline_name == pipeline_name)

    total_failed_executions = query.count()

    failed_execs = query.order_by(desc(Execution.completed_at)).limit(limit).all()

    failed_executions: List[Dict[str, Any]] = []
    for ex in failed_execs:
        failed_executions.append(
            {
                "execution_id": ex.execution_id,
                "pipeline_name": ex.pipeline_name,
                "error_message": mask_error_text(ex.error_message),
                "total_jobs": ex.total_jobs,
                "jobs_failed": ex.jobs_failed,
                "created_at": ex.created_at.isoformat() if ex.created_at else None,
                "completed_at": ex.completed_at.isoformat() if ex.completed_at else None,
            }
        )

    # Total failed jobs across all (or filtered) executions
    jobs_query = db.query(func.count(Job.job_id)).filter(Job.state == JobState.FAILED)
    if pipeline_name:
        jobs_query = jobs_query.join(
            Execution,
            Execution.execution_id == Job.execution_id,
        ).filter(Execution.pipeline_name == pipeline_name)

    total_failed_jobs = jobs_query.scalar() or 0

    return {
        "failed_executions": failed_executions,
        "total_failed_executions": total_failed_executions,
        "total_failed_jobs": total_failed_jobs,
    }


# The most equal parts `/errors` cuts its range into.
MAX_PARTS = 100


@router.get("/errors", response_model=ErrorReport, response_model_exclude_unset=True)
def get_error_groups(
    since: Optional[datetime] = Query(None, description="Failed at or after (UTC)"),
    until: Optional[datetime] = Query(None, description="Failed before (UTC)"),
    parts: Optional[int] = Query(
        None,
        ge=1,
        le=MAX_PARTS,
        description="Also return `over_time`: each group's failed jobs in this many equal "
        "parts of the range (needs `since`; `until` defaults to now)",
    ),
    pipeline: Optional[str] = None,
    error_type: Optional[str] = None,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Failed jobs across executions, grouped by error type, the largest group first:
    count, the pipelines, the first and last failure and one job with its message."""
    start = _since(since, db) if since is not None else None
    end = naive_utc(until) if until is not None else None
    if parts is not None:
        if since is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="parts needs since"
            )
        start, end = _range(since, until, db)
    only: Dict[str, Optional[str]] = {"pipeline": pipeline, "error_type": error_type}
    groups = error_groups(db, **only, since=start, until=end)
    if parts is not None and start is not None and end is not None:
        over_time = failures_over_time(db, start, end, parts, **only)
        for group in groups:
            # A job that failed between the two reads: its type may be in one only.
            counts = over_time.get(group["error_type"], {})
            group["over_time"] = [counts.get(part, 0) for part in range(MAX_PARTS)][:parts]
    return {
        "since": start.isoformat() if start else None,
        "until": end.isoformat() if end else None,
        "total_failed_jobs": sum(g["count"] for g in groups),
        "groups": groups,
    }


# ===== 5. DLQ Statistics =====


@router.get("/dlq")
def get_dlq_stats(
    pipeline_name: Optional[str] = None,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """
    DLQ statistics with per-pipeline breakdown.

    Args:
        pipeline_name: Optional filter to a single pipeline
    """
    # Global DLQ counts by status
    dlq_query = db.query(
        DLQJob.status,
        func.count(DLQJob.id),
    )
    if pipeline_name:
        dlq_query = dlq_query.filter(DLQJob.pipeline_name == pipeline_name)

    dlq_rows = dlq_query.group_by(DLQJob.status).all()

    jobs_by_status: Dict[str, Any] = {}
    total_dlq_jobs = 0
    for dlq_status, count in dlq_rows:
        jobs_by_status[dlq_status] = count
        total_dlq_jobs += count

    # Archived count
    archive_query = db.query(func.count(DLQJobArchive.id))
    if pipeline_name:
        archive_query = archive_query.filter(DLQJobArchive.pipeline_name == pipeline_name)
    total_archived = archive_query.scalar() or 0

    # Per-pipeline breakdown
    pipeline_query = db.query(
        DLQJob.pipeline_name,
        DLQJob.status,
        func.count(DLQJob.id).label("count"),
        func.avg(DLQJob.retry_count).label("avg_retry_count"),
        func.min(case((DLQJob.status == DLQStatus.PENDING, DLQJob.created_at), else_=None)).label(
            "oldest_pending_at"
        ),
    )
    if pipeline_name:
        pipeline_query = pipeline_query.filter(DLQJob.pipeline_name == pipeline_name)

    pipeline_rows = pipeline_query.group_by(
        DLQJob.pipeline_name,
        DLQJob.status,
    ).all()

    # Build per-pipeline map
    pipeline_map: Dict[str, Any] = {}
    # avg_retry_count is per (pipeline, status) row; weight it by the row's count so
    # the pipeline's figure covers all of its jobs, not whichever status came last.
    retry_totals: Dict[str, List[float]] = {}  # pipeline -> [sum of retries, job count]
    for pname, dlq_status, count, avg_retry, oldest in pipeline_rows:
        if pname not in pipeline_map:
            pipeline_map[pname] = {
                "pipeline_name": pname,
                **{dlq_status: 0 for dlq_status in DLQStatus.ALL},
                "archived": 0,
                "avg_retry_count": 0.0,
                "oldest_pending_at": None,
            }
        p = pipeline_map[pname]
        if dlq_status in p:
            p[dlq_status] = count
        if avg_retry is not None:
            totals = retry_totals.setdefault(pname, [0.0, 0])
            totals[0] += float(avg_retry) * count
            totals[1] += count
            p["avg_retry_count"] = round(totals[0] / totals[1], 1) if totals[1] else 0.0
        if dlq_status == DLQStatus.PENDING and oldest:
            p["oldest_pending_at"] = oldest.isoformat()

    # Add archived counts per pipeline
    archive_pipeline_rows = db.query(
        DLQJobArchive.pipeline_name,
        func.count(DLQJobArchive.id),
    )
    if pipeline_name:
        archive_pipeline_rows = archive_pipeline_rows.filter(
            DLQJobArchive.pipeline_name == pipeline_name,
        )
    archived_by_pipeline = archive_pipeline_rows.group_by(
        DLQJobArchive.pipeline_name,
    ).all()

    for pname, count in archived_by_pipeline:
        if pname in pipeline_map:
            pipeline_map[pname]["archived"] = count
        else:
            pipeline_map[pname] = {
                "pipeline_name": pname,
                **{dlq_status: 0 for dlq_status in DLQStatus.ALL},
                "archived": count,
                "avg_retry_count": 0.0,
                "oldest_pending_at": None,
            }

    return {
        "total_dlq_jobs": total_dlq_jobs,
        "jobs_by_status": jobs_by_status,
        "total_archived": total_archived,
        "pipelines": list(pipeline_map.values()),
    }
