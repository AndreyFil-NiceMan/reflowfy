"""DLQ (Dead Letter Queue) API Routes for ReflowManager."""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.orm import Session

from reflowfy.core.secrets import mask_error_text
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.reflow_manager.database import DBRoute, get_db
from reflowfy.store.models import DLQJob
from reflowfy.store.states import DLQStatus
from reflowfy.contracts.dlq import DLQJobResponse, DLQJobListResponse, DispatchDLQResponse
from reflowfy.reflow_manager.dlq_schemas import ScheduleDLQJobRequest
from reflowfy.reflow_manager.dlq_scheduler import (
    get_dlq_scheduler,
    DLQ_DEFAULT_DELAY_MINUTES,
    DLQ_MAX_RETRIES,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/dlq", tags=["DLQ"], route_class=DBRoute)


@router.post("/schedule", status_code=status.HTTP_201_CREATED, response_model=DLQJobResponse)
def schedule_dlq_job(
    request: ScheduleDLQJobRequest,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """
    Schedule a job for DLQ processing.

    The job will be processed after the specified delay (or default delay).
    """
    from reflowfy.reflow_manager.start import (
        InvalidParametersError,
        PipelineNotFoundError,
        check_runnable,
    )

    # Reject now, as /run does, rather than failing every retry when the job comes due:
    # an unknown pipeline (404) and params it would refuse (422; they were accepted here
    # and failed only at dispatch, retried until archived).
    try:
        pipeline = check_runnable(request.pipeline_name, request.job_payload)
    except (PipelineNotFoundError, InvalidParametersError) as exc:
        not_found = isinstance(exc, PipelineNotFoundError)
        logger.warning(
            "DLQ schedule rejected for pipeline '%s': %s",
            request.pipeline_name,
            "not registered" if not_found else "invalid parameters",
            extra={
                "event": "dlq_schedule_rejected",
                "pipeline_name": request.pipeline_name,
                "reason": "pipeline_not_found" if not_found else "invalid_parameters",
            },
        )
        raise HTTPException(
            status_code=(
                status.HTTP_404_NOT_FOUND
                if not_found
                else status.HTTP_422_UNPROCESSABLE_ENTITY  # Unprocessable Content
            ),
            detail=str(exc),
        ) from None

    delay_minutes = (
        request.delay_minutes if request.delay_minutes is not None else DLQ_DEFAULT_DELAY_MINUTES
    )
    scheduled_at = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(
        minutes=delay_minutes
    )

    dlq_job = DLQJob(
        job_payload=request.job_payload,
        pipeline_name=request.pipeline_name,
        delay_minutes=delay_minutes,
        scheduled_at=scheduled_at,
        status=DLQStatus.PENDING,
        retry_count=0,
        max_retries=DLQ_MAX_RETRIES,
        rate_limit=request.rate_limit,
        record_rate_limit=request.record_rate_limit,
        reason=request.reason,
    )

    db.add(dlq_job)
    db.commit()
    db.refresh(dlq_job)

    # The payload is the pipeline's runtime params: log how many, never the values.
    logger.info(
        "DLQ job scheduled (due in %d min)",
        delay_minutes,
        extra={
            "event": "dlq_scheduled",
            "dlq_job_id": dlq_job.id,
            "pipeline_name": request.pipeline_name,
            "delay_minutes": delay_minutes,
            "param_count": len(request.job_payload or {}),
            "rate_limit": request.rate_limit,
            "record_rate_limit": request.record_rate_limit,
            "has_reason": request.reason is not None,
        },
    )
    answer = public_row(dlq_job)
    # The run comes later, so a typo it would ignore is said now or never (/run warns too).
    undeclared = pipeline.undeclared_params(request.job_payload or {})
    if undeclared:
        logger.warning(
            "DLQ job %s: job_payload parameter(s) %s; the run will ignore them",
            dlq_job.id,
            undeclared,
            extra={
                "event": "dlq_undeclared_params",
                "dlq_job_id": dlq_job.id,
                "pipeline_name": request.pipeline_name,
            },
        )
        answer["warnings"] = [f"parameters ignored, {undeclared}"]
    return answer


@router.get("/jobs", response_model=DLQJobListResponse)
def list_dlq_jobs(
    pipeline_name: Optional[str] = None,
    status_filter: Optional[str] = None,
    limit: int = Query(100, ge=1),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """List DLQ jobs with optional filters."""
    query = db.query(DLQJob)

    if pipeline_name:
        query = query.filter(DLQJob.pipeline_name == pipeline_name)
    if status_filter:
        query = query.filter(DLQJob.status == status_filter)

    total = query.count()
    jobs = query.order_by(DLQJob.created_at.desc()).offset(offset).limit(limit).all()

    return {
        "jobs": [public_row(job) for job in jobs],
        "total": total,
    }


@router.get("/jobs/{job_id}", response_model=DLQJobResponse)
def get_dlq_job(
    job_id: int,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Get a specific DLQ job by ID."""
    job = db.query(DLQJob).filter(DLQJob.id == job_id).first()

    if not job:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DLQ job {job_id} not found",
        )

    return public_row(job)


# Plain def: the UPDATE can wait on a poll's row lock, which must not block the loop.
@router.delete("/jobs/{job_id}")
def cancel_dlq_job(
    job_id: int,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Cancel a pending DLQ job.

    One conditional ``UPDATE … WHERE status = 'pending'``: a scheduler poll holding the
    row starts its run and commits first, and the cancel then finds it ``completed``
    and answers 400. It used to read, then write: a cancel that read the row during
    the poll overwrote ``completed`` with ``cancelled`` for a run that had started.
    """
    updated = (
        db.query(DLQJob)
        .filter(DLQJob.id == job_id, DLQJob.status == DLQStatus.PENDING)
        .update({DLQJob.status: DLQStatus.CANCELLED}, synchronize_session=False)
    )
    db.commit()
    job = db.query(DLQJob).filter(DLQJob.id == job_id).first()

    if not job:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DLQ job {job_id} not found",
        )

    if not updated:
        logger.warning(
            "DLQ cancel rejected: job is %s",
            job.status,
            extra={
                "event": "dlq_cancel_rejected",
                "dlq_job_id": job_id,
                "pipeline_name": job.pipeline_name,
                "state": job.status,
            },
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Cannot cancel job with status '{job.status}'",
        )

    logger.info(
        "DLQ job cancelled",
        extra={"event": "dlq_cancelled", "dlq_job_id": job_id, "pipeline_name": job.pipeline_name},
    )

    return {"message": f"DLQ job {job_id} cancelled"}


# Plain def, not async: starting a run does blocking database work, so FastAPI runs
# these in its threadpool instead of on the event loop.
@router.post("/jobs/{job_id}/dispatch", response_model=DispatchDLQResponse)
def dispatch_dlq_job(
    job_id: int,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Dispatch a specific DLQ job immediately (bypass scheduler)."""
    scheduler = get_dlq_scheduler()

    if not scheduler:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="DLQ scheduler not initialized",
        )

    logger.info(
        "Manual dispatch of DLQ job requested",
        extra={"event": "dlq_dispatch_requested", "dlq_job_id": job_id, "trigger": "manual"},
    )
    try:
        execution_id = scheduler.process_job_immediately(db, job_id)

        if not execution_id:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"DLQ job {job_id} not found",
            )

        return {
            "dispatched_count": 1,
            "execution_id": execution_id,
            "execution_ids": [execution_id],  # the pipeline route's shape (it answered [])
            "message": f"DLQ job {job_id} dispatched successfully",
        }

    except HTTPException:
        raise  # e.g. the 404 above: not a dispatch failure
    except ValueError as e:
        logger.warning(
            "DLQ dispatch rejected: %s",
            e,
            extra={"event": "dlq_dispatch_rejected", "dlq_job_id": job_id, "trigger": "manual"},
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e),
        )
    except Exception as e:
        message = mask_error_text(str(e))
        logger.error(
            "DLQ dispatch failed: %s",
            message,
            exc_info=True,
            extra={"event": "dlq_dispatch_error", "dlq_job_id": job_id, "trigger": "manual"},
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to dispatch job: {message}",
        )


@router.post("/pipelines/{pipeline_name}/dispatch", response_model=DispatchDLQResponse)
def dispatch_pipeline_dlq_jobs(
    pipeline_name: str,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    """Dispatch all pending DLQ jobs for a pipeline immediately."""
    scheduler = get_dlq_scheduler()

    if not scheduler:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="DLQ scheduler not initialized",
        )

    logger.info(
        "Manual dispatch of the pipeline's DLQ jobs requested",
        extra={
            "event": "dlq_dispatch_requested",
            "pipeline_name": pipeline_name,
            "trigger": "manual",
        },
    )
    try:
        count, execution_ids = scheduler.process_pipeline_immediately(db, pipeline_name)

        if count == 0:
            logger.info(
                "No pending DLQ jobs to dispatch",
                extra={
                    "event": "dlq_dispatch_empty",
                    "pipeline_name": pipeline_name,
                    "trigger": "manual",
                },
            )
            return {
                "dispatched_count": 0,
                "execution_id": None,
                "execution_ids": execution_ids,  # empty
                "message": f"No pending DLQ jobs found for pipeline '{pipeline_name}'",
            }

        return {
            "dispatched_count": count,
            # One execution per distinct params and limits; execution_id is the first.
            "execution_id": execution_ids[0],
            "execution_ids": execution_ids,
            "message": f"Dispatched {count} DLQ job(s) for pipeline '{pipeline_name}'",
        }

    except ValueError as e:  # the pipeline is gone, or refuses the entry's params
        logger.warning(
            "DLQ dispatch rejected: %s",
            e,
            extra={
                "event": "dlq_dispatch_rejected",
                "pipeline_name": pipeline_name,
                "trigger": "manual",
            },
        )
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except Exception as e:
        message = mask_error_text(str(e))
        logger.error(
            "DLQ dispatch failed: %s",
            message,
            exc_info=True,
            extra={
                "event": "dlq_dispatch_error",
                "pipeline_name": pipeline_name,
                "trigger": "manual",
            },
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to dispatch jobs: {message}",
        )
