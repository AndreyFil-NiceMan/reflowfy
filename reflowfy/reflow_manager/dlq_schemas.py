"""Pydantic schemas for DLQ (Dead Letter Queue) API."""

from datetime import datetime
from typing import Dict, Any, List, Optional
from pydantic import BaseModel, ConfigDict, Field


class ScheduleDLQJobRequest(BaseModel):
    """Request to schedule a job in the DLQ."""

    # An unknown field is a 422, not ignored: a DLQ `scheduled_at` used to be
    # dropped and the run went at the default delay.
    model_config = ConfigDict(extra="forbid")

    job_payload: Dict[str, Any]
    pipeline_name: str
    delay_minutes: Optional[int] = None  # Uses DLQ_DEFAULT_DELAY_MINUTES if not provided


class DLQJobResponse(BaseModel):
    """Response containing DLQ job details."""

    id: int
    job_payload: Dict[str, Any]
    pipeline_name: str
    delay_minutes: int
    scheduled_at: datetime
    status: str
    retry_count: int
    max_retries: int
    error_message: Optional[str] = None
    created_at: datetime
    updated_at: Optional[datetime] = None
    processed_at: Optional[datetime] = None
    execution_id: Optional[str] = None
    # Only in the answer to /dlq/schedule: keys the pipeline does not declare (a typo
    # that the deferred run would ignore), as /run answers them.
    warnings: Optional[List[str]] = None

    model_config = ConfigDict(from_attributes=True)


class DLQJobListResponse(BaseModel):
    """Response containing a list of DLQ jobs."""

    jobs: List[DLQJobResponse]
    total: int


class DispatchDLQResponse(BaseModel):
    """Response after dispatching DLQ jobs."""

    dispatched_count: int
    execution_id: Optional[str] = None
    execution_ids: List[str] = Field(default_factory=list)
    message: str
