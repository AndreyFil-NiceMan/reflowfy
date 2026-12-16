"""Pydantic schemas for ReflowManager API."""

from typing import Dict, Any, Literal, Optional

from pydantic import BaseModel, Field


class UpdateExecutionStateRequest(BaseModel):
    """Request to update execution state."""

    state: str
    error_message: Optional[str] = None


class ChangeRateLimitsRequest(BaseModel):
    """PATCH /executions/{id}/rate-limit: the rates to change. A field left out keeps its
    rate; 0 or null lifts that limit."""

    # Jobs per minute the manager dispatches at.
    rate_limit: Optional[float] = Field(None, ge=0)
    # Records per minute the run's workers send at, all together.
    record_rate_limit: Optional[float] = Field(None, ge=0)


class RunPipelineRequest(BaseModel):
    """Request to run a pipeline."""

    pipeline_name: str
    runtime_params: Optional[Dict[str, Any]] = None
    # Jobs per minute; 0 = unlimited. Checked here: a negative rate used to be accepted
    # (202) and then fail the run in the background.
    rate_limit: Optional[float] = Field(None, ge=0)
    # Records sent per minute, every worker together; 0 = no record limit.
    record_rate_limit: Optional[float] = Field(None, ge=0)
    execution_id: Optional[str] = None
    # Defaults to the EXECUTION_MODE env var. Any other string used to run distributed.
    mode: Optional[Literal["local", "distributed"]] = None
    enable_duplicate_records: Optional[bool] = (
        None  # None = pipeline default; True = send every record; False = each record at most once
    )
