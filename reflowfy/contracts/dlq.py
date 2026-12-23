"""Scheduled runs (the DLQ) as the manager answers them."""

from datetime import datetime
from typing import List, Optional

from pydantic import ConfigDict, Field

from reflowfy.contracts._base import Answer, Json, one_of
from reflowfy.store.states import DLQStatus


class DLQJobResponse(Answer):
    """A scheduled run (``DLQJob.to_dict``, redacted)."""

    id: int
    job_payload: Json
    pipeline_name: str
    delay_minutes: int
    scheduled_at: datetime
    status: str = one_of(DLQStatus.ALL, "pending, completed or cancelled")
    retry_count: int
    max_retries: int
    # What its run starts with (a limit of None: the pipeline's own; 0: no limit).
    rate_limit: Optional[float] = None
    record_rate_limit: Optional[float] = None
    reason: Optional[str] = None
    error_message: Optional[str] = None
    created_at: datetime
    updated_at: Optional[datetime] = None
    processed_at: Optional[datetime] = None
    execution_id: Optional[str] = None
    # Only in the answer to /dlq/schedule: keys the pipeline does not declare (a typo
    # that the deferred run would ignore), as /run answers them.
    warnings: Optional[List[str]] = None

    model_config = ConfigDict(
        extra="allow", from_attributes=True, json_schema_serialization_defaults_required=True
    )


class DLQJobListResponse(Answer):
    """Response containing a list of DLQ jobs."""

    jobs: List[DLQJobResponse]
    total: int


class DispatchDLQResponse(Answer):
    """Response after dispatching DLQ jobs."""

    # Its routes send every field (no response_model_exclude_unset): the defaults too.
    model_config = ConfigDict(extra="allow", json_schema_serialization_defaults_required=True)

    dispatched_count: int
    execution_id: Optional[str] = None
    execution_ids: List[str] = Field(default_factory=list)
    message: str
