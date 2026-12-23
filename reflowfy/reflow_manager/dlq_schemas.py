"""Request schemas of the DLQ (Dead Letter Queue) API; its answers are in
``reflowfy.contracts.dlq``."""

from typing import Dict, Any, Optional
from pydantic import BaseModel, ConfigDict, Field

from reflowfy.core.run_reason import RunReason


class ScheduleDLQJobRequest(BaseModel):
    """Request to schedule a job in the DLQ."""

    # An unknown field is a 422, not ignored: a DLQ `scheduled_at` used to be
    # dropped and the run went at the default delay.
    model_config = ConfigDict(extra="forbid")

    job_payload: Dict[str, Any]
    pipeline_name: str
    delay_minutes: Optional[int] = None  # Uses DLQ_DEFAULT_DELAY_MINUTES if not provided
    # What its run starts with, as /run takes them: jobs and records per minute (0 = no
    # limit, None = the pipeline's own), and why.
    rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    record_rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    reason: RunReason = None
