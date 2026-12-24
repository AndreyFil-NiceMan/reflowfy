"""Request schemas of the DLQ (Dead Letter Queue) API; its answers are in
``reflowfy.contracts.dlq``."""

from typing import Dict, Any, Optional
from pydantic import BaseModel, ConfigDict, Field

from reflowfy.core.run_reason import RunReason

#: A thousand years, which every date on the way (Python's end in the year 9999) can hold.
MAX_DELAY_MINUTES = 1000 * 365 * 24 * 60


class ScheduleDLQJobRequest(BaseModel):
    """Request to schedule a job in the DLQ."""

    # An unknown field is a 422, not ignored: a DLQ `scheduled_at` used to be
    # dropped and the run went at the default delay.
    model_config = ConfigDict(extra="forbid")

    job_payload: Dict[str, Any]
    pipeline_name: str
    # None: DLQ_DEFAULT_DELAY_MINUTES. A negative one is due at once.
    delay_minutes: Optional[int] = Field(None, ge=-MAX_DELAY_MINUTES, le=MAX_DELAY_MINUTES)
    # What its run starts with, as /run takes them: jobs and records per minute (0 = no
    # limit, None = the pipeline's own), and why.
    rate_limit: Optional[float] = Field(None, ge=0, allow_inf_nan=False, strict=True)
    record_rate_limit: Optional[float] = Field(None, ge=0, allow_inf_nan=False, strict=True)
    reason: RunReason = None
