"""Request schemas of the DLQ (Dead Letter Queue) API; its answers are in
``reflowfy.contracts.dlq``."""

from typing import Dict, Any, Optional
from pydantic import BaseModel, ConfigDict


class ScheduleDLQJobRequest(BaseModel):
    """Request to schedule a job in the DLQ."""

    # An unknown field is a 422, not ignored: a DLQ `scheduled_at` used to be
    # dropped and the run went at the default delay.
    model_config = ConfigDict(extra="forbid")

    job_payload: Dict[str, Any]
    pipeline_name: str
    delay_minutes: Optional[int] = None  # Uses DLQ_DEFAULT_DELAY_MINUTES if not provided
