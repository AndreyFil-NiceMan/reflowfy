"""Request schemas of the DLQ (Dead Letter Queue) API; its answers are in
``reflowfy.contracts.dlq``."""

from typing import Any, Dict, Optional

from pydantic import Field

from reflowfy.contracts.requests import RunOptions

#: A thousand years, which every date on the way (Python's end in the year 9999) can hold.
MAX_DELAY_MINUTES = 1000 * 365 * 24 * 60


class ScheduleDLQJobRequest(RunOptions):
    """Request to schedule a job in the DLQ, with what its run starts with, as ``/run``
    takes it."""

    job_payload: Dict[str, Any]
    pipeline_name: str
    # None: DLQ_DEFAULT_DELAY_MINUTES. A negative one is due at once.
    delay_minutes: Optional[int] = Field(None, ge=-MAX_DELAY_MINUTES, le=MAX_DELAY_MINUTES)
