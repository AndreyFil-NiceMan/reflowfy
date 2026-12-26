"""What the public API and the manager agree on about a request: the bodies, and their parts,
that more than one route or service reads, and how long the API waits for an answer."""

from typing import Annotated, Optional

from pydantic import BaseModel, ConfigDict, Field

from reflowfy.core.run_reason import RunReason

#: Seconds the public API waits for the manager on the routes it forwards as they are: stats
#: over a large run can take a while.
FORWARD_TIMEOUT_SECONDS = 30.0
#: The same for its execution and schedule routes. A manager route that waits on something of
#: its own must answer within the one it is reached through, or the API reports a failure
#: while the manager goes on.
SHORT_FORWARD_TIMEOUT_SECONDS = 10.0

#: Jobs or records per minute; 0 = no limit. Refused here: a negative or infinite one used to
#: be accepted and then fail the run in the background.
Rate = Annotated[Optional[float], Field(ge=0, allow_inf_nan=False, strict=True)]


class RunOptions(BaseModel):
    """What a run starts with beside its pipeline and parameters, now (``/run``) or later
    (the DLQ)."""

    # An unknown field is a 422: a misspelt one used to be dropped silently.
    model_config = ConfigDict(extra="forbid")

    # Jobs per minute (None: the pipeline's own).
    rate_limit: Rate = None
    # Records sent per minute, every worker together (None: the pipeline's own).
    record_rate_limit: Rate = None
    # Why the run is started; shown on the execution.
    reason: RunReason = None


class ChangeRateLimits(BaseModel):
    """The rates to change; a field left out keeps its rate, 0 or null lifts the limit."""

    # A misspelt rate is a 422, not a change that does nothing.
    model_config = ConfigDict(extra="forbid")

    rate_limit: Rate = Field(None, description="Jobs per minute")
    record_rate_limit: Rate = Field(
        None, description="Records per minute, every worker of the run together"
    )


class PauseScheduleRequest(BaseModel):
    """Optional body of a pause: why, shown on the schedule until it is resumed."""

    model_config = ConfigDict(extra="forbid")

    reason: Optional[str] = Field(default=None, max_length=500)
