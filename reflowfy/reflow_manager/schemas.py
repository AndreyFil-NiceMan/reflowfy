"""Pydantic schemas for ReflowManager API: the request bodies here, and the answers of
``app.py``'s routes from :mod:`reflowfy.contracts` (which the API declares too)."""

from typing import Annotated, Any, Dict, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from reflowfy.contracts import (
    ExecutionAction,
    ExecutionRow,
    ExecutionStats,
    ExecutionSummary,
    ErrorGroup,
    FailedJob,
    FailedJobPage,
    JobRow,
    PipelineInfo,
    RetryFailedAnswer,
    RunAccepted,
    SystemHealth,
)
from reflowfy.core.run_reason import RunReason

__all__ = [
    "ChangeRateLimitsRequest",
    "ErrorGroup",
    "ExecutionAction",
    "ExecutionRow",
    "ExecutionStats",
    "ExecutionSummary",
    "FailedJob",
    "FailedJobPage",
    "JobRow",
    "PipelineInfo",
    "RetryFailedAnswer",
    "RunAccepted",
    "RunFoundRecordsRequest",
    "RunPipelineRequest",
    "SearchRequest",
    "SystemHealth",
    "UpdateExecutionStateRequest",
]


class UpdateExecutionStateRequest(BaseModel):
    """Request to update execution state."""

    # An unknown field is a 422: a misspelt one used to be dropped silently.
    model_config = ConfigDict(extra="forbid")

    state: str
    error_message: Optional[str] = None


class ChangeRateLimitsRequest(BaseModel):
    """PATCH /executions/{id}/rate-limit: the rates to change. A field left out keeps its
    rate; 0 or null lifts that limit."""

    # A misspelt rate is a 422, not a change that does nothing.
    model_config = ConfigDict(extra="forbid")

    # Jobs per minute the manager dispatches at.
    rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    # Records per minute the run's workers send at, all together.
    record_rate_limit: Optional[float] = Field(None, ge=0, strict=True)


class RunPipelineRequest(BaseModel):
    """Request to run a pipeline."""

    # An unknown field is a 422: a misspelt one used to be dropped silently.
    model_config = ConfigDict(extra="forbid")

    pipeline_name: str
    runtime_params: Optional[Dict[str, Any]] = None
    # Jobs per minute; 0 = unlimited. Checked here: a negative rate used to be accepted
    # (202) and then fail the run in the background.
    rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    # Records sent per minute, every worker together; 0 = no record limit.
    record_rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    # Why the run is started; shown on the execution.
    reason: RunReason = None
    execution_id: Optional[str] = None
    # Defaults to the EXECUTION_MODE env var. Any other string used to run distributed.
    mode: Optional[Literal["local", "distributed"]] = None
    enable_duplicate_records: Optional[bool] = (
        None  # None = pipeline default; True = send every record; False = each record at most once
    )


_Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class ReplacedSearch(BaseModel):
    """A search nobody will run: its point in time is closed."""

    model_config = ConfigDict(extra="forbid")

    source: _Name
    pit_id: _Name


class SearchRequest(BaseModel):
    """What to look for in Elasticsearch (``POST /archaeologist/search``)."""

    model_config = ConfigDict(extra="forbid")

    source: _Name
    index: _Name
    id_field: _Name
    # A query, {"term": {...}}, or the body it is pasted in, {"query": {...}}.
    query: Dict[str, Any]
    replaces: Optional[ReplacedSearch] = None


class LoadedSearch(BaseModel):
    """The search to run, as it answered."""

    model_config = ConfigDict(extra="forbid")

    source: _Name
    index: _Name
    id_field: _Name
    query: Dict[str, Any]
    pit_id: _Name
    records: int
    digest: str


class RunFoundRecordsRequest(BaseModel):
    """Run a push pipeline with what a search found (``POST /archaeologist/run``). The rest
    is as in :class:`RunPipelineRequest`, but for ``enable_duplicate_records`` (the pipeline's
    own); ``runtime_params`` without ``records``."""

    model_config = ConfigDict(extra="forbid")

    pipeline_name: str
    found: LoadedSearch
    runtime_params: Optional[Dict[str, Any]] = None
    rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    record_rate_limit: Optional[float] = Field(None, ge=0, strict=True)
    reason: RunReason = None
    mode: Optional[Literal["local", "distributed"]] = None
