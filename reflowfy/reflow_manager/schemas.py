"""Pydantic schemas for ReflowManager API: the request bodies here, and the answers of
``app.py``'s routes from :mod:`reflowfy.contracts` (which the API declares too)."""

from typing import Annotated, Any, Dict, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from reflowfy.contracts import (
    ExecutionAction,
    ExecutionRow,
    ExecutionStats,
    ExecutionSummary,
    ErrorGroup,
    FailedJob,
    FailedJobPage,
    FailedRecord,
    JobRow,
    PipelineInfo,
    RetryFailedAnswer,
    RetryFailedRecordsAnswer,
    RunAccepted,
    SystemHealth,
)
from reflowfy.contracts.requests import RunOptions
from reflowfy.store.models import BUCKET_KEY_LENGTH
from reflowfy.store.token_bucket import record_bucket_key

__all__ = [
    "ErrorGroup",
    "ExecutionAction",
    "ExecutionRow",
    "ExecutionStats",
    "ExecutionSummary",
    "FailedJob",
    "FailedJobPage",
    "FailedRecord",
    "JobRow",
    "PipelineInfo",
    "RetryFailedAnswer",
    "RetryFailedRecordsAnswer",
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


class RunPipelineRequest(RunOptions):
    """Request to run a pipeline."""

    pipeline_name: str
    runtime_params: Optional[Dict[str, Any]] = None
    # Every route of the run has the id in its path, where a "/" (as %2F too) splits it: the
    # run could not be read or cancelled.
    execution_id: Optional[str] = Field(None, pattern=r"^[^/\x00]*$")
    # Defaults to the EXECUTION_MODE env var. Any other string used to run distributed.
    mode: Optional[Literal["local", "distributed"]] = None
    enable_duplicate_records: Optional[bool] = (
        None  # None = pipeline default; True = send every record; False = each record at most once
    )

    @model_validator(mode="after")
    def _fits_its_bucket(self) -> "RunPipelineRequest":
        """The run's rate buckets are named after the pipeline and the id: a name past the
        column was refused at every start of the run, which waited for ever."""
        longest = len(record_bucket_key(self.pipeline_name, self.execution_id or ""))
        if self.execution_id and longest > BUCKET_KEY_LENGTH:
            room = max(BUCKET_KEY_LENGTH - longest + len(self.execution_id), 0)
            raise ValueError(
                f"execution_id is {len(self.execution_id)} characters long; "
                f"at most {room} fit for pipeline '{self.pipeline_name}'"
            )
        return self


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


class RunFoundRecordsRequest(RunOptions):
    """Run a push pipeline with what a search found (``POST /archaeologist/run``). The rest
    is as in :class:`RunPipelineRequest`, but for ``enable_duplicate_records`` (the pipeline's
    own); ``runtime_params`` without ``records``."""

    pipeline_name: str
    found: LoadedSearch
    runtime_params: Optional[Dict[str, Any]] = None
    mode: Optional[Literal["local", "distributed"]] = None
