"""The JSON the services answer with, as pydantic models.

The manager declares them as its routes' ``response_model`` (so FastAPI checks every answer
against them) and the API declares the same models on the routes it serves or forwards, so
the API's OpenAPI document — which the web console's client is generated from
(``ui/src/api/schema.ts``, by ``scripts/gen_console_types.py``) — says what each answer holds. A model names what a client may rely
on; keys it does not name pass through (:class:`~reflowfy.contracts._base.Answer`).

Below ``reflowfy.store`` only for its state names; no service or connector is imported.
"""

from reflowfy.contracts._base import Answer
from reflowfy.contracts.archaeologist import FoundRecords, SearchableSources
from reflowfy.contracts.dlq import DispatchDLQResponse, DLQJobListResponse, DLQJobResponse
from reflowfy.contracts.executions import (
    ExecutionAction,
    ExecutionRow,
    ExecutionStats,
    ExecutionListPage,
    ExecutionSummary,
    RetryFailedAnswer,
    RetryFailedRecordsAnswer,
    RunAccepted,
    RunCounts,
)
from reflowfy.contracts.jobs import (
    ErrorGroup,
    FailedJob,
    FailedJobPage,
    FailedRecord,
    JobCounts,
    JobRow,
)
from reflowfy.contracts.pipelines import (
    ApiConfig,
    PipelineInfo,
    PipelineList,
    PipelineRunResponse,
)
from reflowfy.contracts.schedules import ArchiveList, ScheduleChange, ScheduleList
from reflowfy.contracts.stats import ErrorReport, JobsTimeline, Overview
from reflowfy.contracts.system import SystemHealth

__all__ = [
    "Answer",
    "ApiConfig",
    "ArchiveList",
    "DLQJobListResponse",
    "DLQJobResponse",
    "DispatchDLQResponse",
    "ErrorGroup",
    "ErrorReport",
    "ExecutionAction",
    "ExecutionRow",
    "ExecutionStats",
    "ExecutionListPage",
    "ExecutionSummary",
    "FailedJob",
    "FailedJobPage",
    "FailedRecord",
    "FoundRecords",
    "JobCounts",
    "JobRow",
    "JobsTimeline",
    "Overview",
    "PipelineInfo",
    "PipelineList",
    "PipelineRunResponse",
    "RetryFailedAnswer",
    "RetryFailedRecordsAnswer",
    "RunAccepted",
    "RunCounts",
    "ScheduleChange",
    "ScheduleList",
    "SearchableSources",
    "SystemHealth",
]
