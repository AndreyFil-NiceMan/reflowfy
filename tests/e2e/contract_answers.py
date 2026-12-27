"""Read every route the web console reads, through the API, and check each answer against
the contract it declares (``reflowfy.contracts``, from which ``ui/src/api/schema.ts`` is
generated). Shared by the local and the distributed e2e suites."""

from typing import Any, Dict, List, Tuple

import httpx
from pydantic import TypeAdapter

from reflowfy.contracts import (
    ApiConfig,
    ArchiveList,
    DLQJobListResponse,
    ErrorGroup,
    ErrorReport,
    ExecutionStats,
    ExecutionSummary,
    FailedJob,
    JobCounts,
    JobRow,
    JobsTimeline,
    Overview,
    PipelineList,
    ScheduleList,
    SystemHealth,
)


def console_reads(execution_id: str, since: str) -> List[Tuple[str, Dict[str, Any], Any]]:
    """(route, query, the model its answer must hold) for each read of the console."""
    run = f"/executions/{execution_id}"
    return [
        ("/config", {}, ApiConfig),
        ("/pipelines", {}, PipelineList),
        ("/schedules", {"upcoming": 3}, ScheduleList),
        ("/executions", {"limit": 50}, List[ExecutionSummary]),
        ("/executions", {"latest": "true"}, List[ExecutionSummary]),
        (f"{run}/stats", {}, ExecutionStats),
        (f"{run}/jobs", {"compact": "true"}, List[JobRow]),
        (f"{run}/jobs/counts", {}, JobCounts),
        (f"{run}/errors", {"group": "error_type"}, List[ErrorGroup]),
        (f"{run}/errors", {}, List[FailedJob]),
        ("/stats/overview", {"since": since}, Overview),
        ("/stats/timeline", {"since": since, "step": 60}, JobsTimeline),
        ("/stats/errors", {"since": since, "parts": 24}, ErrorReport),
        ("/executions", {"limit": 50, "active_since": since}, List[ExecutionSummary]),
        ("/system/health", {}, SystemHealth),
        ("/dlq/jobs", {"limit": 500}, DLQJobListResponse),
        ("/archive/jobs", {}, ArchiveList),
    ]


def check_console_reads(client: httpx.Client, execution_id: str, since: str) -> Dict[str, Any]:
    """Each answer, by route, once it has validated; an off-contract one raises naming it."""
    answers: Dict[str, Any] = {}
    for route, query, model in console_reads(execution_id, since):
        response = client.get(route, params=query)
        assert response.status_code == 200, f"{route}: {response.status_code} {response.text}"
        TypeAdapter(model).validate_python(response.json())
        answers[f"{route}?{sorted(query)}"] = response.json()
    return answers
