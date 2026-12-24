"""Manager routes the public API forwards, so a browser (the UI) needs only the API.

The manager owns executions, jobs, stats and the DLQ; the API is the one service exposed
outside the cluster. Each route here is forwarded as it is — method, path, query string and
body — with the API token. Only the routes listed in :data:`FORWARDED` are: never a
catch-all, so a manager route added later is not exposed until it is listed here.

A 400, 404, 409 or 422 from the manager is passed on (they say what the caller did
wrong), and a 503 (a store behind the manager not answering); any other error, or no
answer, is a 502.
"""

import os
from typing import Any, Awaitable, Callable, Dict, List, Tuple
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from reflowfy.contracts import (
    ArchiveList,
    DispatchDLQResponse,
    DLQJobListResponse,
    DLQJobResponse,
    ErrorReport,
    ExecutionAction,
    ExecutionRow,
    ExecutionStats,
    FoundRecords,
    JobRow,
    JobsTimeline,
    Overview,
    RunAccepted,
    SearchableSources,
    SystemHealth,
)
from reflowfy.contracts.analytics import (
    AnalyticsOverview,
    AnalyticsStatus,
    ErrorsHistory,
    HistoryExecutionDetail,
    HistoryExecutionPage,
    HistoryJobDetail,
    HistoryJobPage,
    JobTrace,
    Lineage,
    PipelineErrors,
    PipelineHistoryList,
    PipelineSkipReasons,
    PipelineSteps,
    SystemUsage,
    TimeSeries,
)
from reflowfy.contracts.schedules import ArchivedRun
from reflowfy.core.api_auth import auth_headers
from reflowfy.observability.logging import get_logger

logger = get_logger("api.manager_proxy")

router = APIRouter()

#: (method, path template, answer model) of every manager route the API forwards. The
#: model is the manager route's own ``response_model`` (``Dict[str, Any]`` where it names
#: none): the manager checks its answers against it, the API only documents it, so the
#: API's OpenAPI document (the console's generated client) says what is forwarded.
FORWARDED: Tuple[Tuple[str, str, Any], ...] = (
    # Executions
    ("GET", "/executions/{execution_id}/stats", ExecutionStats),
    ("GET", "/executions/{execution_id}/jobs", List[JobRow]),
    ("GET", "/executions/{execution_id}/jobs/{job_id}", JobRow),
    ("POST", "/executions/{execution_id}/cancel", ExecutionAction),
    ("POST", "/executions/{execution_id}/pause", ExecutionAction),
    ("POST", "/executions/{execution_id}/resume", ExecutionAction),
    ("PATCH", "/executions/{execution_id}/state", ExecutionRow),
    # Stats
    ("GET", "/stats/overview", Overview),
    ("GET", "/stats/timeline", JobsTimeline),
    ("GET", "/stats/pipelines", Dict[str, Any]),
    ("GET", "/stats/pipelines/{pipeline_name}", Dict[str, Any]),
    ("GET", "/stats/failures", Dict[str, Any]),
    ("GET", "/stats/errors", ErrorReport),
    ("GET", "/stats/dlq", Dict[str, Any]),
    ("GET", "/schedules/{pipeline_name}/stats", Dict[str, Any]),
    # Scheduled runs (the DLQ) and their archive
    ("GET", "/dlq/jobs", DLQJobListResponse),
    ("GET", "/dlq/jobs/{job_id}", DLQJobResponse),
    ("DELETE", "/dlq/jobs/{job_id}", Dict[str, Any]),
    ("POST", "/dlq/jobs/{job_id}/dispatch", DispatchDLQResponse),
    ("POST", "/dlq/pipelines/{pipeline_name}/dispatch", DispatchDLQResponse),
    ("POST", "/dlq/schedule", DLQJobResponse),
    ("GET", "/archive/jobs", ArchiveList),
    ("GET", "/archive/jobs/{job_id}", ArchivedRun),
    # Archaeologist: a push pipeline's records, found in Elasticsearch
    ("GET", "/archaeologist/sources", SearchableSources),
    ("POST", "/archaeologist/search", FoundRecords),
    ("POST", "/archaeologist/run", RunAccepted),
    # The platform's health, part by part (manager, Postgres, Kafka, workers)
    ("GET", "/system/health", SystemHealth),
    # Run history from ClickHouse (404 while analytics is off, 503 while it does not answer)
    ("GET", "/analytics/status", AnalyticsStatus),
    ("GET", "/analytics/overview", AnalyticsOverview),
    ("GET", "/analytics/errors", ErrorsHistory),
    ("GET", "/analytics/pipelines", PipelineHistoryList),
    ("GET", "/analytics/pipelines/{pipeline_name}/timeseries", TimeSeries),
    ("GET", "/analytics/pipelines/{pipeline_name}/errors", PipelineErrors),
    ("GET", "/analytics/pipelines/{pipeline_name}/steps", PipelineSteps),
    ("GET", "/analytics/pipelines/{pipeline_name}/skip-reasons", PipelineSkipReasons),
    ("GET", "/analytics/executions", HistoryExecutionPage),
    ("GET", "/analytics/executions/{execution_id}", HistoryExecutionDetail),
    ("GET", "/analytics/executions/{execution_id}/jobs", HistoryJobPage),
    ("GET", "/analytics/executions/{execution_id}/lineage", Lineage),
    ("GET", "/analytics/jobs/{job_id}", HistoryJobDetail),
    ("GET", "/analytics/jobs/{job_id}/trace", JobTrace),
    ("GET", "/analytics/system", SystemUsage),
)

#: Manager answers passed on as they are; any other error becomes a 502. A 503 is the
#: manager up and a store behind it not answering (the history's ClickHouse).
PASSED_ON = frozenset({400, 404, 409, 422, 503})

#: Seconds to wait for the manager: stats over a large run can take a while.
MANAGER_TIMEOUT_SECONDS = 30.0


def _unavailable(method: str, route: str, status_code: int | None, reason: str) -> Response:
    # The route template, never the path: the path holds request values.
    logger.warning(
        "Manager route %s %s failed: %s",
        method,
        route,
        reason,
        extra={"event": "manager_proxy_failed", "route": route, "status_code": status_code},
    )
    return JSONResponse(status_code=502, content={"error": "The manager is unavailable"})


def _forwarder(method: str, route: str) -> Callable[[Request], Awaitable[Response]]:
    async def forward(request: Request) -> Response:
        path = route.format(**{k: quote(v, safe="") for k, v in request.path_params.items()})
        query = request.url.query
        url = f"{os.getenv('REFLOW_MANAGER_URL', 'http://localhost:8001')}{path}"
        headers = auth_headers()
        content_type = request.headers.get("content-type")
        if content_type:
            headers["Content-Type"] = content_type
        try:
            async with httpx.AsyncClient(
                timeout=MANAGER_TIMEOUT_SECONDS, headers=headers
            ) as client:
                answer = await client.request(
                    method,
                    f"{url}?{query}" if query else url,
                    content=await request.body(),
                )
        except httpx.HTTPError as e:
            return _unavailable(method, route, None, type(e).__name__)
        if answer.status_code >= 400 and answer.status_code not in PASSED_ON:
            return _unavailable(method, route, answer.status_code, f"HTTP {answer.status_code}")
        return Response(
            content=answer.content,
            status_code=answer.status_code,
            media_type=answer.headers.get("content-type", "application/json"),
        )

    return forward


for _method, _route, _answer in FORWARDED:
    # The forwarder returns the manager's own Response, which FastAPI sends as it is: the
    # model is documentation here, checked where the answer is made.
    router.add_api_route(
        _route,
        _forwarder(_method, _route),
        response_model=_answer,
        methods=[_method],
        tags=[_route.split("/")[1]],
        name=f"{_method.lower()}_{_route}",
        summary=f"Forwarded to the manager's {_method} {_route}",
    )
