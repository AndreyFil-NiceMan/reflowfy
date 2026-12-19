"""Manager routes the public API forwards, so a browser (the UI) needs only the API.

The manager owns executions, jobs, stats and the DLQ; the API is the one service exposed
outside the cluster. Each route here is forwarded as it is — method, path, query string and
body — with the API token. Only the routes listed in :data:`FORWARDED` are: never a
catch-all, so a manager route added later is not exposed until it is listed here.

A 400, 404, 409 or 422 from the manager is passed on (they say what the caller did
wrong); any other error, or no answer, is a 502.
"""

import os
from typing import Awaitable, Callable, Tuple
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from reflowfy.core.api_auth import auth_headers
from reflowfy.observability.logging import get_logger

logger = get_logger("api.manager_proxy")

router = APIRouter()

#: (method, path template) of every manager route the API forwards.
FORWARDED: Tuple[Tuple[str, str], ...] = (
    # Executions
    ("GET", "/executions/{execution_id}/stats"),
    ("GET", "/executions/{execution_id}/jobs"),
    ("POST", "/executions/{execution_id}/cancel"),
    ("POST", "/executions/{execution_id}/pause"),
    ("POST", "/executions/{execution_id}/resume"),
    ("PATCH", "/executions/{execution_id}/state"),
    # Stats
    ("GET", "/stats/overview"),
    ("GET", "/stats/pipelines"),
    ("GET", "/stats/pipelines/{pipeline_name}"),
    ("GET", "/stats/failures"),
    ("GET", "/stats/errors"),
    ("GET", "/stats/dlq"),
    ("GET", "/schedules/{pipeline_name}/stats"),
    # Scheduled runs (the DLQ) and their archive
    ("GET", "/dlq/jobs"),
    ("GET", "/dlq/jobs/{job_id}"),
    ("DELETE", "/dlq/jobs/{job_id}"),
    ("POST", "/dlq/jobs/{job_id}/dispatch"),
    ("POST", "/dlq/pipelines/{pipeline_name}/dispatch"),
    ("POST", "/dlq/schedule"),
    ("GET", "/archive/jobs"),
    ("GET", "/archive/jobs/{job_id}"),
    # The platform's health, part by part (manager, Postgres, Kafka, workers)
    ("GET", "/system/health"),
)

#: Manager answers passed on as they are; any other error becomes a 502.
PASSED_ON = frozenset({400, 404, 409, 422})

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


for _method, _route in FORWARDED:
    router.add_api_route(
        _route,
        _forwarder(_method, _route),
        methods=[_method],
        tags=[_route.split("/")[1]],
        name=f"{_method.lower()}_{_route}",
        summary=f"Forwarded to the manager's {_method} {_route}",
    )
