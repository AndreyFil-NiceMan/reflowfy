"""Execution routes on the public API: the list of executions, a run's rate limits, its
errors and retrying its failed jobs.

The manager owns executions; this forwards to its ``GET /executions``,
``PATCH /executions/{id}/rate-limit``, ``GET /executions/{id}/errors[/page]`` and
``POST /executions/{id}/retry-failed`` with the API token, as the schedule routes do. The
manager's 404, 409 or 422 is passed on (per route); anything else that is not a success
(or no answer) is a 502.
"""

import logging
import os
from typing import Any, Dict, Optional, Set
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from reflowfy.core.api_auth import auth_headers

logger = logging.getLogger("reflowfy.api.execution_routes")

router = APIRouter(tags=["executions"])

_PASSED_ON = {404, 409, 422}
_ROUTE = "/executions/{execution_id}/rate-limit"


class ChangeRateLimits(BaseModel):
    """The rates to change; a field left out keeps its rate, 0 or null lifts the limit."""

    # A misspelt rate is a 422, not a change that does nothing.
    model_config = ConfigDict(extra="forbid")

    rate_limit: Optional[float] = Field(None, ge=0, strict=True, description="Jobs per minute")
    record_rate_limit: Optional[float] = Field(
        None, ge=0, strict=True, description="Records per minute, every worker of the run together"
    )


async def _forward(
    method: str,
    path: str,
    route: str,
    passed_on: Set[int],
    *,
    params: Optional[Dict[str, Any]] = None,
    body: Optional[Dict[str, Any]] = None,
) -> Any:
    """Send ``method path`` to the manager with the API token; its answer, or a 502.

    ``route`` is the template logged (never a request value); ``passed_on`` the
    manager's error codes handed to the caller as they are.
    """
    manager_url = os.getenv("REFLOW_MANAGER_URL", "http://localhost:8001")
    try:
        async with httpx.AsyncClient(timeout=10.0, headers=auth_headers()) as client:
            response = await client.request(
                method, f"{manager_url}{path}", params=params, json=body
            )
    except httpx.HTTPError as e:
        logger.warning(
            "Could not reach the manager for %s %s: %s",
            method,
            route,
            type(e).__name__,
            extra={"event": "execution_manager_unreachable", "route": route},
        )
        return JSONResponse(status_code=502, content={"error": "Executions are unavailable"})
    if response.status_code < 400:
        return response.json()
    if response.status_code in passed_on:
        return JSONResponse(status_code=response.status_code, content=response.json())
    logger.warning(
        "The manager answered %s %s with HTTP %d",
        method,
        route,
        response.status_code,
        extra={
            "event": "execution_manager_unreachable",
            "route": route,
            "status_code": response.status_code,
        },
    )
    return JSONResponse(status_code=502, content={"error": "Executions are unavailable"})


@router.patch(_ROUTE)
async def change_rate_limits(execution_id: str, request: ChangeRateLimits) -> Any:
    """Change a running, paused or still-planning execution's rate limits.

    Applies within about a second, to every job and record sent from then on (jobs
    already queued for workers included). Saved on the execution, so a resume keeps it.
    """
    body: Dict[str, Any] = request.model_dump(include=request.model_fields_set)
    path = f"/executions/{quote(execution_id, safe='')}/rate-limit"
    return await _forward("PATCH", path, _ROUTE, _PASSED_ON, body=body)


_LIST_ROUTE = "/executions"


@router.get(_LIST_ROUTE)
async def list_executions(
    pipeline: Optional[str] = None,
    state: Optional[str] = None,
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> Any:
    """Executions, newest first; ``pipeline`` and ``state`` filter, ``limit``/``offset`` page.

    Each row is the execution without its runtime params (``/executions/{id}/status``).
    """
    query: Dict[str, Any] = {"limit": limit, "offset": offset}
    if pipeline is not None:
        query["pipeline"] = pipeline
    if state is not None:
        query["state"] = state
    return await _forward("GET", _LIST_ROUTE, _LIST_ROUTE, {422}, params=query)


_ERRORS_ROUTE = "/executions/{execution_id}/errors"


@router.get(_ERRORS_ROUTE)
async def execution_errors(
    execution_id: str,
    limit: int = Query(1000, ge=1, le=1000),
    offset: int = Query(0, ge=0),
) -> Any:
    """The execution's failed jobs with their error messages, oldest first, at most 1000.

    A failed run's ``error_message`` points here. ``limit``/``offset`` page through the
    rest; ``/errors/page`` also says whether there is more.
    """
    path = f"/executions/{quote(execution_id, safe='')}/errors"
    query: Dict[str, Any] = {"limit": limit, "offset": offset}
    return await _forward("GET", path, _ERRORS_ROUTE, {404}, params=query)


_ERRORS_PAGE_ROUTE = "/executions/{execution_id}/errors/page"


@router.get(_ERRORS_PAGE_ROUTE)
async def execution_errors_page(
    execution_id: str,
    limit: int = Query(100, ge=1, le=1000),
    cursor: Optional[str] = Query(None, max_length=4096),
) -> Any:
    """One page of the failed jobs: ``items``, and the ``next_cursor`` that gets the next
    page (null on the last one)."""
    path = f"/executions/{quote(execution_id, safe='')}/errors/page"
    query: Dict[str, Any] = {"limit": limit}
    if cursor is not None:
        query["cursor"] = cursor
    return await _forward("GET", path, _ERRORS_PAGE_ROUTE, {404, 422}, params=query)


_RETRY_ROUTE = "/executions/{execution_id}/retry-failed"


@router.post(_RETRY_ROUTE)
async def retry_failed(execution_id: str, error_contains: Optional[str] = None) -> Any:
    """Requeue the execution's failed jobs (only those whose error contains
    ``error_contains``, if given), reopen it and restart its dispatch.

    A retried job runs from the start, so it sends again what it had written.
    """
    path = f"/executions/{quote(execution_id, safe='')}/retry-failed"
    query = {"error_contains": error_contains} if error_contains is not None else None
    return await _forward("POST", path, _RETRY_ROUTE, _PASSED_ON, params=query)
