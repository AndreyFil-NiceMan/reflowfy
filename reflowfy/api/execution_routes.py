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
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional, Set
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Query
from fastapi import Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from reflowfy.contracts import (
    ErrorGroup,
    ExecutionSummary,
    FailedJob,
    FailedJobPage,
    RetryFailedAnswer,
)
from reflowfy.core.api_auth import auth_headers

logger = logging.getLogger("reflowfy.api.execution_routes")

router = APIRouter(tags=["executions"])

#: How long a forwarded call may take on the manager. A manager route that waits on
#: something of its own (the retry's history check) must answer within it.
MANAGER_TIMEOUT_SECONDS = 10.0

_PASSED_ON = {404, 409, 422}
_ROUTE = "/executions/{execution_id}/rate-limit"


class ChangeRateLimits(BaseModel):
    """The rates to change; a field left out keeps its rate, 0 or null lifts the limit."""

    # A misspelt rate is a 422, not a change that does nothing.
    model_config = ConfigDict(extra="forbid")

    rate_limit: Optional[float] = Field(
        None, ge=0, allow_inf_nan=False, strict=True, description="Jobs per minute"
    )
    record_rate_limit: Optional[float] = Field(
        None,
        ge=0,
        allow_inf_nan=False,
        strict=True,
        description="Records per minute, every worker of the run together",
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
        async with httpx.AsyncClient(
            timeout=MANAGER_TIMEOUT_SECONDS, headers=auth_headers()
        ) as client:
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
        # As the manager sent it: the manager checked it against the same response_model,
        # which the route here only documents.
        return Response(
            content=response.content,
            status_code=response.status_code,
            media_type=response.headers.get("content-type", "application/json"),
        )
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


@router.get(_LIST_ROUTE, response_model=List[ExecutionSummary], response_model_exclude_unset=True)
async def list_executions(
    pipeline: Optional[str] = None,
    state: Optional[str] = None,
    triggered_by: Optional[str] = None,
    since: Optional[datetime] = None,
    until: Optional[datetime] = None,
    active_since: Optional[datetime] = None,
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    before: Optional[str] = None,
    latest: bool = False,
) -> Any:
    """Executions, newest first; ``pipeline``, ``state`` and ``triggered_by`` (each
    comma-separated for several), ``since`` and ``until`` (when it was created) and
    ``active_since`` (still open, or ended from then on) filter, ``limit``/``offset`` page, or
    ``before`` (the last id of the previous page) for pages a new run does not shift.
    ``latest``: only the newest execution of each pipeline.

    Each row is the execution without its runtime params (``/executions/{id}/status``).
    """
    query: Dict[str, Any] = {"limit": limit, "offset": offset}
    for key, value in (
        ("pipeline", pipeline),
        ("state", state),
        ("triggered_by", triggered_by),
        ("before", before),
        ("latest", latest or None),
    ):
        if value is not None:
            query[key] = value
    for key, moment in (("since", since), ("until", until), ("active_since", active_since)):
        if moment is not None:
            query[key] = moment.isoformat()
    return await _forward("GET", _LIST_ROUTE, _LIST_ROUTE, {422}, params=query)


_ERRORS_ROUTE = "/executions/{execution_id}/errors"


@router.get(
    _ERRORS_ROUTE,
    response_model=List[ErrorGroup] | List[FailedJob],
    response_model_exclude_unset=True,
)
async def execution_errors(
    execution_id: str,
    group: Optional[Literal["error_type"]] = None,
    limit: int = Query(1000, ge=1, le=1000),
    offset: int = Query(0, ge=0),
) -> Any:
    """The execution's failed jobs with their error messages, oldest first, at most 1000, or
    with ``group=error_type`` one row per error type.

    A failed run's ``error_message`` points here. ``limit``/``offset`` page through the
    rest; ``/errors/page`` also says whether there is more.
    """
    path = f"/executions/{quote(execution_id, safe='')}/errors"
    query: Dict[str, Any] = {"group": group} if group else {"limit": limit, "offset": offset}
    return await _forward("GET", path, _ERRORS_ROUTE, {404}, params=query)


_ERRORS_PAGE_ROUTE = "/executions/{execution_id}/errors/page"


@router.get(_ERRORS_PAGE_ROUTE, response_model=FailedJobPage, response_model_exclude_unset=True)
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


@router.post(_RETRY_ROUTE, response_model=RetryFailedAnswer, response_model_exclude_unset=True)
async def retry_failed(
    execution_id: str,
    error_contains: Optional[str] = None,
    error_type: Optional[str] = Query(
        None,
        description="Only the jobs GET /executions/{id}/errors?group=error_type counts under "
        "this type; empty (error_type=) for its group without a type",
    ),
    force: bool = Query(False, description="Retry even while history is not synced yet"),
) -> Any:
    """Requeue the execution's failed jobs (only those whose error contains
    ``error_contains``, or of ``error_type``, if given), reopen it and restart its dispatch.

    A retried job runs from the start, so it sends again what it had written. With run
    history in ClickHouse on, it answers 409 while those failures are not copied yet;
    ``force=true`` retries anyway and leaves them out of history.
    """
    path = f"/executions/{quote(execution_id, safe='')}/retry-failed"
    query: Dict[str, Any] = {}
    if error_contains is not None:
        query["error_contains"] = error_contains
    if error_type is not None:
        query["error_type"] = error_type
    if force:
        query["force"] = "true"
    return await _forward("POST", path, _RETRY_ROUTE, _PASSED_ON, params=query or None)
