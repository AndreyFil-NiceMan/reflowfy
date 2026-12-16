"""Execution routes on the public API that change a run: its rate limits, mid-run.

The manager owns executions; this forwards to its ``PATCH /executions/{id}/rate-limit``
with the API token, as the schedule routes do. A 404, 409 or 422 from the manager is
passed on; anything else that is not a success (or no answer) is a 502.
"""

import logging
import os
from typing import Any, Dict, Optional
from urllib.parse import quote

import httpx
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from reflowfy.core.api_auth import auth_headers

logger = logging.getLogger("reflowfy.api.execution_routes")

router = APIRouter(tags=["executions"])

_PASSED_ON = {404, 409, 422}
_ROUTE = "/executions/{execution_id}/rate-limit"


class ChangeRateLimits(BaseModel):
    """The rates to change; a field left out keeps its rate, 0 or null lifts the limit."""

    rate_limit: Optional[float] = Field(None, ge=0, description="Jobs per minute")
    record_rate_limit: Optional[float] = Field(
        None, ge=0, description="Records per minute, every worker of the run together"
    )


@router.patch(_ROUTE)
async def change_rate_limits(execution_id: str, request: ChangeRateLimits) -> Any:
    """Change a running, paused or still-planning execution's rate limits.

    Applies within about a second, to every job and record sent from then on (jobs
    already queued for workers included). Saved on the execution, so a resume keeps it.
    """
    body: Dict[str, Any] = request.model_dump(include=request.model_fields_set)
    manager_url = os.getenv("REFLOW_MANAGER_URL", "http://localhost:8001")
    path = f"/executions/{quote(execution_id, safe='')}/rate-limit"
    try:
        async with httpx.AsyncClient(timeout=10.0, headers=auth_headers()) as client:
            response = await client.patch(f"{manager_url}{path}", json=body)
    except httpx.HTTPError as e:
        logger.warning(
            "Could not reach the manager for PATCH %s: %s",
            _ROUTE,
            type(e).__name__,
            extra={"event": "execution_manager_unreachable", "route": _ROUTE},
        )
        return JSONResponse(status_code=502, content={"error": "Executions are unavailable"})
    if response.status_code < 400:
        return response.json()
    if response.status_code in _PASSED_ON:
        return JSONResponse(status_code=response.status_code, content=response.json())
    logger.warning(
        "The manager answered PATCH %s with HTTP %d",
        _ROUTE,
        response.status_code,
        extra={
            "event": "execution_manager_unreachable",
            "route": _ROUTE,
            "status_code": response.status_code,
        },
    )
    return JSONResponse(status_code=502, content={"error": "Executions are unavailable"})
