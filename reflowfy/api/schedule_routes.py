"""Schedule routes on the public API: read schedules, pause and resume cron runs.

The manager owns ``pipeline_schedules``; these forward to its ``/schedules`` routes with
the API token, as ``/executions/{id}/status`` does. A 404 or 422 from the manager is
passed on; anything else that is not a success (or no answer) is a 502.
"""

import logging
import os
from typing import Any, Dict, Optional
from urllib.parse import quote

import httpx
from fastapi import APIRouter, Body, Query
from fastapi import Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from reflowfy.contracts import ScheduleChange, ScheduleList
from reflowfy.core.api_auth import auth_headers

logger = logging.getLogger("reflowfy.api.schedule_routes")

router = APIRouter(tags=["schedules"])

# Answers from the manager passed on as they are; the rest become a 502.
_PASSED_ON = {404, 422}


class PauseScheduleRequest(BaseModel):
    """Optional body of a pause: why, shown on the schedule until it is resumed."""

    model_config = ConfigDict(extra="forbid")

    reason: Optional[str] = Field(default=None, max_length=500)


async def _forward(
    method: str,
    route: str,
    path: str,
    body: Optional[Dict[str, Any]] = None,
    params: Optional[Dict[str, Any]] = None,
) -> Any:
    """Send ``method path`` to the manager. ``route`` is the route's template
    (``/schedules/{pipeline_name}/pause``): the logs name it, never the path, which holds
    request values (a name could carry a line break into the log)."""
    manager_url = os.getenv("REFLOW_MANAGER_URL", "http://localhost:8001")
    try:
        async with httpx.AsyncClient(timeout=10.0, headers=auth_headers()) as client:
            response = await client.request(
                method, f"{manager_url}{path}", json=body, params=params
            )
    except httpx.HTTPError as e:
        logger.warning(
            "Could not reach the manager for %s %s: %s",
            method,
            route,
            type(e).__name__,
            extra={"event": "schedule_manager_unreachable", "route": route},
        )
        return JSONResponse(status_code=502, content={"error": "Schedules are unavailable"})
    if response.status_code < 400:
        # As the manager sent it: the manager checked it against the same response_model,
        # which the route here only documents.
        return Response(
            content=response.content,
            status_code=response.status_code,
            media_type=response.headers.get("content-type", "application/json"),
        )
    if response.status_code in _PASSED_ON:
        return JSONResponse(status_code=response.status_code, content=response.json())
    logger.warning(
        "The manager answered %s %s with HTTP %d",
        method,
        route,
        response.status_code,
        extra={
            "event": "schedule_manager_unreachable",
            "route": route,
            "status_code": response.status_code,
        },
    )
    return JSONResponse(status_code=502, content={"error": "Schedules are unavailable"})


def _q(segment: str) -> str:
    """One path segment for the manager's URL, ``/`` included, percent-encoded."""
    return quote(segment, safe="")


def _pause_body(request: Optional[PauseScheduleRequest]) -> Dict[str, Any]:
    return {"reason": request.reason if request else None}


@router.get("/schedules", response_model=ScheduleList, response_model_exclude_unset=True)
async def list_schedules(upcoming: int = Query(0, ge=0, le=20)) -> Any:
    """Every schedule, with ``enabled`` (declared in code), ``paused`` (by the API) and
    ``last_execution_state``; ``upcoming=N`` adds each one's next N fire times."""
    params = {"upcoming": upcoming} if upcoming else None
    return await _forward("GET", "/schedules", "/schedules", params=params)


@router.get("/schedules/{pipeline_name}")
async def get_schedules(pipeline_name: str) -> Any:
    """A pipeline's named schedules, each with its last execution."""
    return await _forward("GET", "/schedules/{pipeline_name}", f"/schedules/{_q(pipeline_name)}")


@router.post(
    "/schedules/{pipeline_name}/pause",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
async def pause_pipeline_schedules(
    pipeline_name: str, request: Optional[PauseScheduleRequest] = Body(default=None)
) -> Any:
    """Pause every schedule of a pipeline: no cron run starts until it is resumed.

    A manual run still works. Pausing what is already paused changes nothing; the pause
    survives restarts.
    """
    return await _forward(
        "POST",
        "/schedules/{pipeline_name}/pause",
        f"/schedules/{_q(pipeline_name)}/pause",
        _pause_body(request),
    )


@router.post(
    "/schedules/{pipeline_name}/resume",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
async def resume_pipeline_schedules(pipeline_name: str) -> Any:
    """Resume every schedule of a pipeline; each next fires at its next cron time."""
    return await _forward(
        "POST", "/schedules/{pipeline_name}/resume", f"/schedules/{_q(pipeline_name)}/resume"
    )


@router.post(
    "/schedules/{pipeline_name}/{schedule_name:path}/pause",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
async def pause_schedule(
    pipeline_name: str,
    schedule_name: str,
    request: Optional[PauseScheduleRequest] = Body(default=None),
) -> Any:
    """Pause one named schedule of a pipeline."""
    return await _forward(
        "POST",
        "/schedules/{pipeline_name}/{schedule_name}/pause",
        f"/schedules/{_q(pipeline_name)}/{_q(schedule_name)}/pause",
        _pause_body(request),
    )


@router.post(
    "/schedules/{pipeline_name}/{schedule_name:path}/resume",
    response_model=ScheduleChange,
    response_model_exclude_unset=True,
)
async def resume_schedule(pipeline_name: str, schedule_name: str) -> Any:
    """Resume one named schedule; it next fires at its next cron time."""
    return await _forward(
        "POST",
        "/schedules/{pipeline_name}/{schedule_name}/resume",
        f"/schedules/{_q(pipeline_name)}/{_q(schedule_name)}/resume",
    )
