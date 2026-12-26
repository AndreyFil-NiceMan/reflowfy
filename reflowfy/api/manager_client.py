"""How the public API calls the ReflowManager: its address, and one forwarded request."""

import logging
import os
from typing import AbstractSet, Any, Dict, NamedTuple, Optional

import httpx
from fastapi import Response
from fastapi.responses import JSONResponse

from reflowfy.core.api_auth import auth_headers


def manager_url() -> str:
    """The manager's address, read when it is asked for."""
    return os.getenv("REFLOW_MANAGER_URL", "http://localhost:8001")


class Area(NamedTuple):
    """What a group of forwarded routes says when the manager fails it."""

    logger: logging.Logger
    event: str
    error: str


async def forward(
    area: Area,
    method: str,
    route: str,
    path: str,
    *,
    timeout: float,
    passed_on: AbstractSet[int],
    params: Optional[Dict[str, Any]] = None,
    json: Optional[Dict[str, Any]] = None,
    content: Optional[bytes] = None,
    content_type: Optional[str] = None,
) -> Response:
    """Send ``method path`` to the manager with the API token; its answer, or a 502.

    ``route`` is the route's template: the logs name it, never the path, which holds request
    values (a name could carry a line break into the log). ``passed_on`` are the manager's
    error codes handed to the caller as they are.
    """
    headers = auth_headers()
    if content_type:
        headers["Content-Type"] = content_type
    try:
        async with httpx.AsyncClient(timeout=timeout, headers=headers) as client:
            answer = await client.request(
                method, f"{manager_url()}{path}", params=params, json=json, content=content
            )
    except httpx.HTTPError as e:
        area.logger.warning(
            "Could not reach the manager for %s %s: %s",
            method,
            route,
            type(e).__name__,
            extra={"event": area.event, "route": route, "status_code": None},
        )
        return JSONResponse(status_code=502, content={"error": area.error})
    if answer.status_code >= 400 and answer.status_code not in passed_on:
        area.logger.warning(
            "The manager answered %s %s with HTTP %d",
            method,
            route,
            answer.status_code,
            extra={"event": area.event, "route": route, "status_code": answer.status_code},
        )
        return JSONResponse(status_code=502, content={"error": area.error})
    # As the manager sent it: the manager checked it against the same response_model, which
    # the routes here only document.
    return Response(
        content=answer.content,
        status_code=answer.status_code,
        media_type=answer.headers.get("content-type", "application/json"),
    )
