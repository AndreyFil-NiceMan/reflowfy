"""``GET /events`` on the public API: the manager's stream of live updates, passed on.

A route of its own beside ``manager_proxy``: that one reads the manager's whole answer
before it sends it, and this answer has no end.
"""

from typing import AsyncGenerator, Dict, Optional

import httpx
from fastapi import APIRouter, Query, Response
from fastapi.responses import JSONResponse, StreamingResponse

from reflowfy.api.manager_client import manager_url
from reflowfy.core.api_auth import auth_headers
from reflowfy.core.serving import until_exit
from reflowfy.observability.logging import get_logger

logger = get_logger("api.event_routes")

router = APIRouter(tags=["events"])

#: Seconds without a byte from the manager after which it is taken for gone: it sends at
#: least a comment every 10 (``live_feed.KEEP_ALIVE_SECONDS``).
SILENCE_SECONDS = 30.0


def _unavailable(reason: str) -> Response:
    logger.warning(
        "The manager's live updates could not be opened: %s",
        reason,
        extra={"event": "live_stream_unavailable", "reason": reason},
    )
    return JSONResponse(status_code=502, content={"error": "Live updates are unavailable"})


async def _relay(client: httpx.AsyncClient, answer: httpx.Response) -> AsyncGenerator[bytes, None]:
    try:
        async for chunk in answer.aiter_raw():
            yield chunk
    except httpx.HTTPError as e:
        # The console sees the stream end, and asks for the executions itself meanwhile.
        logger.info(
            "The manager's live updates broke off: %s",
            type(e).__name__,
            extra={"event": "live_stream_lost", "error_type": type(e).__name__},
        )
    finally:
        await answer.aclose()
        await client.aclose()


@router.get("/events", response_class=StreamingResponse)
async def events(
    execution: Optional[str] = Query(None, description="An execution whose stats to send too"),
    after: Optional[str] = Query(
        None,
        max_length=64,
        description="The id of the last executions event of a stream this one takes the place of: "
        "only what changed since is sent, after a resumed event, where that is known",
    ),
) -> Response:
    """The executions as they change, as server-sent events: ``executions`` (rows of
    ``GET /executions``) and, with ``execution``, ``execution`` (its stats)."""
    asked = {"execution": execution, "after": after}
    query: Dict[str, str] = {name: value for name, value in asked.items() if value}
    client = httpx.AsyncClient(
        base_url=manager_url(),
        timeout=httpx.Timeout(10.0, read=SILENCE_SECONDS),
        headers=auth_headers(),
    )
    try:
        answer = await client.send(
            client.build_request("GET", "/events", params=query), stream=True
        )
    except httpx.HTTPError as e:
        await client.aclose()
        return _unavailable(type(e).__name__)
    if answer.status_code != 200:
        await answer.aclose()
        await client.aclose()
        return _unavailable(f"HTTP {answer.status_code}")
    return StreamingResponse(
        until_exit(_relay(client, answer)),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
