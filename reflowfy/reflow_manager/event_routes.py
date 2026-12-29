"""``GET /events``: a stream of server-sent events with the executions as they change."""

from typing import Optional

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse

from reflowfy.core.serving import until_exit
from reflowfy.reflow_manager.database import DBRoute, SessionLocal
from reflowfy.reflow_manager.live_feed import LiveFeed

router = APIRouter(tags=["events"], route_class=DBRoute)

#: One per process: every console on this manager is told from the same reads.
feed = LiveFeed(lambda: SessionLocal())


@router.get("/events", response_class=StreamingResponse)
async def events(
    execution: Optional[str] = Query(None, description="An execution whose stats to send too"),
    after: Optional[str] = Query(
        None,
        max_length=64,
        description="The id of the last executions event of a stream this one takes the place of: "
        "only what changed since is sent, after a resumed event, where that is known",
    ),
) -> StreamingResponse:
    """The executions as they change, as server-sent events: ``executions`` holds the rows
    of ``GET /executions`` that changed (first every one followed: the newest and the open
    ones), ``execution`` the stats of ``execution`` (as ``GET /executions/{id}/stats``).

    The stream ends when the database cannot be read or the manager stops: read the routes
    above until it can be opened again.
    """
    return StreamingResponse(
        until_exit(feed.stream(execution, after)),
        media_type="text/event-stream",
        # Neither kept by a cache nor collected by a proxy before it is passed on (nginx).
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )
