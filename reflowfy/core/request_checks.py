"""Request values no store can hold, refused as the caller's mistake (422) by both services.

PostgreSQL takes no text with a NUL character, no NaN in a JSON column and no number past its
column; Python has no date before the year 1. Each reached the driver from an ordinary request
and came back as a 500, which the API reports as "The manager is unavailable".
"""

import json
from typing import Any

from fastapi import Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DataError
from starlette.types import ASGIApp, Receive, Scope, Send

from reflowfy.observability.logging import get_logger

logger = get_logger("request_checks")


def _refused(scope: Scope, why: str, reason: str) -> JSONResponse:
    # The route template when it is known, never the path: the path holds request values.
    route = getattr(scope.get("route"), "path", None)
    logger.warning(
        "Refused a %s request: %s",
        scope.get("method"),
        why,
        extra={"event": "request_refused", "route": route, "reason": reason},
    )
    return JSONResponse(status_code=422, content={"detail": why})


class NulMiddleware:
    """Refuses a path or query string with a NUL character: no id or filter holds one, and
    each route that asked the database with it failed."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and (
            "\x00" in scope["path"] or b"%00" in scope.get("query_string", b"")
        ):
            why = "the address holds a NUL character (%00)"
            await _refused(scope, why, "nul_character")(scope, receive, send)
            return
        await self.app(scope, receive, send)


async def _value_refused(request: Request, exc: Exception) -> JSONResponse:
    # Not the error's text: the database quotes the statement and its values.
    return _refused(
        request.scope,
        "a value in the request is out of range or cannot be stored (NaN, Infinity, a NUL "
        "character, or a number or date that is too large or too small)",
        type(exc).__name__,
    )


async def _not_valid(_request: Request, exc: RequestValidationError) -> JSONResponse:
    """FastAPI's own answer, which quotes the input: an Infinity or NaN in it is no JSON, and
    the 422 about it became a 500. Those are quoted as text."""
    detail = json.loads(json.dumps(jsonable_encoder(exc.errors())), parse_constant=str)
    return JSONResponse(status_code=422, content={"detail": detail})


def install_request_checks(app: Any) -> None:
    """Add :class:`NulMiddleware`, and answer 422 for a value the database refuses
    (``DataError``), a date and time out of range (``OverflowError``) and an Infinity or NaN
    where a finite number belongs."""
    app.add_middleware(NulMiddleware)
    app.add_exception_handler(RequestValidationError, _not_valid)
    app.add_exception_handler(DataError, _value_refused)
    app.add_exception_handler(OverflowError, _value_refused)
