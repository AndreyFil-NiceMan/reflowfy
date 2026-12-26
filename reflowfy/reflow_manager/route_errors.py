"""How the manager's routes answer what went wrong: one place for each text and code."""

from typing import Any

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from reflowfy.core.secrets import mask_error_text
from reflowfy.reflow_manager.execution import ExecutionFinished, ExecutionNotFound


async def _not_found(_request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=404, content={"detail": mask_error_text(str(exc))})


async def _finished(_request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=409, content={"detail": mask_error_text(str(exc))})


def install_execution_errors(app: Any) -> None:
    """Answer 404 for :class:`ExecutionNotFound` and 409 for :class:`ExecutionFinished`,
    whichever route or manager call raised it."""
    app.add_exception_handler(ExecutionNotFound, _not_found)
    app.add_exception_handler(ExecutionFinished, _finished)


def refused(status_code: int, exc: Exception) -> HTTPException:
    """The 4xx (or 503) of a route: the error's own text, without the passwords and the data it
    quotes. A pipeline writes some of these texts itself (``validate_parameters``)."""
    return HTTPException(status_code=status_code, detail=mask_error_text(str(exc)))


def failed(what: str, exc: Exception) -> HTTPException:
    """The 500 of a route: ``what`` and the error's text, without the passwords and the data
    it quotes."""
    return HTTPException(status_code=500, detail=f"{what}: {mask_error_text(str(exc))}")
