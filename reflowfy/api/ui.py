"""Serve the web UI's built files from the API at ``/ui``.

A wheel built after ``scripts/build_ui.sh`` carries the UI in ``reflowfy/ui_dist`` (package
data), and an API installed from it serves it with no setting. ``REFLOWFY_UI_DIR`` names
another built UI instead (``npm run build`` in ``ui/`` writes ``ui/dist``), and ``none`` turns
the UI off. A package built without the UI has no ``/ui``. The files are served without the API
token: they hold no data, and the UI asks for the token before it calls the API. Every file is
served, and every answer under it (a 404 too) carries, a strict Content-Security-Policy: the UI loads nothing from anywhere else.

Its text files go out gzipped to a browser that takes it: a cluster often has no proxy in front
that would. Only these files: the API's own answers are never compressed here.
"""

import asyncio
import gzip
import logging
import os
import re
from functools import lru_cache
from mimetypes import guess_type
from pathlib import Path
from typing import Dict, Tuple

from fastapi import FastAPI
from starlette.datastructures import Headers
from starlette.exceptions import HTTPException
from starlette.responses import FileResponse, Response
from starlette.staticfiles import StaticFiles
from starlette.types import Receive, Scope, Send

from reflowfy.observability.logging import get_logger

logger = get_logger("api.ui")

UI_DIR_ENV = "REFLOWFY_UI_DIR"
UI_PATH = "/ui"
#: Values of ``REFLOWFY_UI_DIR`` that turn the UI off.
UI_OFF = frozenset({"none", "off", "false", "0"})
#: The UI built into the package (absent from a package built without it).
BUNDLED_UI_DIR = Path(__file__).resolve().parent.parent / "ui_dist"

#: Sent with every UI file. Scripts, styles, fonts and API calls from this origin only;
#: the UI cannot be framed (clickjacking) and no page can post a form elsewhere.
UI_HEADERS: Dict[str, str] = {
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
        "font-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; "
        "form-action 'self'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}

#: A file under ``assets/`` has its content's hash in its name. The rest (``index.html``, which
#: names them) is asked for each time: without the header a browser reuses it for a tenth of its
#: age, so a new tab ran the old console for days after an upgrade.
CACHE_FOR_GOOD = "public, max-age=31536000, immutable"
ASK_EVERY_TIME = "no-cache"

#: What is sent gzipped. A font (woff2) or a picture is compressed already.
GZIPPED_TYPES = frozenset(
    {
        "application/javascript",
        "application/json",
        "image/svg+xml",
        "text/css",
        "text/html",
        "text/javascript",
    }
)
_REFUSED = re.compile(r"\s*q\s*=\s*0(\.0*)?\s*", re.IGNORECASE)


def _takes_gzip(request: Headers) -> bool:
    """Whether the ``Accept-Encoding`` sent names gzip (or ``*``) and does not refuse it (q=0)."""
    takes: Dict[str, bool] = {}
    for item in ",".join(request.getlist("accept-encoding")).split(","):
        coding, _, weight = item.partition(";")
        takes[coding.strip().lower()] = not _REFUSED.fullmatch(weight)
    return takes.get("gzip", takes.get("*", False))


@lru_cache(maxsize=256)
def _gzipped(path: str, version: Tuple[int, int, int]) -> bytes:
    """The file gzipped, once: ``version`` is only there to tell a replaced file from the one
    kept. The oldest go first, so a folder replaced many times does not pile up."""
    return gzip.compress(Path(path).read_bytes(), mtime=0)


class _GzippedFile(FileResponse):
    """The whole file, gzipped. Never a part of it: a range is of the file as it is on disk."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        file = self.stat_result
        assert file is not None  # StaticFiles looked the file up
        # The change time too: a reproducible build gives every file the same modification time.
        version = (file.st_mtime_ns, file.st_ctime_ns, file.st_size)
        body = await asyncio.to_thread(_gzipped, str(self.path), version)
        self.headers["Content-Encoding"] = "gzip"
        self.headers["Content-Length"] = str(len(body))
        del self.headers["Accept-Ranges"]
        await send(
            {
                "type": "http.response.start",
                "status": self.status_code,
                "headers": self.raw_headers,
            }
        )
        sent = b"" if scope["method"] == "HEAD" else body
        await send({"type": "http.response.body", "body": sent})


class _UiFiles(StaticFiles):
    """The UI's files, every answer with :data:`UI_HEADERS`. A missing file or a wrong method
    is raised as an HTTPException and answered by the app's handler, outside this mount, so
    the headers ride on the exception (the handler sends ``exc.headers``)."""

    def file_response(
        self,
        full_path: "str | os.PathLike[str]",
        stat_result: os.stat_result,
        scope: Scope,
        status_code: int = 200,
    ) -> Response:
        response = super().file_response(full_path, stat_result, scope, status_code)
        text = guess_type(str(full_path))[0] in GZIPPED_TYPES
        request = Headers(scope=scope)
        if text and _takes_gzip(request) and "range" not in request:
            if response.status_code != 304:
                response = _GzippedFile(full_path, status_code, stat_result=stat_result)
            # Weak: the same file as the plain answer's strong tag names, in other bytes.
            response.headers["ETag"] = f"W/{response.headers['etag']}"
        if text:
            response.headers["Vary"] = "Accept-Encoding"
        return response

    async def get_response(self, path: str, scope: Scope) -> Response:
        try:
            response = await super().get_response(path, scope)
        except HTTPException as exc:
            raise HTTPException(
                exc.status_code, exc.detail, headers={**(exc.headers or {}), **UI_HEADERS}
            ) from exc
        response.headers.update(UI_HEADERS)
        response.headers["Cache-Control"] = (
            CACHE_FOR_GOOD if path.startswith("assets/") else ASK_EVERY_TIME
        )
        return response


def mount_ui(app: FastAPI) -> bool:
    """Mount the UI at ``/ui``: the folder ``REFLOWFY_UI_DIR`` names, else the one built into
    the package. Whether it did; each answer is logged, so "why is there no /ui" is in the log."""
    setting = os.getenv(UI_DIR_ENV, "").strip()
    if setting.lower() in UI_OFF:
        return _not_served(logging.INFO, f"{UI_DIR_ENV}={setting} turns it off", "disabled")
    ui_dir, source = (Path(setting), "setting") if setting else (BUNDLED_UI_DIR, "bundled")
    if not (ui_dir / "index.html").is_file():
        if source == "bundled":
            return _not_served(logging.INFO, "this package was built without it", "not_bundled")
        return _not_served(
            logging.WARNING, f"{UI_DIR_ENV} is set but holds no index.html", "no_index"
        )
    app.mount(UI_PATH, _UiFiles(directory=str(ui_dir), html=True), name="ui")
    logger.info(
        "Serving the UI at %s (%s)",
        UI_PATH,
        source,
        extra={"event": "ui_served", "ui_source": source},
    )
    return True


def _not_served(level: int, why: str, reason: str) -> bool:
    logger.log(
        level,
        "The UI is not served: %s",
        why,
        extra={"event": "ui_not_served", "reason": reason},
    )
    return False
