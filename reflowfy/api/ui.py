"""Serve the web UI's built files from the API at ``/ui``.

``REFLOWFY_UI_DIR`` names the folder of a built UI (``npm run build`` in ``ui/`` writes
``ui/dist``). Unset, there is no ``/ui``. The files are served without the API token: they
hold no data, and the UI asks for the token before it calls the API. Every file is served
with a strict Content-Security-Policy: the UI loads nothing from anywhere else.
"""

import os
from pathlib import Path
from typing import Any, Dict

from fastapi import FastAPI
from starlette.responses import Response
from starlette.staticfiles import StaticFiles

from reflowfy.observability.logging import get_logger

logger = get_logger("api.ui")

UI_DIR_ENV = "REFLOWFY_UI_DIR"
UI_PATH = "/ui"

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


class _UiFiles(StaticFiles):
    async def get_response(self, path: str, scope: Any) -> Response:
        response = await super().get_response(path, scope)
        response.headers.update(UI_HEADERS)
        return response


def mount_ui(app: FastAPI) -> bool:
    """Mount the UI at ``/ui`` when ``REFLOWFY_UI_DIR`` names a built UI. Whether it did."""
    ui_dir = os.getenv(UI_DIR_ENV, "").strip()
    if not ui_dir:
        return False
    if not (Path(ui_dir) / "index.html").is_file():
        logger.warning(
            "%s is set but holds no index.html: the UI is not served",
            UI_DIR_ENV,
            extra={"event": "ui_not_served"},
        )
        return False
    app.mount(UI_PATH, _UiFiles(directory=ui_dir, html=True), name="ui")
    logger.info("Serving the UI at %s", UI_PATH, extra={"event": "ui_served"})
    return True
