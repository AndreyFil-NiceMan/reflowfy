"""Serve the web UI's built files from the API at ``/ui``.

A wheel built after ``scripts/build_ui.sh`` carries the UI in ``reflowfy/ui_dist`` (package
data), and an API installed from it serves it with no setting. ``REFLOWFY_UI_DIR`` names
another built UI instead (``npm run build`` in ``ui/`` writes ``ui/dist``), and ``none`` turns
the UI off. A package built without the UI has no ``/ui``. The files are served without the API
token: they hold no data, and the UI asks for the token before it calls the API. Every file is
served with a strict Content-Security-Policy: the UI loads nothing from anywhere else.
"""

import logging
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


class _UiFiles(StaticFiles):
    async def get_response(self, path: str, scope: Any) -> Response:
        response = await super().get_response(path, scope)
        response.headers.update(UI_HEADERS)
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
