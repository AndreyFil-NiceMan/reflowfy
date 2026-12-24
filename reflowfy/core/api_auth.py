"""Optional bearer-token authentication for the API and ReflowManager services.

Set ``REFLOWFY_API_TOKEN`` and every route of both services except ``/health`` and
``/metrics`` (probes and Prometheus) requires ``Authorization: Bearer <token>``. Unset
or empty, nothing changes. The API forwards the same token to the manager
(:func:`auth_headers`). Workers can use a separate credential for budget refills.
"""

import hmac
import json
import logging
import os
from typing import Any, Awaitable, Callable, Dict, MutableMapping, Optional, cast
from urllib.parse import quote

logger = logging.getLogger(__name__)

API_TOKEN_ENV = "REFLOWFY_API_TOKEN"
BUDGET_PATH = "/internal/record-budget"


def scheduler_token() -> Optional[str]:
    """The worker credential is valid only for a manager refill request."""
    return os.getenv("REFLOWFY_RATE_SCHEDULER_TOKEN", "").strip() or None


#: Paths served without a token: liveness/readiness probes and the metrics scrape.
OPEN_PATHS = frozenset({"/health", "/metrics"})
#: The web UI's static files (``api/ui.py``), open too: they hold no data, and the UI asks
#: for the token before it calls anything else.
UI_PREFIX = "/ui"

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]


def api_token() -> Optional[str]:
    """The configured token, or ``None`` when authentication is off."""
    token = os.environ.get(API_TOKEN_ENV, "").strip()
    return token or None


def auth_headers() -> Dict[str, str]:
    """Headers a client of these services sends: the bearer token when one is set."""
    token = api_token()
    return {"Authorization": f"Bearer {token}"} if token else {}


def _presented_token(scope: Scope) -> Optional[str]:
    headers: Any = scope.get("headers") or []
    for name, value in headers:
        if name.lower() == b"authorization":
            scheme, _, credential = bytes(value).decode("latin-1").partition(" ")
            if scheme.lower() == "bearer" and credential.strip():
                return credential.strip()
            return None
    return None


def _is_open(path: str) -> bool:
    return path in OPEN_PATHS or path == UI_PREFIX or path.startswith(f"{UI_PREFIX}/")


class BearerTokenMiddleware:
    """ASGI middleware enforcing :data:`API_TOKEN_ENV` (read on every request)."""

    def __init__(self, app: ASGIApp, service: str = "api"):
        self.app = app
        self.service = service

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        token = api_token()
        if (
            self.service == "reflow-manager"
            and scope.get("method") == "POST"
            and scope.get("path") == BUDGET_PATH
        ):
            token = scheduler_token() or token
        if (
            token is None
            or scope.get("type") != "http"
            or scope.get("method") == "OPTIONS"  # CORS preflight carries no credentials
            or _is_open(str(scope.get("path")))
        ):
            await self.app(scope, receive, send)
            return
        presented = _presented_token(scope)
        if presented is not None and hmac.compare_digest(
            presented.encode("utf-8"), token.encode("utf-8")
        ):
            await self.app(scope, receive, send)
            return
        reason = "missing" if presented is None else "invalid"
        # Log the decision, never the token presented.
        logger.info(
            "Rejected %s request to %s: %s bearer token",
            scope.get("method"),
            quote(str(scope.get("path"))),  # decoded: a %0A in it began a line of its own
            reason,
            extra={"event": "auth_rejected", "reason": reason},
        )
        body = json.dumps(
            {"detail": f"{reason} bearer token: send 'Authorization: Bearer <REFLOWFY_API_TOKEN>'"}
        ).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 401,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"www-authenticate", b'Bearer realm="reflowfy"'),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})


def install_api_auth(app: Any, service: str) -> None:
    """Add :class:`BearerTokenMiddleware` to a FastAPI app and log whether it is on."""
    app.add_middleware(BearerTokenMiddleware, service=service)
    _declare_bearer_scheme(app)
    enabled = api_token() is not None
    logger.info(
        "API token authentication %s",
        f"on ({API_TOKEN_ENV} set; /health and /metrics stay open)" if enabled else "off",
        extra={"event": "auth_configured", "enabled": enabled},
    )


def _declare_bearer_scheme(app: Any) -> None:
    """Declare the bearer token in the OpenAPI document, so Swagger's Authorize works.

    The middleware enforces it; without this the spec said nothing about auth and
    generated clients sent no token. Declared whether or not the token is set (it is
    read per request); the description says when it applies.
    """
    build = app.openapi

    def openapi() -> Dict[str, Any]:
        if app.openapi_schema:
            return cast(Dict[str, Any], app.openapi_schema)
        schema = cast(Dict[str, Any], build())
        components = schema.setdefault("components", {})
        components.setdefault("securitySchemes", {})["bearerAuth"] = {
            "type": "http",
            "scheme": "bearer",
            "description": f"Required when {API_TOKEN_ENV} is set on the service.",
        }
        schema["security"] = [{"bearerAuth": []}]
        for path in OPEN_PATHS:  # served without a token: say so per operation
            for operation in schema.get("paths", {}).get(path, {}).values():
                operation["security"] = []
        app.openapi_schema = schema
        return schema

    app.openapi = openapi
