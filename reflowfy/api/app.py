"""FastAPI application factory."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Dict, Set, cast
from urllib.parse import quote

import httpx
from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from reflowfy import __version__
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from reflowfy.contracts import ApiConfig, PipelineList
from reflowfy.core.api_auth import api_token, auth_headers, install_api_auth
from reflowfy.core.request_checks import install_request_checks
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.pipeline_discovery import discover_and_load_pipelines, project_problems
from reflowfy.core.secrets import mask_error_text
from reflowfy.observability import (  # noqa: F401  (register families)
    metrics as _metrics,  # pyright: ignore[reportUnusedImport]
)
from reflowfy.observability.logging import setup_logging
from reflowfy.observability.tracing import init_tracing, instrument_fastapi, shutdown_tracing
from reflowfy.api.routes import create_pipeline_routes, pipeline_folder, pipeline_route_base
from reflowfy.api.manager_proxy import router as manager_router
from reflowfy.api.event_routes import router as event_router
from reflowfy.api.execution_routes import router as execution_router
from reflowfy.api.schedule_routes import router as schedule_router
from reflowfy.api.ui import mount_ui
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.execution.distributed_executor import DistributedExecutor

# Named explicitly: the Dockerfiles start this with `python -m`, where __name__ is "__main__" and a
# logger named after it sits outside the "reflowfy" logger the JSON/Elasticsearch handlers hang off.
logger = logging.getLogger("reflowfy.api.app")


def create_app() -> FastAPI:
    """
    Create and configure FastAPI application.

    Returns:
        Configured FastAPI instance
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        """Initialize pipelines on startup."""
        setup_logging(service_name="api")
        init_tracing(service_name="api")  # after logging: it logs its settings
        logger.info(
            "Starting Reflowfy API (version %s)", __version__, extra={"event": "service_start"}
        )

        # Load pipelines using global discovery (module from PIPELINE_MODULE env)
        discover_and_load_pipelines()

        # Setup routes after pipelines are registered
        setup_pipeline_routes(app)

        try:
            yield
        finally:
            # In a thread: sending what is queued must not freeze this loop.
            await asyncio.to_thread(shutdown_tracing)

    app = FastAPI(
        title="Reflowfy API",
        description="Data movement and transformation framework",
        version=__version__,
        lifespan=lifespan,
    )

    # Optional bearer token (REFLOWFY_API_TOKEN); CORS stays outermost.
    install_api_auth(app, service="api")
    install_request_checks(app)

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        # Auth is a bearer header a caller sets itself, never a cookie: with credentials
        # allowed, "*" made Starlette echo any origin back with allow-credentials.
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Observability: /metrics (direct route, no mount redirect) + tracing.
    @app.get("/metrics")
    def metrics_endpoint() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    instrument_fastapi(app)  # its spans go to the tracer the lifespan sets

    # Read schedules and pause/resume cron runs (forwarded to the manager)
    app.include_router(schedule_router)
    # List executions, their errors, retries and rate limits (forwarded to the manager)
    app.include_router(execution_router)
    # The rest of executions, stats and the DLQ, forwarded to the manager: the UI talks to
    # the API only
    app.include_router(manager_router)
    # The executions as they change, streamed from the manager
    app.include_router(event_router)
    # The web UI's built files at /ui, when REFLOWFY_UI_DIR names them
    mount_ui(app)

    # Health check endpoint
    @app.get("/health")
    async def health_check() -> Dict[str, Any]:
        return {"status": "healthy", "service": "reflowfy-api", "version": __version__}

    # List all pipelines: where to run each, and what it is (``to_dict``, credentials redacted)
    # A plain def: to_dict calls the pipelines' own hooks (once each), which may block, so
    # FastAPI runs this in its threadpool instead of on the event loop.
    @app.get("/pipelines", response_model=PipelineList, response_model_exclude_unset=True)
    def list_pipelines() -> Dict[str, Any]:
        pipelines = pipeline_registry.list_all()
        no_route: Set[str] = getattr(app.state, "pipelines_without_route", set())
        return {
            "pipelines": [
                {
                    **p.to_dict(),
                    "kind": "push" if isinstance(p, PushPipeline) else "pull",
                    "folder": pipeline_folder(p),
                    "run_path": (None if p.name in no_route else f"{pipeline_route_base(p)}/run"),
                    "runtime_parameters": p.get_runtime_parameters(),
                }
                for p in pipelines
            ],
            # A pipeline that failed to load or register used to just be missing here.
            "problems": [mask_error_text(line) for line in project_problems()],
        }

    @app.get("/config", response_model=ApiConfig, response_model_exclude_unset=True)
    async def ui_config() -> Dict[str, Any]:
        """What a client of this API needs to know about it. Behind the token, so the UI's
        sign-in checks a token by reading it."""
        return {
            "version": __version__,
            "auth": api_token() is not None,
            "kibana_url": os.getenv("KIBANA_URL") or None,
        }

    @app.get("/executions/{execution_id}/status")
    async def get_execution_status(execution_id: str) -> Any:
        """The execution's live state, read from the manager (which owns it).

        It used to come from an in-memory record of the 202 response that nothing
        updated: an execution read ``pending`` forever, and was unknown to any other
        API replica or after a restart. The response keeps that shape.
        """
        manager_url = os.getenv("REFLOW_MANAGER_URL", "http://localhost:8001")
        try:
            async with httpx.AsyncClient(timeout=10.0, headers=auth_headers()) as client:
                response = await client.get(
                    f"{manager_url}/executions/{quote(execution_id, safe='')}/stats"
                )
        except httpx.HTTPError as e:
            logger.warning(
                "Could not reach the manager for execution status: %s",
                type(e).__name__,
                extra={"event": "status_manager_unreachable", "execution_id": execution_id},
            )
            return JSONResponse(
                status_code=502, content={"error": "Execution status is unavailable"}
            )
        if response.status_code == 404:
            return JSONResponse(
                status_code=404,
                content={"error": f"Execution '{execution_id}' not found"},
            )
        if response.status_code >= 400:
            return JSONResponse(
                status_code=502, content={"error": "Execution status is unavailable"}
            )
        stats: Dict[str, Any] = response.json()
        total = stats.get("total_jobs") or 0
        # A deduplicated job finished successfully (its records were already sent), as
        # the execution row's jobs_completed counts it: a fully deduplicated run read 0%.
        completed = (stats.get("jobs_completed") or 0) + (stats.get("deduplicated_jobs") or 0)
        return {
            "execution_id": stats.get("execution_id", execution_id),
            "pipeline_name": stats.get("pipeline_name"),
            "state": stats.get("state"),
            "total_jobs": total,
            "completed_jobs": completed,
            "failed_jobs": stats.get("jobs_failed", 0),
            "retry_count": stats.get("jobs_retry_scheduled", 0),
            "success_rate": completed / total if total else 0.0,
            "error_message": stats.get("error_message"),
            # Completed with nothing from the source (no jobs, or 0 records fetched).
            "no_data": bool(stats.get("no_data", False)),
            "metadata": cast(Dict[str, Any], {}),
        }

    return app


def setup_pipeline_routes(app: FastAPI) -> None:
    """
    Dynamically create routes for all registered pipelines.

    Called at startup after pipelines are registered.

    Args:
        app: FastAPI application instance
    """
    pipelines = pipeline_registry.list_all()

    if not pipelines:
        logger.warning("No pipelines registered", extra={"event": "no_pipelines"})
        return

    logger.info(
        "Setting up routes for %d pipeline(s)",
        len(pipelines),
        extra={"event": "routes_setup", "pipelines_registered": len(pipelines)},
    )

    # Get ReflowManager URL from environment
    reflow_manager_url = os.getenv("REFLOW_MANAGER_URL", "http://localhost:8001")

    # One client for every route: each run names its mode (local = the manager's
    # in-process dispatcher, distributed = Kafka + workers).
    client = DistributedExecutor(reflow_manager_url=reflow_manager_url)

    # Create routes for each pipeline. Sorted by folder so Swagger lists the
    # top-level "pipelines" section first, then each subfolder's section.
    no_route: Set[str] = set()
    app.state.pipelines_without_route = no_route
    for pipeline in sorted(pipelines, key=lambda p: (pipeline_folder(p), p.name)):
        try:
            create_pipeline_routes(app=app, pipeline=pipeline, client=client)
        except ValueError as exc:
            # One misconfigured pipeline (e.g. a parameter named like a reserved route
            # parameter) must not take every other pipeline's routes down with it.
            no_route.add(pipeline.name)
            logger.error(
                "Pipeline '%s' has no API route: %s",
                pipeline.name,
                exc,
                extra={"event": "pipeline_route_failed"},
            )

    logger.info("Routes configured", extra={"event": "routes_ready"})


def main() -> None:
    """Application entry point."""
    setup_logging(service_name="api")

    # Its lifespan loads the pipelines and makes their routes. Done here as well, every
    # route was built and registered twice, about a second of each start.
    app = create_app()

    host = os.getenv("API_HOST", "0.0.0.0")
    port = int(os.getenv("API_PORT", "8000"))

    logger.info(
        "Server starting on http://%s:%d (docs at /docs)",
        host,
        port,
        extra={"event": "service_listen"},
    )

    # Start server
    from reflowfy.core.serving import serve

    serve(app, host, port)


if __name__ == "__main__":
    main()
