"""The API's client for the ReflowManager's ``/run``.

The API keeps no execution state of its own: it forwards a run to the manager and
reports what the manager said. ``mode`` is per call (``local`` makes the manager use
its in-process dispatcher), so one client serves every route.
"""

import json
import logging
import threading
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, cast

import httpx

from reflowfy.core.api_auth import auth_headers
from reflowfy.core.secrets import mask_error_text
from reflowfy.store.states import ExecutionState

logger = logging.getLogger(__name__)


#: Manager request timeout. /run answers 202 at once; the dispatch runs on the manager.
DEFAULT_TIMEOUT_SECONDS = 30.0


def _empty_metadata() -> Dict[str, Any]:
    """Typed default factory — a bare `dict` resolves to dict[Unknown, Unknown]."""
    return {}


@dataclass
class ExecutionStatus:
    """What the API reports for one submitted run (the ``status`` of its response).

    ``state`` is ``running`` once the manager accepted it, ``failed`` when it did not;
    the execution's real progress is the manager's (``/executions/{id}/status``).
    """

    execution_id: str
    pipeline_name: str
    state: str
    total_jobs: int = 0
    completed_jobs: int = 0
    failed_jobs: int = 0
    retry_count: int = 0
    error_message: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=_empty_metadata)

    @property
    def success_rate(self) -> float:
        if self.total_jobs == 0:
            return 0.0
        return self.completed_jobs / self.total_jobs

    def to_dict(self) -> Dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "pipeline_name": self.pipeline_name,
            "state": self.state,
            "total_jobs": self.total_jobs,
            "completed_jobs": self.completed_jobs,
            "failed_jobs": self.failed_jobs,
            "retry_count": self.retry_count,
            "success_rate": self.success_rate,
            "error_message": self.error_message,
            "metadata": self.metadata,
        }


class DistributedExecutor:
    """Forwards a run to the ReflowManager's ``/run``, which plans, records and
    dispatches it (to Kafka, or in-process for ``mode="local"``)."""

    def __init__(
        self,
        reflow_manager_url: str = "http://localhost:8001",
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ):
        """
        Initialize distributed executor.

        Args:
            reflow_manager_url: ReflowManager service URL
            timeout: HTTP request timeout
        """
        self.reflow_manager_url = reflow_manager_url.rstrip("/")
        self.timeout = timeout
        self._client: Optional[httpx.Client] = None
        self._client_lock = threading.Lock()  # runs are forwarded from several threads

    def _get_client(self) -> httpx.Client:
        """Get or create HTTP client."""
        with self._client_lock:
            if self._client is None:
                # REFLOWFY_API_TOKEN, when set, guards the manager too.
                self._client = httpx.Client(timeout=self.timeout, headers=auth_headers())
            return self._client

    def execute(
        self,
        pipeline: Any,
        runtime_params: Dict[str, Any],
        execution_id: Optional[str] = None,
        rate_limit_override: Optional[float] = None,
        mode: Optional[str] = None,
        record_rate_limit_override: Optional[float] = None,
        reason: Optional[str] = None,
    ) -> ExecutionStatus:
        """
        Execute pipeline in distributed mode via ReflowManager.

        This simplified version just forwards the request to ReflowManager's /run endpoint.
        The ReflowManager handles:
        - Loading the pipeline
        - Splitting source data into jobs
        - Creating execution and checkpoints
        - Dispatching jobs to Kafka with rate limiting

        Args:
            pipeline: Pipeline instance
            runtime_params: Runtime parameters
            execution_id: Optional execution ID
            rate_limit_override: Optional jobs-per-minute override (e.g., 600)
            record_rate_limit_override: Optional records-per-minute override
            reason: Why the run is started, if said

        Returns:
            ExecutionStatus (initial - jobs dispatched but processing async)
        """
        if execution_id is None:
            execution_id = str(uuid.uuid4())

        status = ExecutionStatus(
            execution_id=execution_id,
            pipeline_name=pipeline.name,
            state=ExecutionState.RUNNING,
        )

        try:
            logger.info(
                "Starting distributed execution %s (pipeline=%s, manager=%s)",
                execution_id,
                pipeline.name,
                self.reflow_manager_url,
                extra={
                    "event": "execution_submit",
                    "execution_id": execution_id,
                    "pipeline_name": pipeline.name,
                },
            )

            client = self._get_client()

            rate_limit = rate_limit_override

            # Call ReflowManager's /run endpoint - it handles everything
            run_request: Dict[str, Any] = {
                "pipeline_name": pipeline.name,
                "runtime_params": runtime_params,
                "execution_id": execution_id,
                "rate_limit": rate_limit,
                "record_rate_limit": record_rate_limit_override,
                "mode": mode,
            }
            # Only when said: a manager from before it refuses the field, and an upgrade may
            # reach the API first.
            if reason is not None:
                run_request["reason"] = reason
            run_response = client.post(f"{self.reflow_manager_url}/run", json=run_request)

            # Handle errors
            if run_response.status_code >= 400:
                logger.error(
                    "Run failed for %s with status %d: %s",
                    execution_id,
                    run_response.status_code,
                    mask_error_text(_detail(run_response) or run_response.reason_phrase),
                    extra={
                        "event": "execution_submit_rejected",
                        "execution_id": execution_id,
                        "pipeline_name": pipeline.name,
                        "http_status": run_response.status_code,
                    },
                )
                run_response.raise_for_status()

            result = run_response.json()

            total_jobs = result.get("jobs_dispatched", 0)

            logger.info(
                "Dispatched %d jobs via ReflowManager (execution %s)",
                total_jobs,
                execution_id,
                extra={
                    "event": "execution_submitted",
                    "execution_id": execution_id,
                    "pipeline_name": pipeline.name,
                    "jobs_total": total_jobs,
                },
            )

            status.total_jobs = total_jobs
            status.metadata["jobs_dispatched"] = total_jobs
            if result.get("mode"):
                status.metadata["mode"] = result["mode"]
            status.metadata["reflow_manager_url"] = self.reflow_manager_url

            return status

        except httpx.HTTPError as e:
            # Unreachable, timed out or a 5xx: the manager failed, not the caller's
            # input. But a timeout or a dropped connection can come after the manager
            # committed the execution, and a 5xx after it too: reporting `failed` then
            # made callers retry and run it twice. Ask the manager before saying so.
            # The manager refusing the API's own token is the API's configuration, not
            # the caller's input: it answered 422 "send 'Authorization: Bearer …'" to a
            # caller whose token the API had just accepted. Nothing was created.
            auth_refused = isinstance(e, httpx.HTTPStatusError) and (
                e.response.status_code in (401, 403)
            )
            upstream = (
                isinstance(e, httpx.TransportError)
                or auth_refused
                or (isinstance(e, httpx.HTTPStatusError) and e.response.status_code >= 500)
            )
            never_sent = auth_refused or isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout))
            accepted = self._was_accepted(execution_id) if upstream and not never_sent else False
            if accepted:
                logger.warning(
                    "Execution %s: /run answered %s, but the manager has the execution; "
                    "reporting it as accepted",
                    execution_id,
                    type(e).__name__,
                    extra={
                        "event": "execution_submit_confirmed",
                        "execution_id": execution_id,
                        "pipeline_name": pipeline.name,
                        "error_type": type(e).__name__,
                    },
                )
                status.metadata["reflow_manager_url"] = self.reflow_manager_url
                status.metadata["confirmed_after_error"] = type(e).__name__
                return status

            rejection = None if upstream else _rejection(e)
            if rejection is not None:
                # The manager refused the request (4xx): its reason is the answer, not
                # httpx's text naming the manager's internal address.
                error_msg = rejection
                status.metadata["rejected"] = True  # no execution was created
            elif auth_refused:
                error_msg = (
                    "The manager refused the API's token (HTTP "
                    f"{cast(httpx.HTTPStatusError, e).response.status_code}): set the same "
                    "REFLOWFY_API_TOKEN on the API and the manager"
                )
            else:
                error_msg = f"ReflowManager HTTP error: {e}"
            if accepted is None:
                error_msg += (
                    f"; the manager could not be asked whether execution '{execution_id}' "
                    f"started: check GET /executions/{execution_id}/status before running "
                    "it again"
                )
            logger.error(
                "Execution %s: %s",
                execution_id,
                error_msg,
                extra={
                    "event": "execution_submit_error",
                    "execution_id": execution_id,
                    "pipeline_name": pipeline.name,
                },
            )

            status.state = ExecutionState.FAILED
            status.error_message = error_msg
            if upstream:
                status.metadata["upstream_error"] = True  # the API answers 502, not 422
            if accepted is None:
                status.metadata["outcome_unknown"] = True
            else:
                # Never sent, or the manager says it has none (an accepted one returned
                # above): the id names nothing.
                status.metadata["not_created"] = True

            return status

        except Exception as e:
            error_msg = f"Failed to run pipeline: {e}"
            logger.exception(
                "Execution %s: failed to run pipeline",
                execution_id,
                extra={
                    "event": "execution_submit_error",
                    "execution_id": execution_id,
                    "pipeline_name": pipeline.name,
                },
            )

            status.state = ExecutionState.FAILED
            status.error_message = error_msg

            return status

    def _was_accepted(self, execution_id: str) -> Optional[bool]:
        """Whether the manager has this execution: True, False, or None (could not ask)."""
        try:
            response = self._get_client().get(
                f"{self.reflow_manager_url}/executions/{execution_id}/stats"
            )
        except httpx.HTTPError:
            return None
        if response.status_code == 200:
            return True
        if response.status_code == 404:
            return False
        return None

    def close(self) -> None:
        """Close HTTP client."""
        if self._client:
            self._client.close()
            self._client = None


def _rejection(error: Exception) -> Optional[str]:
    """The manager's own reason for a 4xx (its ``detail``), or None."""
    return _detail(error.response) if isinstance(error, httpx.HTTPStatusError) else None


def _detail(response: httpx.Response) -> Optional[str]:
    """The ``detail`` of an error answer, or None. A validation error's items are given without
    the ``input`` they quote: it is what the caller sent (params, the reason), and this is logged.
    """
    try:
        body: object = response.json()
    except ValueError:
        return None
    detail = cast(Dict[str, object], body).get("detail") if isinstance(body, dict) else None
    if isinstance(detail, str):
        return detail
    if isinstance(detail, list):
        items = cast(List[object], detail)
        detail = [
            {k: v for k, v in cast(Dict[str, object], item).items() if k != "input"}
            for item in items
            if isinstance(item, dict)
        ]
    return None if detail is None else json.dumps(detail, default=str)
