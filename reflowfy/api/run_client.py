"""The API's client for the ReflowManager's ``/run``.

The API keeps no execution state of its own: it hands a run to the manager and reports
what the manager said. ``mode`` is per call (``local`` makes the manager use its
in-process dispatcher), so one client serves every route.
"""

import json
import logging
import threading
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, cast

import httpx

from reflowfy.core.api_auth import auth_headers
from reflowfy.core.secrets import mask_error_text
from reflowfy.store.states import ExecutionState

# The name its lines have always had: log searches filter on it.
logger = logging.getLogger("reflowfy.execution.distributed_executor")


#: Manager request timeout. /run answers 202 at once; the dispatch runs on the manager.
DEFAULT_TIMEOUT_SECONDS = 30.0


class RunNotStarted(Exception):
    """A run the manager did not take. ``execution_id`` names the execution that may exist
    all the same; None when none was created."""

    def __init__(self, message: str, execution_id: Optional[str] = None):
        super().__init__(message)
        self.execution_id = execution_id


class RunRefused(RunNotStarted):
    """The request could not be run: the caller's to correct."""


class ManagerFailed(RunNotStarted):
    """The manager failed, or could not be reached: not the caller's input."""


@dataclass(frozen=True)
class AcceptedRun:
    """A run the manager took; its progress is the manager's (``/executions/{id}/status``)."""

    execution_id: str
    pipeline_name: str
    manager_url: str
    mode: Optional[str] = None  # what the manager runs it in, when it said
    confirmed_after_error: Optional[str] = None  # /run failed so, but the manager has the run

    @property
    def state(self) -> str:
        return ExecutionState.RUNNING

    def to_dict(self) -> Dict[str, Any]:
        """The ``status`` of the API's answer. The manager plans after it answers, so the
        counts, which are part of that answer, are 0."""
        metadata: Dict[str, Any] = {"reflow_manager_url": self.manager_url}
        if self.confirmed_after_error:
            metadata["confirmed_after_error"] = self.confirmed_after_error
        else:
            metadata["jobs_dispatched"] = 0
        if self.mode:
            metadata["mode"] = self.mode
        return {
            "execution_id": self.execution_id,
            "pipeline_name": self.pipeline_name,
            "state": self.state,
            "total_jobs": 0,
            "completed_jobs": 0,
            "failed_jobs": 0,
            "retry_count": 0,
            "success_rate": 0.0,
            "error_message": None,
            "metadata": metadata,
        }


class RunClient:
    """Hands a run to the ReflowManager's ``/run``, which plans, records and dispatches it
    (to Kafka, or in-process for ``mode="local"``)."""

    def __init__(self, manager_url: str, timeout: float = DEFAULT_TIMEOUT_SECONDS):
        self.manager_url = manager_url.rstrip("/")
        self.timeout = timeout
        self._client: Optional[httpx.Client] = None
        self._client_lock = threading.Lock()  # runs are forwarded from several threads

    def _get_client(self) -> httpx.Client:
        with self._client_lock:
            if self._client is None:
                # REFLOWFY_API_TOKEN, when set, guards the manager too.
                self._client = httpx.Client(timeout=self.timeout, headers=auth_headers())
            return self._client

    def start(
        self,
        pipeline_name: str,
        runtime_params: Dict[str, Any],
        execution_id: Optional[str] = None,
        rate_limit: Optional[float] = None,
        record_rate_limit: Optional[float] = None,
        mode: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> AcceptedRun:
        """Ask the manager to run the pipeline. Returns once it took the run, which goes on
        there; raises :class:`RunRefused` or :class:`ManagerFailed` when it did not."""
        if execution_id is None:
            execution_id = str(uuid.uuid4())
        run_request: Dict[str, Any] = {
            "pipeline_name": pipeline_name,
            "runtime_params": runtime_params,
            "execution_id": execution_id,
            "rate_limit": rate_limit,
            "record_rate_limit": record_rate_limit,
            "mode": mode,
        }
        # Only when said: a manager from before it refuses the field, and an upgrade may
        # reach the API first.
        if reason is not None:
            run_request["reason"] = reason
        named = {"execution_id": execution_id, "pipeline_name": pipeline_name}

        logger.info(
            "Sending execution %s to the manager (pipeline=%s, manager=%s)",
            execution_id,
            pipeline_name,
            self.manager_url,
            extra={"event": "execution_submit", **named},
        )
        try:
            answer = self._get_client().post(f"{self.manager_url}/run", json=run_request)
            if answer.status_code >= 400:
                logger.error(
                    "Run failed for %s with status %d: %s",
                    execution_id,
                    answer.status_code,
                    mask_error_text(_detail(answer) or answer.reason_phrase),
                    extra={
                        "event": "execution_submit_rejected",
                        "http_status": answer.status_code,
                        **named,
                    },
                )
                if _is_the_managers(answer):
                    answer.raise_for_status()
        except httpx.HTTPError as e:
            return self._after_error(e, execution_id, pipeline_name)
        except Exception as e:
            logger.exception(
                "Execution %s: failed to run pipeline",
                execution_id,
                extra={"event": "execution_submit_error", **named},
            )
            raise RunRefused(f"Failed to run pipeline: {e}", execution_id) from e

        if not _is_the_managers(answer):  # a proxy or another server: not the caller's input
            message = (
                f"The manager's address gave an answer (HTTP {answer.status_code}) that is not "
                "the manager's: check REFLOW_MANAGER_URL on the API and what stands in between"
            )
            logger.error(
                "Execution %s: %s",
                execution_id,
                message,
                extra={
                    "event": "execution_submit_error",
                    "http_status": answer.status_code,
                    **named,
                },
            )
            # A page with a 200 may stand before a manager that took the run.
            raise ManagerFailed(message, execution_id if answer.is_success else None)

        logger.info(
            "The manager accepted execution %s",
            execution_id,
            extra={"event": "execution_submitted", **named},
        )
        mode = (_json_object(answer) or {}).get("mode")
        return AcceptedRun(execution_id, pipeline_name, self.manager_url, mode=mode)

    def _after_error(
        self, error: httpx.HTTPError, execution_id: str, pipeline_name: str
    ) -> AcceptedRun:
        """The run, when the manager has it in spite of ``error``; else raises what went
        wrong.

        A timeout or a dropped connection can come after the manager committed the
        execution, and a 5xx after it too: reporting it failed then made callers retry and
        run it twice. So the manager is asked before saying so.
        """
        named = {"execution_id": execution_id, "pipeline_name": pipeline_name}
        code = error.response.status_code if isinstance(error, httpx.HTTPStatusError) else None
        # The manager refusing the API's own token is the API's configuration, not the
        # caller's input: it answered 422 "send 'Authorization: Bearer …'" to a caller whose
        # token the API had just accepted. Nothing was created.
        auth_refused = code in (401, 403)
        upstream = (
            isinstance(error, httpx.TransportError)
            or auth_refused
            or (code is not None and code >= 500)
        )
        never_sent = auth_refused or isinstance(error, (httpx.ConnectError, httpx.ConnectTimeout))
        accepted, mode = (
            self._was_accepted(execution_id) if upstream and not never_sent else (False, None)
        )
        if accepted:
            logger.warning(
                "Execution %s: /run answered %s, but the manager has the execution; "
                "reporting it as accepted",
                execution_id,
                type(error).__name__,
                extra={
                    "event": "execution_submit_confirmed",
                    "error_type": type(error).__name__,
                    **named,
                },
            )
            return AcceptedRun(
                execution_id,
                pipeline_name,
                self.manager_url,
                mode=mode,
                confirmed_after_error=type(error).__name__,
            )

        rejection = None if upstream else _rejection(error)
        if rejection is not None:
            # The manager refused the request (4xx): its reason is the answer, not httpx's
            # text naming the manager's internal address.
            message = rejection
        elif auth_refused:
            message = (
                f"The manager refused the API's token (HTTP {code}): set the same "
                "REFLOWFY_API_TOKEN on the API and the manager"
            )
        else:
            message = f"ReflowManager HTTP error: {error}"
        if accepted is None:
            message += (
                f"; the manager could not be asked whether execution '{execution_id}' "
                f"started: check GET /executions/{execution_id}/status before running "
                "it again"
            )
        logger.error(
            "Execution %s: %s",
            execution_id,
            message,
            extra={"event": "execution_submit_error", **named},
        )
        if not upstream:
            raise RunRefused(message) from error
        # Never sent, or the manager says it has none: the id names nothing.
        raise ManagerFailed(message, execution_id if accepted is None else None) from error

    def _was_accepted(self, execution_id: str) -> Tuple[Optional[bool], Optional[str]]:
        """Whether the manager has this execution (True, False, or None: could not ask),
        and the mode it runs in, once it is planned."""
        try:
            response = self._get_client().get(f"{self.manager_url}/executions/{execution_id}/stats")
        except httpx.HTTPError:
            return None, None
        if response.status_code != 200:
            return (False if response.status_code == 404 else None), None
        stats = _json_object(response)  # None: another server answered at the address
        return (None, None) if stats is None else (True, stats.get("mode"))

    def close(self) -> None:
        if self._client:
            self._client.close()
            self._client = None


def _rejection(error: Exception) -> Optional[str]:
    """The manager's own reason for a 4xx (its ``detail``), or None."""
    return _detail(error.response) if isinstance(error, httpx.HTTPStatusError) else None


def _is_the_managers(answer: httpx.Response) -> bool:
    """Whether an answer of ``/run`` can be the manager's. It takes a run with a JSON object
    and refuses one with a ``detail``; a 401, a 403 and a 5xx have their own handling, whoever
    sent them."""
    status = answer.status_code
    if status < 400:
        return answer.is_success and _json_object(answer) is not None
    return status in (401, 403) or status >= 500 or _detail(answer) is not None


def _json_object(response: httpx.Response) -> Optional[Dict[str, Any]]:
    """The answer's JSON object, or None when it holds none."""
    try:
        body: object = response.json()
    except ValueError:
        return None
    return cast(Dict[str, Any], body) if isinstance(body, dict) else None


def _detail(response: httpx.Response) -> Optional[str]:
    """The ``detail`` of an error answer, or None. A validation error's items are given without
    the ``input`` they quote: it is what the caller sent (params, the reason), and this is logged.
    """
    detail: object = (_json_object(response) or {}).get("detail")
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
