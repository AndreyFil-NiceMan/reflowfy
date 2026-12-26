"""DistributedExecutor: forwarding /run to the ReflowManager over a mocked HTTP
transport (httpx.MockTransport)."""

import json
import uuid
from types import SimpleNamespace
from typing import Any, Callable, Dict, List

import httpx
import pytest

from reflowfy.store.states import ExecutionState
from reflowfy.execution.distributed_executor import DistributedExecutor

PIPELINE = SimpleNamespace(name="orders")


def _executor(
    handler: Callable[[httpx.Request], httpx.Response], **kwargs: Any
) -> "tuple[DistributedExecutor, List[httpx.Request]]":
    requests: List[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    ex = DistributedExecutor(**kwargs)
    ex._client = httpx.Client(transport=httpx.MockTransport(record))
    return ex, requests


class TestExecute:
    def test_success_forwards_the_run_and_reports_it_accepted(self):
        ex, requests = _executor(
            lambda r: httpx.Response(200, json={"status": "accepted"}),
            reflow_manager_url="http://manager:8001/",
        )

        status = ex.execute(
            PIPELINE,
            {"env": "prod"},
            execution_id="exec-1",
            rate_limit_override=600.0,
            mode="local",
        )

        assert status.state == ExecutionState.RUNNING  # jobs run asynchronously
        assert (status.execution_id, status.pipeline_name) == ("exec-1", "orders")
        assert status.total_jobs == 0  # planned after it answers
        assert status.metadata == {
            "jobs_dispatched": 0,
            "reflow_manager_url": "http://manager:8001",
        }
        assert status.error_message is None
        (request,) = requests
        assert request.method == "POST"
        assert str(request.url) == "http://manager:8001/run"  # trailing slash stripped
        assert json.loads(request.content) == {
            "pipeline_name": "orders",
            "runtime_params": {"env": "prod"},
            "execution_id": "exec-1",
            "rate_limit": 600.0,
            "record_rate_limit": None,
            "mode": "local",
        }

    def test_the_record_rate_limit_override_is_forwarded(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))
        ex.execute(PIPELINE, {}, record_rate_limit_override=120.0)
        assert json.loads(requests[0].content)["record_rate_limit"] == 120.0

    def test_the_reason_is_sent_only_when_there_is_one(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))
        ex.execute(PIPELINE, {}, reason="audit")
        ex.execute(PIPELINE, {})
        assert json.loads(requests[0].content)["reason"] == "audit"
        assert "reason" not in json.loads(requests[1].content)

    def test_execution_id_is_generated_when_omitted(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))

        status = ex.execute(PIPELINE, {})

        uuid.UUID(status.execution_id)  # a valid uuid
        assert json.loads(requests[0].content)["execution_id"] == status.execution_id
        assert json.loads(requests[0].content)["rate_limit"] is None
        # No mode named: the manager's EXECUTION_MODE decides.
        assert json.loads(requests[0].content)["mode"] is None

    def test_the_mode_the_manager_answers_is_kept_on_the_status(self):
        ex, requests = _executor(
            lambda r: httpx.Response(200, json={"status": "accepted", "mode": "local"})
        )

        status = ex.execute(PIPELINE, {})

        assert status.metadata["mode"] == "local"
        assert json.loads(requests[0].content)["mode"] is None

    def test_a_named_mode_is_sent_and_an_answer_without_one_adds_none(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))

        status = ex.execute(PIPELINE, {}, mode="distributed")

        assert json.loads(requests[0].content)["mode"] == "distributed"
        assert "mode" not in status.metadata

    def test_an_empty_answer_is_an_accepted_run(self):
        ex, _ = _executor(lambda r: httpx.Response(200, json={}))
        status = ex.execute(PIPELINE, {})
        assert status.total_jobs == 0
        assert status.state == ExecutionState.RUNNING

    @pytest.mark.parametrize("code", [500, 503])
    def test_error_status_fails_the_execution(self, code):
        ex, _ = _executor(lambda r: httpx.Response(code, json={"detail": "nope"}))

        status = ex.execute(PIPELINE, {}, execution_id="e")

        assert status.state == ExecutionState.FAILED
        assert status.error_message is not None
        assert status.error_message.startswith("ReflowManager HTTP error:")
        assert str(code) in status.error_message
        assert status.total_jobs == 0

    @pytest.mark.parametrize("code", [400, 404, 422])
    def test_a_refusal_carries_the_managers_reason_not_its_address(self, code):
        reason = "Invalid parameters: Parameter 'records' must not be empty"
        ex, _ = _executor(lambda r: httpx.Response(code, json={"detail": reason}))

        status = ex.execute(PIPELINE, {}, execution_id="e")

        assert status.state == ExecutionState.FAILED
        assert status.error_message == reason
        assert status.metadata["rejected"] is True
        assert "upstream_error" not in status.metadata

    @pytest.mark.parametrize("code", [401, 403])
    def test_the_manager_refusing_the_apis_token_is_an_upstream_error(self, code):
        # It was a 422 telling a caller whose token the API had accepted to send one.
        ex, requests = _executor(
            lambda r: httpx.Response(code, json={"detail": "invalid bearer token"})
        )

        status = ex.execute(PIPELINE, {}, execution_id="e")

        assert status.state == ExecutionState.FAILED
        assert status.error_message == (
            f"The manager refused the API's token (HTTP {code}): set the same "
            "REFLOWFY_API_TOKEN on the API and the manager"
        )
        assert status.metadata["upstream_error"] is True  # the API answers 502
        assert "rejected" not in status.metadata and "outcome_unknown" not in status.metadata
        assert [r.method for r in requests] == ["POST"]  # nothing was created to ask about
        assert status.metadata["not_created"] is True  # so the 502 names no execution_id

    @pytest.mark.parametrize(
        ("body", "expected"),
        [
            ({"detail": [{"loc": ["body", "x"], "msg": "extra"}]}, '[{"loc": ["body", "x"]'),
            ({"other": 1}, "ReflowManager HTTP error:"),
            (["not", "a", "dict"], "ReflowManager HTTP error:"),
        ],
    )
    def test_a_refusal_without_a_text_reason(self, body, expected):
        ex, _ = _executor(lambda r: httpx.Response(422, json=body))

        status = ex.execute(PIPELINE, {}, execution_id="e")

        assert (status.error_message or "").startswith(expected)

    def test_a_refusal_is_logged_without_what_was_sent(self, caplog):
        # An older manager refuses the field and quotes it.
        item = {"loc": ["body", "reason"], "msg": "Extra inputs", "input": "for Dana"}
        ex, _ = _executor(lambda r: httpx.Response(422, json={"detail": [item]}))

        status = ex.execute(PIPELINE, {}, execution_id="e", reason="for Dana")

        assert "Extra inputs" in caplog.text and "Dana" not in caplog.text
        assert "Dana" not in (status.error_message or "")

    def test_a_refusal_that_is_not_json_keeps_the_http_error(self):
        ex, _ = _executor(lambda r: httpx.Response(400, text="<html>bad</html>"))

        status = ex.execute(PIPELINE, {}, execution_id="e")

        assert (status.error_message or "").startswith("ReflowManager HTTP error:")
        assert "rejected" not in status.metadata

    def test_timeout_without_an_answer_from_the_manager_is_reported_as_unknown(self):
        def timeout(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out", request=request)

        ex, requests = _executor(timeout)
        status = ex.execute(PIPELINE, {}, execution_id="e9")

        assert status.state == ExecutionState.FAILED
        assert (status.error_message or "").startswith("ReflowManager HTTP error: timed out;")
        assert "GET /executions/e9/status" in (status.error_message or "")
        assert status.metadata["upstream_error"] and status.metadata["outcome_unknown"]
        assert [r.method for r in requests] == ["POST", "GET"]

    @pytest.mark.parametrize(
        "error",
        [
            lambda r: httpx.ReadTimeout("timed out", request=r),
            lambda r: httpx.RemoteProtocolError("connection dropped", request=r),
            lambda r: httpx.Response(502, text="bad gateway"),
        ],
        ids=["read-timeout", "dropped", "502"],
    )
    def test_a_run_the_manager_did_accept_is_not_reported_failed(self, error):
        """F6: /run timed out (or the proxy answered 5xx) after the manager committed
        the execution. Reporting it failed made callers retry and run it twice."""

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                assert request.url.path == "/executions/e1/stats"
                return httpx.Response(200, json={"execution_id": "e1"})
            result = error(request)
            if isinstance(result, Exception):
                raise result
            return result

        ex, _ = _executor(handler)
        status = ex.execute(PIPELINE, {}, execution_id="e1")

        assert status.state == ExecutionState.RUNNING
        assert status.error_message is None
        assert status.metadata["confirmed_after_error"]

    def test_a_run_the_manager_does_not_have_is_failed(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                return httpx.Response(404, json={"detail": "not found"})
            raise httpx.ReadTimeout("timed out", request=request)

        ex, _ = _executor(handler)
        status = ex.execute(PIPELINE, {}, execution_id="e2")

        assert status.state == ExecutionState.FAILED
        assert status.error_message == "ReflowManager HTTP error: timed out"
        assert "outcome_unknown" not in status.metadata

    def test_a_connection_never_made_is_not_probed(self):
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        ex, requests = _executor(handler)
        status = ex.execute(PIPELINE, {}, execution_id="e3")

        assert status.state == ExecutionState.FAILED
        assert [r.method for r in requests] == ["POST"]

    def test_a_4xx_is_not_probed(self):
        ex, requests = _executor(lambda r: httpx.Response(422, json={"detail": "bad"}))
        ex.execute(PIPELINE, {}, execution_id="e4")
        assert [r.method for r in requests] == ["POST"]

    def test_unreachable_manager_fails_the_execution(self):
        def refused(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        ex, _ = _executor(refused)
        status = ex.execute(PIPELINE, {})

        assert status.state == ExecutionState.FAILED
        assert "connection refused" in (status.error_message or "")

    def test_non_json_body_fails_the_execution(self):
        ex, _ = _executor(lambda r: httpx.Response(200, text="<html>proxy</html>"))
        status = ex.execute(PIPELINE, {})

        assert status.state == ExecutionState.FAILED
        assert (status.error_message or "").startswith("Failed to run pipeline:")

    def test_unserialisable_params_fail_instead_of_raising(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={}))
        status = ex.execute(PIPELINE, {"bad": object()})

        assert status.state == ExecutionState.FAILED
        assert (status.error_message or "").startswith("Failed to run pipeline:")
        assert requests == []


class TestClient:
    def test_client_is_created_once_with_the_timeout(self):
        ex = DistributedExecutor(timeout=12.5)
        client = ex._get_client()
        try:
            assert ex._get_client() is client
            assert client.timeout.read == 12.5
        finally:
            ex.close()

    def test_close_is_idempotent_and_a_new_client_follows(self):
        ex = DistributedExecutor()
        first = ex._get_client()
        ex.close()
        ex.close()
        assert first.is_closed
        second = ex._get_client()
        assert second is not first
        ex.close()


class TestDefaults:
    def test_defaults(self):
        ex = DistributedExecutor()
        assert (ex.reflow_manager_url, ex.timeout) == (
            "http://localhost:8001",
            30.0,
        )


def test_status_payload_shape_is_stable() -> None:
    """Guard the request body keys the manager's /run route reads."""
    ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))
    ex.execute(PIPELINE, {"a": 1}, execution_id="x")
    body: Dict[str, Any] = json.loads(requests[0].content)
    assert set(body) == {
        "pipeline_name",
        "runtime_params",
        "execution_id",
        "rate_limit",
        "record_rate_limit",
        "mode",
    }
