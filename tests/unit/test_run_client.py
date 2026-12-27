"""RunClient: handing /run to the ReflowManager over a mocked HTTP
transport (httpx.MockTransport)."""

import json
import uuid
from typing import Any, Callable, Dict, List

import httpx
import pytest

from reflowfy.store.states import ExecutionState
from reflowfy.api.run_client import AcceptedRun, ManagerFailed, RunClient, RunRefused

PIPELINE = "orders"


def _executor(
    handler: Callable[[httpx.Request], httpx.Response], manager_url: str = "http://manager:8001"
) -> "tuple[RunClient, List[httpx.Request]]":
    requests: List[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return handler(request)

    ex = RunClient(manager_url)
    ex._client = httpx.Client(transport=httpx.MockTransport(record))
    return ex, requests


class TestExecute:
    def test_success_forwards_the_run_and_reports_it_accepted(self):
        ex, requests = _executor(
            lambda r: httpx.Response(200, json={"status": "accepted"}),
            manager_url="http://manager:8001/",
        )

        run = ex.start(
            PIPELINE,
            {"env": "prod"},
            execution_id="exec-1",
            rate_limit=600.0,
            mode="local",
        )

        assert run == AcceptedRun("exec-1", "orders", "http://manager:8001")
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
        ex.start(PIPELINE, {}, record_rate_limit=120.0)
        assert json.loads(requests[0].content)["record_rate_limit"] == 120.0

    def test_the_reason_is_sent_only_when_there_is_one(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))
        ex.start(PIPELINE, {}, reason="audit")
        ex.start(PIPELINE, {})
        assert json.loads(requests[0].content)["reason"] == "audit"
        assert "reason" not in json.loads(requests[1].content)

    def test_execution_id_is_generated_when_omitted(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))

        run = ex.start(PIPELINE, {})

        uuid.UUID(run.execution_id)  # a valid uuid
        assert json.loads(requests[0].content)["execution_id"] == run.execution_id
        assert json.loads(requests[0].content)["rate_limit"] is None
        # No mode named: the manager's EXECUTION_MODE decides.
        assert json.loads(requests[0].content)["mode"] is None

    def test_the_mode_the_manager_answers_is_kept_on_the_status(self):
        ex, requests = _executor(
            lambda r: httpx.Response(200, json={"status": "accepted", "mode": "local"})
        )

        run = ex.start(PIPELINE, {})

        assert run.mode == "local"
        assert json.loads(requests[0].content)["mode"] is None

    def test_a_named_mode_is_sent_and_an_answer_without_one_adds_none(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))

        run = ex.start(PIPELINE, {}, mode="distributed")

        assert json.loads(requests[0].content)["mode"] == "distributed"
        assert run.mode is None

    def test_an_empty_answer_is_an_accepted_run(self):
        ex, _ = _executor(lambda r: httpx.Response(200, json={}))
        assert ex.start(PIPELINE, {}).state == ExecutionState.RUNNING

    @pytest.mark.parametrize("code", [500, 503])
    def test_error_status_fails_the_execution(self, code):
        ex, _ = _executor(lambda r: httpx.Response(code, json={"detail": "nope"}))

        with pytest.raises(ManagerFailed, match="^ReflowManager HTTP error:") as failed:
            ex.start(PIPELINE, {}, execution_id="e")

        assert str(code) in str(failed.value)

    @pytest.mark.parametrize("code", [400, 404, 422])
    def test_a_refusal_carries_the_managers_reason_not_its_address(self, code):
        reason = "Invalid parameters: Parameter 'records' must not be empty"
        ex, _ = _executor(lambda r: httpx.Response(code, json={"detail": reason}))

        with pytest.raises(RunRefused) as refused:
            ex.start(PIPELINE, {}, execution_id="e")

        assert str(refused.value) == reason
        assert refused.value.execution_id is None

    @pytest.mark.parametrize("code", [401, 403])
    def test_the_manager_refusing_the_apis_token_is_an_upstream_error(self, code):
        # It was a 422 telling a caller whose token the API had accepted to send one.
        ex, requests = _executor(
            lambda r: httpx.Response(code, json={"detail": "invalid bearer token"})
        )

        with pytest.raises(ManagerFailed) as failed:  # the API answers 502
            ex.start(PIPELINE, {}, execution_id="e")

        assert str(failed.value) == (
            f"The manager refused the API's token (HTTP {code}): set the same "
            "REFLOWFY_API_TOKEN on the API and the manager"
        )
        assert [r.method for r in requests] == ["POST"]  # nothing was created to ask about
        assert failed.value.execution_id is None  # so the 502 names none

    @pytest.mark.parametrize(
        ("body", "expected"),
        [
            ({"detail": [{"loc": ["body", "x"], "msg": "extra"}]}, '[{"loc": ["body", "x"]'),
            ({"detail": {"loc": "x"}}, '{"loc": "x"}'),
        ],
    )
    def test_a_refusal_without_a_text_reason(self, body, expected):
        ex, _ = _executor(lambda r: httpx.Response(422, json=body))

        with pytest.raises(RunRefused) as refused:
            ex.start(PIPELINE, {}, execution_id="e")

        assert str(refused.value).startswith(expected)

    def test_a_refusal_is_logged_without_what_was_sent(self, caplog):
        # An older manager refuses the field and quotes it.
        item = {"loc": ["body", "reason"], "msg": "Extra inputs", "input": "for Dana"}
        ex, _ = _executor(lambda r: httpx.Response(422, json={"detail": [item]}))

        with pytest.raises(RunRefused) as refused:
            ex.start(PIPELINE, {}, execution_id="e", reason="for Dana")

        assert {r.name for r in caplog.records} == {"reflowfy.execution.distributed_executor"}
        assert "Extra inputs" in caplog.text and "Dana" not in caplog.text
        assert "Dana" not in str(refused.value)

    def test_timeout_without_an_answer_from_the_manager_is_reported_as_unknown(self):
        def timeout(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out", request=request)

        ex, requests = _executor(timeout)
        with pytest.raises(ManagerFailed, match="^ReflowManager HTTP error: timed out;") as failed:
            ex.start(PIPELINE, {}, execution_id="e9")

        assert "GET /executions/e9/status" in str(failed.value)
        assert failed.value.execution_id == "e9"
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
        run = ex.start(PIPELINE, {}, execution_id="e1")

        assert run.state == ExecutionState.RUNNING
        assert run.confirmed_after_error

    @pytest.mark.parametrize("mode", ["local", None])
    def test_a_confirmed_run_has_the_mode_the_manager_says(self, mode):
        """It was thrown away, and the API answered "distributed" for a local run."""

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                return httpx.Response(200, json={"execution_id": "e1", "mode": mode})
            raise httpx.ReadTimeout("timed out", request=request)

        ex, _ = _executor(handler)
        assert ex.start(PIPELINE, {}).mode == mode

    @pytest.mark.parametrize("page", ["<html>a proxy's page</html>", "[1]", '"ok"', "null"])
    def test_an_answer_that_is_not_the_managers_confirms_nothing(self, page):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                return httpx.Response(200, text=page)
            raise httpx.ReadTimeout("timed out", request=request)

        ex, _ = _executor(handler)
        with pytest.raises(ManagerFailed, match="could not be asked"):
            ex.start(PIPELINE, {})

    def test_the_log_does_not_call_a_local_run_distributed(self, caplog):
        ex, _ = _executor(lambda r: httpx.Response(200, json={"mode": "local"}))
        with caplog.at_level("INFO", logger="reflowfy.execution.distributed_executor"):
            ex.start(PIPELINE, {}, execution_id="e1", mode="local")
        assert "Sending execution e1 to the manager" in caplog.text
        assert "distributed execution" not in caplog.text

    def test_a_run_the_manager_does_not_have_is_failed(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                return httpx.Response(404, json={"detail": "not found"})
            raise httpx.ReadTimeout("timed out", request=request)

        ex, _ = _executor(handler)
        with pytest.raises(ManagerFailed) as failed:
            ex.start(PIPELINE, {}, execution_id="e2")

        assert str(failed.value) == "ReflowManager HTTP error: timed out"
        assert failed.value.execution_id is None

    def test_a_connection_never_made_is_not_probed(self):
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        ex, requests = _executor(handler)
        with pytest.raises(ManagerFailed):
            ex.start(PIPELINE, {}, execution_id="e3")

        assert [r.method for r in requests] == ["POST"]

    def test_a_4xx_is_not_probed(self):
        ex, requests = _executor(lambda r: httpx.Response(422, json={"detail": "bad"}))
        with pytest.raises(RunRefused):
            ex.start(PIPELINE, {}, execution_id="e4")
        assert [r.method for r in requests] == ["POST"]

    def test_unreachable_manager_fails_the_execution(self):
        def refused(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        ex, _ = _executor(refused)
        with pytest.raises(ManagerFailed, match="connection refused"):
            ex.start(PIPELINE, {})

    @pytest.mark.parametrize(
        "answer",
        [
            httpx.Response(200, text="<html>proxy</html>"),
            httpx.Response(200, json=["not", "the manager"]),
            httpx.Response(301, headers={"location": "https://login.example"}),
            httpx.Response(302, json={"mode": "local"}),
            httpx.Response(400, text="<html>bad</html>"),
            httpx.Response(404, text="<html>nginx</html>"),
            httpx.Response(405, json={"message": "Method Not Allowed"}),
            httpx.Response(422, json=["not", "a", "dict"]),
        ],
        ids=["html", "list", "redirect", "redirect-json", "400", "404", "405-json", "422-list"],
    )
    def test_an_answer_that_is_not_the_managers_is_an_upstream_error(self, answer, caplog):
        ex, requests = _executor(lambda r: answer)
        with pytest.raises(ManagerFailed, match="check REFLOW_MANAGER_URL") as failed:
            ex.start(PIPELINE, {}, execution_id="e5")
        assert f"HTTP {answer.status_code}" in str(failed.value)
        assert "://" not in str(failed.value)  # the manager's internal address
        # Behind a page with a 200 the manager may have taken it; the others refused it.
        assert failed.value.execution_id == ("e5" if answer.is_success else None)
        assert [r.method for r in requests] == ["POST"]
        line = [r for r in caplog.records if r.levelname == "ERROR"][-1]
        assert (line.event, line.http_status) == ("execution_submit_error", answer.status_code)

    def test_unserialisable_params_fail_instead_of_raising(self):
        ex, requests = _executor(lambda r: httpx.Response(200, json={}))
        with pytest.raises(RunRefused, match="^Failed to run pipeline:"):
            ex.start(PIPELINE, {"bad": object()})
        assert requests == []


class TestClient:
    def test_client_is_created_once_with_the_timeout(self):
        ex = RunClient("http://manager", timeout=12.5)
        client = ex._get_client()
        try:
            assert ex._get_client() is client
            assert client.timeout.read == 12.5
        finally:
            ex.close()

    def test_close_is_idempotent_and_a_new_client_follows(self):
        ex = RunClient("http://manager")
        first = ex._get_client()
        ex.close()
        ex.close()
        assert first.is_closed
        second = ex._get_client()
        assert second is not first
        ex.close()


def test_the_default_timeout():
    assert RunClient("http://manager").timeout == 30.0


@pytest.mark.parametrize(
    ("run", "metadata"),
    [
        (
            AcceptedRun("e", "orders", "http://m", mode="local"),
            {"jobs_dispatched": 0, "mode": "local", "reflow_manager_url": "http://m"},
        ),
        (
            AcceptedRun("e", "orders", "http://m", confirmed_after_error="ReadTimeout"),
            {"reflow_manager_url": "http://m", "confirmed_after_error": "ReadTimeout"},
        ),
    ],
)
def test_the_status_of_an_accepted_run_keeps_every_key(run, metadata):
    """It is the ``status`` of the API's public answer."""
    assert run.to_dict() == {
        "execution_id": "e",
        "pipeline_name": "orders",
        "state": "running",
        "total_jobs": 0,
        "completed_jobs": 0,
        "failed_jobs": 0,
        "retry_count": 0,
        "success_rate": 0.0,
        "error_message": None,
        "metadata": metadata,
    }


def test_status_payload_shape_is_stable() -> None:
    """Guard the request body keys the manager's /run route reads."""
    ex, requests = _executor(lambda r: httpx.Response(200, json={"status": "accepted"}))
    ex.start(PIPELINE, {"a": 1}, execution_id="x")
    body: Dict[str, Any] = json.loads(requests[0].content)
    assert set(body) == {
        "pipeline_name",
        "runtime_params",
        "execution_id",
        "rate_limit",
        "record_rate_limit",
        "mode",
    }
