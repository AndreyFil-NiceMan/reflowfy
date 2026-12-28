"""The public API forwards the UI's manager routes (api/manager_proxy.py)."""

import json
import logging
from typing import Callable, Iterator, List

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.routing import Route

import reflowfy.reflow_manager.app as manager_app
from reflowfy.api import app as api_app
from reflowfy.api import manager_client, manager_proxy

Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def client() -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(manager_proxy.router)
    yield TestClient(app)


@pytest.fixture
def sent(monkeypatch) -> List[httpx.Request]:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    monkeypatch.setenv("REFLOW_MANAGER_URL", "http://manager")
    monkeypatch.setenv("REFLOWFY_API_TOKEN", "tok")
    return []


def _manager(monkeypatch, sent: List[httpx.Request], handler: Handler) -> None:
    real = httpx.AsyncClient

    def record(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return handler(request)

    monkeypatch.setattr(
        manager_client.httpx,
        "AsyncClient",
        lambda **kw: real(transport=httpx.MockTransport(record), **kw),
    )


def test_every_forwarded_route_exists_on_the_manager_with_its_answer_model():
    """The list names manager routes: a typo or a removed route would be a 404 for the UI.
    Each carries that route's own ``response_model``, so what the API's OpenAPI document
    says it forwards is what the manager checks it answers."""
    served = {
        (method, route.path): getattr(route, "response_model", None)
        for route in manager_app.app.routes
        if isinstance(route, Route)
        for method in (route.methods or set())
    }
    missing = [(m, r) for m, r, _ in manager_proxy.FORWARDED if (m, r) not in served]
    assert missing == []
    other = [(m, r) for m, r, model in manager_proxy.FORWARDED if served[(m, r)] != model]
    assert other == []


def test_a_read_is_forwarded_with_its_query_and_the_token(client, monkeypatch, sent):
    # The execution list is execution_routes'; a jobs page is one of the proxy's routes.
    _manager(monkeypatch, sent, lambda r: httpx.Response(200, json=[]))

    response = client.get("/executions/e-1/jobs?state=failed&limit=5&offset=10")

    assert (response.status_code, response.json()) == (200, [])
    (request,) = sent
    assert (request.method, request.url.path) == ("GET", "/executions/e-1/jobs")
    assert dict(request.url.params) == {"state": "failed", "limit": "5", "offset": "10"}
    assert request.headers["authorization"] == "Bearer tok"


def test_the_counts_of_a_runs_jobs_are_forwarded_with_every_error_type(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda r: httpx.Response(200, json={"total": 0}))

    response = client.get(
        "/executions/e-1/jobs/counts?error_type=KeyError&error_type=&state=failed"
    )

    assert response.json() == {"total": 0}
    (request,) = sent
    assert request.url.path == "/executions/e-1/jobs/counts"
    assert request.url.params.multi_items() == [
        ("error_type", "KeyError"),
        ("error_type", ""),
        ("state", "failed"),
    ]
    # A route of its own, with its own answer: not the job whose ID is "counts".
    route = client.app.openapi()["paths"]["/executions/{execution_id}/jobs/counts"]["get"]
    answer = route["responses"]["200"]["content"]["application/json"]["schema"]
    assert answer["$ref"].endswith("/JobCounts")


def test_a_write_is_forwarded_with_its_body(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda r: httpx.Response(200, json={"state": "failed"}))

    response = client.patch(
        "/executions/e1/state", json={"state": "failed", "error_message": "stuck"}
    )

    assert response.json() == {"state": "failed"}
    (request,) = sent
    assert (request.method, request.url.path) == ("PATCH", "/executions/e1/state")
    assert json.loads(request.content) == {"state": "failed", "error_message": "stuck"}
    assert request.headers["content-type"] == "application/json"


def test_a_path_value_is_percent_encoded(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda r: httpx.Response(200, json={}))

    client.get("/stats/pipelines/a%20b%23x")

    (request,) = sent
    assert request.url.raw_path == b"/stats/pipelines/a%20b%23x"


@pytest.mark.parametrize("status", [400, 404, 409, 422])
def test_the_callers_mistakes_are_passed_on(client, monkeypatch, sent, status):
    _manager(monkeypatch, sent, lambda r: httpx.Response(status, json={"detail": "no"}))

    response = client.post("/executions/e1/cancel")

    assert (response.status_code, response.json()) == (status, {"detail": "no"})


def test_a_store_behind_the_manager_not_answering_is_passed_on(client, monkeypatch, sent):
    answer = {"detail": "ClickHouse did not answer (ConnectionError)"}
    _manager(monkeypatch, sent, lambda r: httpx.Response(503, json=answer))

    response = client.get("/analytics/overview?from=2026-12-01T00:00:00")

    assert (response.status_code, response.json()) == (503, answer)
    assert sent[0].url.raw_path == b"/analytics/overview?from=2026-12-01T00:00:00"


def test_a_manager_error_is_a_502_and_the_log_names_only_the_route(
    client, monkeypatch, sent, caplog
):
    _manager(monkeypatch, sent, lambda r: httpx.Response(500, text="boom"))

    with caplog.at_level(logging.WARNING, logger="reflowfy.api.manager_proxy"):
        response = client.get("/dlq/jobs/secret-job-id")

    assert (response.status_code, response.json()) == (
        502,
        {"error": "The manager is unavailable"},
    )
    (record,) = [r for r in caplog.records if getattr(r, "event", "") == "manager_proxy_failed"]
    assert (record.route, record.status_code) == ("/dlq/jobs/{job_id}", 500)
    assert "secret-job-id" not in record.getMessage()


def test_an_unreachable_manager_is_a_502(client, monkeypatch, sent, caplog):
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    _manager(monkeypatch, sent, refuse)

    with caplog.at_level(logging.WARNING, logger="reflowfy.api.manager_proxy"):
        response = client.get("/stats/overview")

    assert response.status_code == 502
    (record,) = [r for r in caplog.records if getattr(r, "event", "") == "manager_proxy_failed"]
    assert (record.route, record.status_code) == ("/stats/overview", None)
    assert "ConnectError" in record.getMessage()


def test_a_route_not_listed_is_not_forwarded(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda r: httpx.Response(200, json={}))

    assert client.post("/run", json={}).status_code == 404
    assert sent == []


def test_the_api_app_serves_the_forwarded_routes():
    paths = api_app.create_app().openapi()["paths"]
    served = {(method.upper(), path) for path, ops in paths.items() for method in ops}
    assert {(m, r) for m, r, _ in manager_proxy.FORWARDED} <= served
