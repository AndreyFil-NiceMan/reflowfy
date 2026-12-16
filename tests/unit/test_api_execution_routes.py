"""The public API's `PATCH /executions/{id}/rate-limit` (api/execution_routes.py): forwarded
to the manager with the token; 404/409/422 passed on, anything else a 502."""

import json
import logging
from typing import Any, Callable, Iterator, List

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from reflowfy.api import app as api_app
from reflowfy.api import execution_routes

Handler = Callable[[httpx.Request], httpx.Response]
_REAL_CLIENT = httpx.AsyncClient  # before any test patches it


@pytest.fixture
def client() -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(execution_routes.router)
    yield TestClient(app)


@pytest.fixture
def sent(monkeypatch) -> List[httpx.Request]:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    monkeypatch.setenv("REFLOW_MANAGER_URL", "http://manager")
    monkeypatch.setenv("REFLOWFY_API_TOKEN", "tok")
    return []


def _manager(monkeypatch, sent: List[httpx.Request], handler: Handler) -> None:
    def record(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return handler(request)

    monkeypatch.setattr(
        execution_routes.httpx,
        "AsyncClient",
        lambda **kw: _REAL_CLIENT(transport=httpx.MockTransport(record), **kw),
    )


def test_a_rate_change_is_forwarded_with_only_the_fields_given(client, monkeypatch, sent):
    answer: Any = {"changed": ["record_rate_limit"]}
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=answer))

    response = client.patch("/executions/a%20b/rate-limit", json={"record_rate_limit": 0})

    assert (response.status_code, response.json()) == (200, answer)
    (request,) = sent
    assert (request.method, request.url.raw_path) == ("PATCH", b"/executions/a%20b/rate-limit")
    assert json.loads(request.content) == {"record_rate_limit": 0}
    assert request.headers["authorization"] == "Bearer tok"


@pytest.mark.parametrize("status_code", [404, 409, 422])
def test_the_managers_refusals_are_passed_on(client, monkeypatch, sent, status_code):
    detail = {"detail": "no"}
    _manager(monkeypatch, sent, lambda request: httpx.Response(status_code, json=detail))
    response = client.patch("/executions/e/rate-limit", json={"rate_limit": 5})
    assert (response.status_code, response.json()) == (status_code, detail)


def test_a_negative_rate_is_refused_before_the_manager(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json={}))
    assert client.patch("/executions/e/rate-limit", json={"rate_limit": -1}).status_code == 422
    assert sent == []


def test_a_manager_that_fails_or_cannot_be_reached_is_a_502(client, monkeypatch, sent, caplog):
    _manager(monkeypatch, sent, lambda request: httpx.Response(500, json={}))
    assert client.patch("/executions/e/rate-limit", json={"rate_limit": 5}).status_code == 502

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    _manager(monkeypatch, sent, unreachable)
    response = client.patch("/executions/e/rate-limit", json={"rate_limit": 5})
    assert (response.status_code, response.json()) == (502, {"error": "Executions are unavailable"})
    events = [getattr(r, "event", None) for r in caplog.records]
    assert events.count("execution_manager_unreachable") == 2


def test_the_api_app_serves_the_route():
    paths = {getattr(route, "path", "") for route in api_app.create_app().routes}
    assert "/executions/{execution_id}/rate-limit" in paths
