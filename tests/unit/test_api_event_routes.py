"""The public API's `GET /events` (api/event_routes.py): the manager's stream passed on as it
comes, with the token; a manager that cannot give one is a 502."""

import logging
from typing import Any, AsyncIterator, Callable, List

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from reflowfy.api import event_routes

_REAL_CLIENT = httpx.AsyncClient  # before any test patches it


class _Body(httpx.AsyncByteStream):
    def __init__(self, *chunks: bytes, error: Any = None):
        self.chunks, self.error, self.closed = chunks, error, False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self.chunks:
            yield chunk
        if self.error is not None:
            raise self.error

    async def aclose(self) -> None:
        self.closed = True


@pytest.fixture
def client(monkeypatch) -> TestClient:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    monkeypatch.setenv("REFLOW_MANAGER_URL", "http://manager")
    monkeypatch.setenv("REFLOWFY_API_TOKEN", "tok")
    app = FastAPI()
    app.include_router(event_routes.router)
    return TestClient(app)


def _manager(monkeypatch, handler: Callable[[httpx.Request], httpx.Response]) -> List[Any]:
    sent: List[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return handler(request)

    monkeypatch.setattr(
        event_routes.httpx,
        "AsyncClient",
        lambda **kw: _REAL_CLIENT(transport=httpx.MockTransport(record), **kw),
    )
    return sent


def test_the_stream_is_passed_on_with_the_token(client, monkeypatch):
    body = _Body(b": open\n\n", b"event: executions\ndata: []\n\n")
    sent = _manager(monkeypatch, lambda request: httpx.Response(200, stream=body))

    answer = client.get("/events", params={"execution": "a b"})

    assert answer.content == b": open\n\nevent: executions\ndata: []\n\n"
    assert answer.headers["content-type"].startswith("text/event-stream")
    assert answer.headers["cache-control"] == "no-store"
    assert answer.headers["x-accel-buffering"] == "no"
    (request,) = sent
    assert (request.url.path, dict(request.url.params)) == ("/events", {"execution": "a b"})
    assert request.headers["authorization"] == "Bearer tok"
    assert body.closed


def test_without_an_execution_none_is_asked_for(client, monkeypatch):
    sent = _manager(monkeypatch, lambda request: httpx.Response(200, stream=_Body()))
    assert client.get("/events").status_code == 200
    assert dict(sent[0].url.params) == {}


def test_where_to_go_on_from_is_passed_on(client, monkeypatch):
    sent = _manager(monkeypatch, lambda request: httpx.Response(200, stream=_Body()))
    assert client.get("/events", params={"execution": "e", "after": "f00.12"}).status_code == 200
    assert dict(sent[0].url.params) == {"execution": "e", "after": "f00.12"}
    assert client.get("/events", params={"after": "9" * 65}).status_code == 422


def test_a_stream_that_breaks_off_just_ends(client, monkeypatch, caplog):
    body = _Body(b": open\n\n", error=httpx.ReadTimeout("quiet"))
    _manager(monkeypatch, lambda request: httpx.Response(200, stream=body))
    with caplog.at_level(logging.INFO, logger="reflowfy"):
        assert client.get("/events").content == b": open\n\n"
    (line,) = [r for r in caplog.records if getattr(r, "event", "") == "live_stream_lost"]
    assert getattr(line, "error_type") == "ReadTimeout"
    assert body.closed


def _refuses(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("no route to http://manager")


@pytest.mark.parametrize(
    "handler, reason",
    [(lambda request: httpx.Response(404), "HTTP 404"), (_refuses, "ConnectError")],
)
def test_no_stream_from_the_manager_is_a_502(client, monkeypatch, caplog, handler, reason):
    _manager(monkeypatch, handler)
    with caplog.at_level(logging.WARNING, logger="reflowfy"):
        answer = client.get("/events")
    assert (answer.status_code, answer.json()) == (502, {"error": "Live updates are unavailable"})
    (line,) = [r for r in caplog.records if getattr(r, "event", "") == "live_stream_unavailable"]
    assert getattr(line, "reason") == reason
