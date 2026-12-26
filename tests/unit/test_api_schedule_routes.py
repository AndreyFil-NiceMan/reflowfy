"""The public API's `/schedules` routes (api/schedule_routes.py): forwarded to the manager."""

import json
import logging
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from reflowfy.api import app as api_app
from reflowfy.api import manager_client, schedule_routes

Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def client() -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(schedule_routes.router)
    yield TestClient(app)


@pytest.fixture
def sent(monkeypatch) -> List[httpx.Request]:
    """Requests the API sent to the manager; the manager answers with `answer`."""
    requests: List[httpx.Request] = []
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    monkeypatch.setenv("REFLOW_MANAGER_URL", "http://manager")
    monkeypatch.setenv("REFLOWFY_API_TOKEN", "tok")
    return requests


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


def _ok(body: Dict[str, Any]) -> Handler:
    return lambda request: httpx.Response(200, json=body)


@pytest.mark.parametrize(
    "path, manager_path",
    [
        ("/schedules", "/schedules"),
        ("/schedules/nightly", "/schedules/nightly"),
    ],
)
def test_reads_are_forwarded(client, monkeypatch, sent, path, manager_path):
    _manager(monkeypatch, sent, _ok({"schedules": []}))

    response = client.get(path)

    assert (response.status_code, response.json()) == (200, {"schedules": []})
    (request,) = sent
    assert (request.method, request.url.path) == ("GET", manager_path)
    assert request.headers["authorization"] == "Bearer tok"


def test_upcoming_is_forwarded_only_when_asked(client, monkeypatch, sent):
    _manager(monkeypatch, sent, _ok({"schedules": []}))

    client.get("/schedules", params={"upcoming": 3})
    client.get("/schedules")

    assert [dict(r.url.params) for r in sent] == [{"upcoming": "3"}, {}]
    assert client.get("/schedules", params={"upcoming": 21}).status_code == 422


@pytest.mark.parametrize(
    "path",
    [
        "/schedules/nightly/pause",
        "/schedules/nightly/resume",
        "/schedules/nightly/hourly/pause",
        "/schedules/nightly/hourly/resume",
    ],
)
def test_pause_and_resume_are_forwarded(client, monkeypatch, sent, path):
    answer = {"pipeline_name": "nightly", "changed": ["hourly"], "schedules": []}
    _manager(monkeypatch, sent, _ok(answer))

    response = client.post(path)

    assert (response.status_code, response.json()) == (200, answer)
    (request,) = sent
    assert (request.method, request.url.path) == ("POST", path)
    assert request.headers["authorization"] == "Bearer tok"


def test_the_pause_reason_reaches_the_manager(client, monkeypatch, sent):
    _manager(monkeypatch, sent, _ok({}))

    client.post("/schedules/nightly/pause", json={"reason": "db migration"})
    client.post("/schedules/nightly/hourly/pause")

    assert [json.loads(r.content) for r in sent] == [
        {"reason": "db migration"},
        {"reason": None},
    ]


def test_a_pause_with_a_misspelt_field_is_refused_before_the_manager(client, monkeypatch, sent):
    _manager(monkeypatch, sent, _ok({}))
    response = client.post("/schedules/nightly/pause", json={"reasn": "db migration"})
    assert response.status_code == 422, response.text
    assert response.json()["detail"][0]["type"] == "extra_forbidden"
    assert sent == []


def test_names_are_encoded_into_the_managers_url(client, monkeypatch, sent):
    """A `?` or `#` in a name must not end the manager's path."""
    _manager(monkeypatch, sent, _ok({}))

    client.post("/schedules/a%20b%3Fx/c%23d/pause")

    assert sent[0].url.raw_path == b"/schedules/a%20b%3Fx/c%23d/pause"


@pytest.mark.parametrize("status", [404, 422])
def test_a_404_or_422_from_the_manager_is_passed_on(client, monkeypatch, sent, status):
    _manager(monkeypatch, sent, lambda request: httpx.Response(status, json={"detail": "nope"}))

    response = client.post("/schedules/unknown/pause")

    assert (response.status_code, response.json()) == (status, {"detail": "nope"})


def test_a_manager_error_is_a_502(client, monkeypatch, sent, caplog):
    _manager(monkeypatch, sent, lambda request: httpx.Response(500, text="boom"))

    response = client.post("/schedules/nightly/resume")

    assert response.status_code == 502
    assert response.json() == {"error": "Schedules are unavailable"}
    (record,) = [
        r for r in caplog.records if r.__dict__.get("event") == "schedule_manager_unreachable"
    ]
    assert record.__dict__["status_code"] == 500
    assert record.__dict__["route"] == "/schedules/{pipeline_name}/resume"


def test_a_request_value_never_reaches_the_log(client, monkeypatch, sent, caplog):
    """The log names the route template, not the path: a name could carry a line break."""
    _manager(monkeypatch, sent, lambda request: httpx.Response(500, text="boom"))

    client.post("/schedules/evil%0Aforged/one%0Dtwo/pause", json={"reason": "r"})

    (record,) = [
        r for r in caplog.records if r.__dict__.get("event") == "schedule_manager_unreachable"
    ]
    assert record.__dict__["route"] == "/schedules/{pipeline_name}/{schedule_name}/pause"
    assert "forged" not in record.getMessage() and "path" not in record.__dict__


def test_an_unreachable_manager_is_a_502(client, monkeypatch, sent, caplog):
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    _manager(monkeypatch, sent, down)

    response = client.get("/schedules")

    assert response.status_code == 502
    (record,) = [
        r for r in caplog.records if r.__dict__.get("event") == "schedule_manager_unreachable"
    ]
    assert "ConnectError" in record.getMessage()


def test_the_api_app_serves_the_schedule_routes():
    paths = {getattr(route, "path", "") for route in api_app.create_app().routes}
    assert {
        "/schedules",
        "/schedules/{pipeline_name}",
        "/schedules/{pipeline_name}/pause",
        "/schedules/{pipeline_name}/resume",
        "/schedules/{pipeline_name}/{schedule_name:path}/pause",
        "/schedules/{pipeline_name}/{schedule_name:path}/resume",
    } <= paths
