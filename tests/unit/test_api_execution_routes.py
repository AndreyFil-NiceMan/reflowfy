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
from reflowfy.api import execution_routes, manager_client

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
        manager_client.httpx,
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


@pytest.mark.parametrize(
    "body", [{"rate_limit": True}, {"record_rate_limit": False}, {"rate_limit": "60"}]
)
def test_a_rate_that_is_not_a_number_is_refused_before_the_manager(client, monkeypatch, sent, body):
    # pydantic's lax mode read `true` as 1.0 and "60" as 60.0: a bool became a rate.
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json={}))
    assert client.patch("/executions/e/rate-limit", json=body).status_code == 422
    assert sent == []


def test_the_managers_request_models_take_numbers_only():
    from pydantic import ValidationError

    from reflowfy.contracts.requests import ChangeRateLimits
    from reflowfy.reflow_manager.schemas import RunPipelineRequest

    assert ChangeRateLimits(rate_limit=5, record_rate_limit=2.5).rate_limit == 5.0
    assert RunPipelineRequest(pipeline_name="p", rate_limit=30).rate_limit == 30.0
    for model, body in [
        (ChangeRateLimits, '{"rate_limit": true}'),
        (RunPipelineRequest, '{"pipeline_name": "p", "record_rate_limit": false}'),
        (RunPipelineRequest, '{"pipeline_name": "p", "rate_limit": "30"}'),
    ]:
        with pytest.raises(ValidationError):
            model.model_validate_json(body)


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


def test_a_misspelt_rate_is_refused_before_the_manager(client, monkeypatch, sent):
    # It used to be dropped: the manager got {} (or only the other rate) and changed nothing.
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json={}))
    response = client.patch(
        "/executions/e/rate-limit", json={"rate_limit": 5, "record_rate_limt": 60}
    )
    assert response.status_code == 422, response.text
    (error,) = response.json()["detail"]
    assert (error["type"], error["loc"]) == ("extra_forbidden", ["body", "record_rate_limt"])
    assert sent == []


# ----- GET /executions ----------------------------------------------------------------


def test_the_list_is_forwarded_with_its_filters_and_paging(client, monkeypatch, sent):
    rows: Any = [{"execution_id": "e2", "state": "failed"}, {"execution_id": "e1"}]
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=rows))

    response = client.get(
        "/executions",
        params={
            "pipeline": ["orders", "refunds"],
            "state": "failed",
            "jobs": "failed,none",
            "id": "e",
            "limit": 5,
            "offset": 10,
        },
    )

    assert (response.status_code, response.json()) == (200, rows)
    (request,) = sent
    assert (request.method, request.url.path) == ("GET", "/executions")
    assert request.url.params.get_list("pipeline") == ["orders", "refunds"]
    assert {k: v for k, v in request.url.params.items() if k != "pipeline"} == {
        "limit": "5",
        "offset": "10",
        "state": "failed",
        "jobs": "failed,none",
        "id": "e",
    }
    assert request.headers["authorization"] == "Bearer tok"


def test_the_list_forwards_the_time_range_and_the_cursor(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=[]))

    response = client.get(
        "/executions",
        params={
            "state": "failed,running",
            "triggered_by": "schedule,dlq",
            "since": "2026-12-01T10:00:00+02:00",
            "until": "2026-12-02T00:00:00",
            "active_since": "2026-12-01T12:00:00",
            "before": "e9",
        },
    )

    assert response.status_code == 200, response.text
    assert dict(sent[0].url.params) == {
        "limit": "50",
        "offset": "0",
        "state": "failed,running",
        "triggered_by": "schedule,dlq",
        "since": "2026-12-01T10:00:00+02:00",  # the offset reaches the manager, which converts it
        "until": "2026-12-02T00:00:00",
        "active_since": "2026-12-01T12:00:00",
        "before": "e9",
    }


def test_the_list_asks_for_the_newest_of_each_pipeline(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=[]))
    assert client.get("/executions", params={"latest": True}).status_code == 200
    assert client.get("/executions", params={"latest": False}).status_code == 200
    assert [request.url.params.get("latest") for request in sent] == ["true", None]


def test_a_time_that_is_not_one_is_refused_before_the_manager(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=[]))
    assert client.get("/executions", params={"since": "yesterday"}).status_code == 422
    assert sent == []


def test_the_list_without_filters_sends_only_the_paging(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=[]))
    assert client.get("/executions").json() == []
    assert dict(sent[0].url.params) == {
        "limit": "50",
        "offset": "0",
    }


def test_the_counts_are_forwarded_with_every_pipeline(client, monkeypatch, sent):
    counts = {"total": 3, "pipelines": {"orders": 3}, "states": {}, "triggers": {}, "jobs": {}}
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=counts))
    app = TestClient(api_app.create_app(), headers={"Authorization": "Bearer tok"})
    for route in ("/executions/counts", "/analytics/executions/counts"):
        response = app.get(route, params={"pipeline": ["orders", "refunds"], "jobs": "none"})
        assert (response.status_code, response.json()) == (200, counts)
        assert sent[-1].url.path == route
        assert sent[-1].url.params.get_list("pipeline") == ["orders", "refunds"]


def test_a_page_in_another_order_is_forwarded(client, monkeypatch, sent):
    page = {"items": [{"execution_id": "e1"}], "next_cursor": "abc"}
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=page))
    app = TestClient(api_app.create_app(), headers={"Authorization": "Bearer tok"})
    asked = {"sort": "jobs", "order": "asc", "cursor": "xyz"}
    response = app.get("/executions/page", params=asked)
    assert (response.status_code, response.json()) == (200, page)
    assert sent[-1].url.path == "/executions/page" and dict(sent[-1].url.params) == asked


@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 501}, {"offset": -1}])
def test_list_paging_out_of_range_is_refused_before_the_manager(client, monkeypatch, sent, params):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=[]))
    assert client.get("/executions", params=params).status_code == 422
    assert sent == []


def test_the_managers_422_on_the_list_is_passed_on(client, monkeypatch, sent):
    detail = {"detail": "Unknown state 'done': one of cancelled, completed"}
    _manager(monkeypatch, sent, lambda request: httpx.Response(422, json=detail))
    response = client.get("/executions", params={"state": "done"})
    assert (response.status_code, response.json()) == (422, detail)


@pytest.mark.parametrize("status_code", [401, 404, 500, 503])
def test_any_other_answer_to_the_list_is_a_502(client, monkeypatch, sent, caplog, status_code):
    _manager(monkeypatch, sent, lambda request: httpx.Response(status_code, json={}))

    response = client.get("/executions")

    assert (response.status_code, response.json()) == (502, {"error": "Executions are unavailable"})
    (record,) = [
        r for r in caplog.records if getattr(r, "event", None) == "execution_manager_unreachable"
    ]
    assert (getattr(record, "route"), getattr(record, "status_code")) == (
        "/executions",
        status_code,
    )


def test_an_unreachable_manager_for_the_list_is_a_502(client, monkeypatch, sent, caplog):
    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    _manager(monkeypatch, sent, unreachable)

    response = client.get("/executions")

    assert (response.status_code, response.json()) == (502, {"error": "Executions are unavailable"})
    (record,) = [
        r for r in caplog.records if getattr(r, "event", None) == "execution_manager_unreachable"
    ]
    assert getattr(record, "route") == "/executions"
    assert "ConnectError" in record.getMessage()


def test_the_api_app_serves_the_list():
    paths = {getattr(route, "path", "") for route in api_app.create_app().routes}
    assert "/executions" in paths


# ----- errors and retry-failed: a failed run's error_message points at /errors, which the
# public API answered 404 (the manager served it alone).


def test_errors_are_forwarded(client, monkeypatch, sent):
    rows: Any = [{"job_id": "j", "error_message": "boom"}]
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=rows))

    response = client.get("/executions/e%201/errors")

    assert (response.status_code, response.json()) == (200, rows)
    (request,) = sent
    assert request.method == "GET"
    assert request.url.raw_path == b"/executions/e%201/errors?limit=1000&offset=0"
    assert request.headers["authorization"] == "Bearer tok"
    assert client.get("/executions/e/errors?limit=1001").status_code == 422


def test_pages_of_errors_are_forwarded(client, monkeypatch, sent):
    page: Any = {"items": [], "next_cursor": None}
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=page))

    assert client.get("/executions/e%201/errors/page").json() == page
    assert client.get("/executions/e/errors/page?limit=5&cursor=abc").json() == page

    first, second = sent
    assert first.url.raw_path == b"/executions/e%201/errors/page?limit=100"
    assert dict(second.url.params) == {"limit": "5", "cursor": "abc"}


def test_errors_grouping_is_forwarded(client, monkeypatch, sent):
    groups: Any = [{"error_type": "KeyError", "count": 2}]
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=groups))

    response = client.get("/executions/e/errors", params={"group": "error_type"})

    assert (response.status_code, response.json()) == (200, groups)
    (request,) = sent
    assert request.url.params["group"] == "error_type"
    assert client.get("/executions/e/errors", params={"group": "pipeline"}).status_code == 422


def test_retry_failed_is_forwarded_with_its_filter(client, monkeypatch, sent):
    answer: Any = {"requeued": 2}
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json=answer))

    response = client.post("/executions/e/retry-failed", params={"error_contains": "Time out"})
    assert (response.status_code, response.json()) == (200, answer)
    assert client.post("/executions/e/retry-failed").status_code == 200

    first, second = sent
    assert (first.method, first.url.path) == ("POST", "/executions/e/retry-failed")
    assert first.url.params["error_contains"] == "Time out"
    assert "error_contains" not in second.url.params


@pytest.mark.parametrize("error_type", ["KeyError", ""])  # "": the group without a type
def test_retry_failed_forwards_the_error_type(client, monkeypatch, sent, error_type):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json={"requeued": 1}))

    response = client.post("/executions/e/retry-failed", params={"error_type": error_type})

    assert response.status_code == 200
    (request,) = sent
    assert dict(request.url.params.multi_items()) == {"error_type": error_type}


def test_retry_failed_forwards_force_only_when_asked(client, monkeypatch, sent):
    _manager(monkeypatch, sent, lambda request: httpx.Response(200, json={"requeued": 1}))

    assert client.post("/executions/e/retry-failed", params={"force": "true"}).status_code == 200
    assert client.post("/executions/e/retry-failed", params={"force": "false"}).status_code == 200

    forced, plain = sent
    assert dict(forced.url.params) == {"force": "true"}
    assert "force" not in plain.url.params


@pytest.mark.parametrize(
    "method, path, status_code, passed_on",
    [
        ("get", "/executions/e/errors", 404, True),
        ("get", "/executions/e/errors", 409, False),
        ("post", "/executions/e/retry-failed", 404, True),
        ("post", "/executions/e/retry-failed", 409, True),
        ("post", "/executions/e/retry-failed", 500, False),
    ],
)
def test_errors_and_retry_pass_their_refusals_on_and_502_the_rest(
    client, monkeypatch, sent, caplog, method, path, status_code, passed_on
):
    detail = {"detail": "nope"}
    _manager(monkeypatch, sent, lambda request: httpx.Response(status_code, json=detail))

    response = getattr(client, method)(path)

    if passed_on:
        assert (response.status_code, response.json()) == (status_code, detail)
    else:
        assert response.status_code == 502
        (record,) = [
            r
            for r in caplog.records
            if getattr(r, "event", None) == "execution_manager_unreachable"
        ]
        assert "{execution_id}" in getattr(record, "route")  # the template, not the id


def test_the_api_app_serves_errors_and_retry_failed():
    paths = {getattr(route, "path", "") for route in api_app.create_app().routes}
    assert {"/executions/{execution_id}/errors", "/executions/{execution_id}/retry-failed"} <= paths


def test_the_log_of_a_refused_forward_names_the_route_never_the_path(
    client, monkeypatch, sent, caplog
):
    _manager(monkeypatch, sent, lambda request: httpx.Response(503, json={}))
    assert client.get("/executions/secret-id/errors").status_code == 502
    (record,) = [
        r for r in caplog.records if getattr(r, "event", "") == "execution_manager_unreachable"
    ]
    assert (record.name, record.route, record.status_code) == (
        "reflowfy.api.execution_routes",
        "/executions/{execution_id}/errors",
        503,
    )
    assert "secret-id" not in record.getMessage()
