"""Request values no store can hold are the caller's mistake: a 422, not a 500
(core/request_checks.py)."""

import logging
from typing import Any, Optional

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field
from sqlalchemy.exc import DataError

import reflowfy.api.app as api_app
import reflowfy.reflow_manager.app as manager_app
from reflowfy.core.request_checks import NulMiddleware, install_request_checks


class _Rate(BaseModel):
    rate: Optional[float] = Field(None, ge=0, allow_inf_nan=False, strict=True)


@pytest.fixture
def client(monkeypatch) -> TestClient:
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    app = FastAPI()
    install_request_checks(app)

    @app.patch("/rate")
    def rate(body: _Rate) -> Any:
        return {"rate": body.rate}

    @app.get("/refused/{item}")
    def refused(item: str) -> Any:
        if item == "late":
            raise OverflowError("date value out of range")
        raise DataError("SELECT secret-value", {}, Exception("secret-value"))

    return TestClient(app, raise_server_exceptions=False)


@pytest.mark.parametrize("number", ["1e999", "NaN", "-Infinity"])
def test_a_number_that_is_not_finite_is_a_422_that_quotes_it(client, number):
    answer = client.patch(
        "/rate", content=f'{{"rate": {number}}}', headers={"content-type": "application/json"}
    )
    assert answer.status_code == 422
    (error,) = answer.json()["detail"]
    assert error["loc"] == ["body", "rate"] and error["input"] in ("Infinity", "NaN", "-Infinity")


def test_an_ordinary_body_is_untouched(client):
    assert client.patch("/rate", json={"rate": 2.5}).json() == {"rate": 2.5}
    assert client.patch("/rate", json={"rate": -1}).json()["detail"][0]["input"] == -1


@pytest.mark.parametrize("path", ["/refused/a%00b", "/refused/x?pipeline=%00"])
def test_a_nul_in_the_address_is_refused_before_the_route(client, caplog, path):
    with caplog.at_level(logging.WARNING, logger="reflowfy"):
        answer = client.get(path)
    assert answer.status_code == 422 and "NUL" in answer.json()["detail"]
    (line,) = [r for r in caplog.records if getattr(r, "event", "") == "request_refused"]
    assert getattr(line, "reason") == "nul_character"


@pytest.mark.parametrize("item, reason", [("late", "OverflowError"), ("value", "DataError")])
def test_a_value_the_store_refuses_is_a_422_that_does_not_quote_it(client, caplog, item, reason):
    with caplog.at_level(logging.WARNING, logger="reflowfy"):
        answer = client.get(f"/refused/{item}")
    assert answer.status_code == 422 and "secret-value" not in answer.text
    (line,) = [r for r in caplog.records if getattr(r, "event", "") == "request_refused"]
    assert (getattr(line, "reason"), getattr(line, "route")) == (reason, "/refused/{item}")
    assert "secret-value" not in line.getMessage()


def test_both_services_have_the_checks():
    for app in (api_app.create_app(), manager_app.app):
        assert NulMiddleware in [m.cls for m in app.user_middleware]
        assert DataError in app.exception_handlers and OverflowError in app.exception_handlers
