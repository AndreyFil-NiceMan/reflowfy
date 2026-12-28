"""The API's JSON answers go out gzipped to a caller that takes it (api/gzipped.py)."""

import gzip
import json
import threading
from typing import Any, AsyncIterator, Callable, Iterator

import httpx
import pytest
from fastapi.testclient import TestClient

from reflowfy.api import app as api_app
from reflowfy.api import event_routes, manager_client, ui

GZIP = {"Accept-Encoding": "gzip"}
#: What the manager answers: about 30 KB, as a page of executions is.
ROWS = [{"execution_id": f"run-{n}", "pipeline_name": "orders", "jobs": n} for n in range(500)]
LARGE = json.dumps(ROWS).encode()

_REAL_CLIENT = httpx.AsyncClient  # before any test patches it


@pytest.fixture
def client(monkeypatch) -> Iterator[TestClient]:
    """The whole API, as it is served. httpx asks for gzip by itself; each test says what it
    sends."""
    monkeypatch.setattr(api_app.process, "start", lambda service: None)
    monkeypatch.setattr(api_app, "discover_and_load_pipelines", lambda: None)
    monkeypatch.setenv(ui.UI_DIR_ENV, "none")
    monkeypatch.delenv("REFLOWFY_API_TOKEN", raising=False)
    with TestClient(api_app.create_app(), headers={"Accept-Encoding": "identity"}) as found:
        yield found


@pytest.fixture
def manager(monkeypatch) -> Callable[..., None]:
    def answers(module: Any = manager_client, status: int = 200, **answer: Any) -> None:
        transport = httpx.MockTransport(lambda request: httpx.Response(status, **answer))
        monkeypatch.setattr(
            module.httpx, "AsyncClient", lambda **kw: _REAL_CLIENT(transport=transport, **kw)
        )

    return answers


def _raw(client: TestClient, path: str, **headers: str) -> bytes:
    with client.stream("GET", path, headers=headers) as answer:
        return b"".join(answer.iter_raw())


def _json(body: bytes) -> Any:
    return {"content": body, "headers": {"Content-Type": "application/json"}}


@pytest.mark.parametrize("path", ["/executions", "/executions/page", "/schedules"])
def test_what_the_manager_answers_goes_out_gzipped(client, manager, path):
    manager(**_json(LARGE))

    answer = client.get(path, headers=GZIP)
    sent = _raw(client, path, **GZIP)

    assert answer.status_code == 200
    assert answer.headers["content-type"] == "application/json"
    assert answer.headers["content-encoding"] == "gzip"
    assert answer.headers["vary"] == "Accept-Encoding"
    assert gzip.decompress(sent) == answer.content == LARGE
    assert len(sent) == int(answer.headers["content-length"]) < len(LARGE) / 4


def test_the_list_of_pipelines_goes_out_gzipped(client, monkeypatch):
    monkeypatch.setattr(api_app, "project_problems", lambda: [f"broken {n}" for n in range(500)])
    plain = client.get("/pipelines")
    gzipped = client.get("/pipelines", headers=GZIP)

    assert "content-encoding" not in plain.headers
    assert gzipped.headers["content-encoding"] == "gzip"
    assert gzipped.json() == plain.json()
    assert len(plain.json()["problems"]) == 500


def test_an_error_passed_on_keeps_its_status(client, manager):
    manager(status=409, **_json(LARGE))

    answer = client.post("/executions/e-1/cancel", headers=GZIP)

    assert (answer.status_code, answer.headers["content-encoding"]) == (409, "gzip")
    assert answer.json() == ROWS


@pytest.mark.parametrize("accept", [None, "identity", "br", "gzip;q=0"])
def test_one_that_does_not_take_it_gets_plain_json(client, manager, accept):
    manager(**_json(LARGE))
    del client.headers["accept-encoding"]
    request = client.build_request("GET", "/executions/page")
    if accept is not None:
        request.headers["accept-encoding"] = accept
    assert request.headers.get("accept-encoding") == accept

    answer = client.send(request)

    assert "content-encoding" not in answer.headers
    assert answer.content == LARGE
    assert int(answer.headers["content-length"]) == len(LARGE)
    # A cache in between must not hand this copy to the others, nor theirs to this one.
    assert answer.headers["vary"] == "Accept-Encoding"


def test_a_small_answer_goes_out_as_it_is(client, manager):
    manager(json={"total": 0})

    answer = client.get("/executions/counts", headers=GZIP)

    assert answer.json() == {"total": 0}
    assert "content-encoding" not in answer.headers
    assert answer.headers["vary"] == "Accept-Encoding"


@pytest.mark.parametrize("size, encoding", [(4095, None), (4096, "gzip")])
def test_it_begins_at_4_kb(client, manager, size, encoding):
    body = json.dumps("x" * (size - 2)).encode()
    assert len(body) == size
    manager(**_json(body))

    answer = client.get("/executions/page", headers=GZIP)

    assert answer.content == body
    assert answer.headers.get("content-encoding") == encoding
    assert answer.headers["vary"] == "Accept-Encoding"


def test_the_openapi_document_is_left_alone(client):
    answer = client.get("/openapi.json", headers=GZIP)

    assert answer.status_code == 200 and len(answer.content) > 4096
    assert "content-encoding" not in answer.headers


def test_what_is_not_json_is_left_alone(client, manager):
    manager(content=LARGE, headers={"Content-Type": "application/octet-stream"})

    answer = client.get("/executions/page", headers=GZIP)

    assert answer.content == LARGE
    assert "content-encoding" not in answer.headers and "vary" not in answer.headers


def test_it_is_compressed_off_the_event_loop(client, manager, monkeypatch):
    real, threads = gzip.compress, []

    def compress(*args: Any, **kwargs: Any) -> bytes:
        threads.append(threading.current_thread().name)
        return real(*args, **kwargs)

    monkeypatch.setattr(gzip, "compress", compress)
    manager(**_json(LARGE))

    assert client.get("/executions/page", headers=GZIP).json() == ROWS

    assert len(threads) == 1 and threads[0].startswith("asyncio_")


def test_live_updates_are_not_compressed(client, manager):
    told = [b": open\n\n", b"event: executions\ndata: " + LARGE + b"\n\n"]

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            for part in told:
                yield part

    manager(event_routes, stream=Stream())

    with client.stream("GET", "/events", headers=GZIP) as answer:
        assert "content-encoding" not in answer.headers
        assert b"".join(answer.iter_raw()) == b"".join(told)
