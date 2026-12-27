"""IDBasedAPISource over httpx.MockTransport: real request building, no network.

``httpx.Client`` is swapped for one bound to a MockTransport, so the source's own
``_get_client`` (base_url, auth headers, timeout) is what builds every request.
"""

import base64
import json
import logging
import traceback
from typing import Callable, List

import httpx
import pytest

from reflowfy.sources.api import IDBasedAPISource, id_based_api_source
from reflowfy.core.exceptions import SourceError

Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def transport(monkeypatch: pytest.MonkeyPatch) -> Callable[[Handler], List[httpx.Request]]:
    """Route every httpx.Client the source creates through ``handler``; return the log."""
    real_client = httpx.Client

    def install(handler: Handler) -> List[httpx.Request]:
        seen: List[httpx.Request] = []

        def recording(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return handler(request)

        mock = httpx.MockTransport(recording)
        monkeypatch.setattr(
            httpx, "Client", lambda **kw: real_client(transport=mock, **kw)  # type: ignore[misc]
        )
        return seen

    return install


def _users(request: httpx.Request) -> httpx.Response:
    uid = request.url.path.rsplit("/", 1)[-1]
    if uid == "404":
        return httpx.Response(404, json={"error": "not found"})
    return httpx.Response(200, json={"id": int(uid), "name": f"user{uid}"})


# -- per-ID mode ---------------------------------------------------------------


def test_fetch_per_id_one_request_per_id_and_404_is_skipped(transport) -> None:
    seen = transport(_users)
    src = id_based_api_source("https://api.test", "/users/{id}", ids=[1, 404, 3])

    records = src.fetch({})

    assert [r["data"]["id"] for r in records] == [1, 3]
    assert [str(r.url) for r in seen] == [
        "https://api.test/users/1",
        "https://api.test/users/404",
        "https://api.test/users/3",
    ]


def test_a_format_spec_alone_is_per_id_mode(transport) -> None:
    seen = transport(lambda req: httpx.Response(200, json={}))
    src = id_based_api_source("https://api.test", "/items/{id:05d}", ids=[7, 8], batch_size=1)

    for job in src.split({}):
        job.fetch({})

    assert [r.url.path for r in seen] == ["/items/00007", "/items/00008"]


def test_ids_not_found_are_logged_as_a_count(transport, caplog) -> None:
    transport(_users)
    src = id_based_api_source("https://api.test", "/users/{id}", ids=[1, 404, 3])

    with caplog.at_level(logging.INFO, logger="reflowfy.sources.api"):
        src.fetch({})

    [line] = [r for r in caplog.records if getattr(r, "event", None) == "ids_not_found"]
    assert line.getMessage() == "id_based_api: 1 of 3 id(s) not found (HTTP 404), skipped"
    assert (getattr(line, "ids_not_found"), getattr(line, "ids_requested")) == (1, 3)


def test_no_line_when_every_id_was_found(transport, caplog) -> None:
    transport(_users)
    with caplog.at_level(logging.INFO, logger="reflowfy.sources.api"):
        id_based_api_source("https://api.test", "/users/{id}", ids=[1, 3]).fetch({})
    assert not [r for r in caplog.records if getattr(r, "event", None) == "ids_not_found"]


def test_fetch_per_id_ids_from_runtime_params_and_limit(transport) -> None:
    seen = transport(_users)
    src = id_based_api_source("https://api.test", "/users/{id}")

    records = src.fetch({"pushed_records": [7, 8, 9]}, limit=2)

    assert [r["data"]["id"] for r in records] == [7, 8]
    assert len(seen) == 2


def test_per_id_post_substitutes_id_into_dict_body_and_sends_params(transport) -> None:
    seen = transport(lambda req: httpx.Response(200, json={"ok": True}))
    src = id_based_api_source(
        "https://api.test",
        "/items/{id}",
        ids=["a"],
        method="post",
        body={"item": "{id}", "n": 1},
        params={"v": "2"},
    )

    src.fetch({})

    assert seen[0].method == "POST"
    assert json.loads(seen[0].content) == {"item": "a", "n": 1}
    assert seen[0].url.params["v"] == "2"


def test_per_id_get_never_sends_a_body(transport) -> None:
    seen = transport(lambda req: httpx.Response(200, json={}))
    id_based_api_source("https://api.test", "/x/{id}", ids=[1], body={"a": 1}).fetch({})
    assert seen[0].content == b""


def test_per_id_raw_string_body_sent_as_is(transport) -> None:
    seen = transport(lambda req: httpx.Response(200, json={"ok": 1}))
    id_based_api_source(
        "https://api.test",
        "/x/{id}",
        ids=[1],
        method="PUT",
        body="<x>{id}</x>",
        headers={"Content-Type": "application/xml"},
    ).fetch({})
    assert seen[0].content == b"<x>{id}</x>"  # raw bodies get no {id} substitution
    assert seen[0].headers["content-type"] == "application/xml"


@pytest.mark.parametrize("status", [429, 500, 503, 401])
def test_per_id_non_404_error_fails_the_job_instead_of_dropping_the_id(transport, status) -> None:
    """A 429 (or any non-404) is not retried by the source: it raises so the job
    fails and can be re-run, rather than completing with that ID missing."""
    seen = transport(lambda req: httpx.Response(status, text="slow down"))
    src = id_based_api_source("https://api.test", "/users/{id}", ids=[1, 2])

    with pytest.raises(
        SourceError, match=rf"HTTP {status} [A-Za-z ]+ \(text/plain, 9 bytes\) for id 1"
    ) as exc:
        src.fetch({})
    assert "slow down" not in str(exc.value)  # the body is not in the message
    assert len(seen) == 1  # stops at the first failure


def test_per_id_connection_error_is_a_source_error(transport) -> None:
    def boom(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=req)

    transport(boom)
    with pytest.raises(SourceError, match="Request failed for id 5"):
        id_based_api_source("https://api.test", "/u/{id}", ids=[5]).fetch({})


# -- auth headers ----------------------------------------------------------------


@pytest.mark.parametrize(
    "auth_type,token,header,expected",
    [
        ("bearer", "tok", "authorization", "Bearer tok"),
        ("apikey", "k123", "x-api-key", "k123"),
        ("basic", "u:p", "authorization", "Basic " + base64.b64encode(b"u:p").decode()),
    ],
)
def test_auth_headers_are_sent(transport, auth_type, token, header, expected) -> None:
    seen = transport(lambda req: httpx.Response(200, json={}))
    id_based_api_source(
        "https://api.test",
        "/u/{id}",
        ids=[1],
        auth_type=auth_type,
        auth_token=token,
        headers={"X-Tenant": "t1"},
    ).fetch({})
    assert seen[0].headers[header] == expected
    assert seen[0].headers["x-tenant"] == "t1"


# -- batch mode ------------------------------------------------------------------


def _batch_handler(n: int) -> Handler:
    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": {"users": [{"id": i} for i in range(n)]}})

    return handler


def test_batch_mode_one_request_with_verbatim_body_and_response_key(transport) -> None:
    seen = transport(_batch_handler(3))
    src = id_based_api_source(
        "https://api.test",
        "/users/batch",
        method="POST",
        body={"ids": [1, 2, 3]},
        response_key="data.users",
    )

    records = src.fetch({})

    assert [r["data"]["id"] for r in records] == [0, 1, 2]
    assert len(seen) == 1
    assert json.loads(seen[0].content) == {"ids": [1, 2, 3]}


def test_batch_mode_raw_list_body(transport) -> None:
    seen = transport(lambda req: httpx.Response(200, json=[{"id": 1}]))
    src = id_based_api_source("https://api.test", "/b", method="POST", body="[1,2]")
    assert src.fetch({}) == [{"data": {"id": 1}}]
    assert seen[0].content == b"[1,2]"


def test_batch_mode_http_error_and_connection_error(transport) -> None:
    transport(lambda req: httpx.Response(429, text="rate limited"))
    with pytest.raises(SourceError, match=r"HTTP 429 Too Many Requests \(text/plain, 12 bytes\)$"):
        id_based_api_source("https://api.test", "/b").fetch({})

    def boom(req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=req)

    transport(boom)
    with pytest.raises(SourceError, match="Request failed"):
        id_based_api_source("https://api.test", "/b").fetch({})


@pytest.mark.parametrize(
    "response_key,payload,expected",
    [
        (None, [{"id": 1}], [{"id": 1}]),
        ("a", {"a": {"single": 1}}, [{"single": 1}]),  # a lone object becomes one record
        ("a", {"a": None}, []),
        ("a.b", {"a": {"b": [1, 2]}}, [1, 2]),
    ],
)
def test_extract_records_shapes(response_key, payload, expected) -> None:
    src = IDBasedAPISource("https://api.test", "/b", response_key=response_key)
    assert src._extract_records(payload, response_key) == expected


@pytest.mark.parametrize(
    "response_key,payload,message",
    [
        # These all gave 0 records and a job that completed with nothing.
        (None, {"users": [1], "total": 1}, "not a list; set response_key .*keys: users, total"),
        ("a.b", {"a": [1]}, "'a.b': a is list, not a JSON object"),
        ("usres", {"users": [1]}, "'usres': the response has no key 'usres' \\(keys: users\\)"),
    ],
)
def test_a_response_the_key_does_not_fit_is_an_error(response_key, payload, message) -> None:
    from reflowfy.sources.base import SourceContractError

    src = IDBasedAPISource("https://api.test", "/b", response_key=response_key)
    with pytest.raises(SourceContractError, match=message):
        src._extract_records(payload, response_key)


def test_batch_mode_honours_limit(transport) -> None:
    transport(lambda req: httpx.Response(200, json=[1, 2, 3]))
    src = id_based_api_source("https://api.test", "/items")

    assert [r["data"] for r in src.fetch({}, limit=2)] == [1, 2]
    assert len(src.fetch({})) == 3


@pytest.mark.parametrize("payload, kind", [("oops", "str"), (7, "int"), (False, "bool")])
def test_an_answer_that_is_no_list_is_refused_without_its_value(payload, kind) -> None:
    with pytest.raises(TypeError) as err:
        IDBasedAPISource._extract_records(payload, None)
    assert str(err.value) == f"id_based_api: the response is a JSON {kind}, not a list"


def test_a_null_answer_is_no_records() -> None:
    assert IDBasedAPISource._extract_records(None, None) == []


def test_the_key_list_is_cut_at_ten() -> None:
    from reflowfy.core.record_templates import key_names

    assert key_names({str(n): n for n in range(12)}).endswith("9, … +2")
    assert key_names({}) == "none"


# -- split (planning) ------------------------------------------------------------


def test_split_per_id_carries_connection_config_without_requests(transport) -> None:
    seen = transport(_users)
    src = id_based_api_source(
        "https://api.test",
        "/users/{id}",
        batch_size=2,
        auth_type="bearer",
        auth_token="t",
        params={"v": "1"},
    )

    subs = list(src.split({"pushed_records": [1, 2, 3]}))

    assert [s.config["ids"] for s in subs] == [[1, 2], [3]]
    assert all(s.config["auth_token"] == "t" and s.config["params"] == {"v": "1"} for s in subs)
    assert seen == []  # planning is metadata only
    assert [r["data"]["id"] for r in subs[1].fetch({})] == [3]


def test_split_batch_mode_is_one_job() -> None:
    src = id_based_api_source("https://api.test", "/batch")
    assert list(src.split({"ids": [1, 2, 3]})) == [src]


# -- health_check ----------------------------------------------------------------


@pytest.mark.parametrize("status,healthy", [(200, True), (404, True), (500, False)])
def test_health_check_status(transport, status, healthy) -> None:
    seen = transport(lambda req: httpx.Response(status))
    assert id_based_api_source("https://api.test", "/u/{id}").health_check() is healthy
    assert seen[0].method == "HEAD"


def test_health_check_connection_error_is_unhealthy(transport) -> None:
    def boom(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=req)

    transport(boom)
    assert id_based_api_source("https://api.test", "/u/{id}").health_check() is False


def test_health_check_disabled_makes_no_request(transport) -> None:
    seen = transport(lambda req: httpx.Response(500))
    src = id_based_api_source("https://api.test", "/u/{id}", health_check_enabled=False)
    assert src.health_check() is True
    assert seen == []


def test_client_is_reused_across_requests(transport) -> None:
    transport(_users)
    src = id_based_api_source("https://api.test", "/users/{id}", ids=[1, 2])
    src.fetch({})
    client = src._client
    src.fetch({})
    assert client is not None and src._client is client


def test_a_header_httpx_refuses_is_named_by_type_only() -> None:
    from reflowfy.sources.api import _what

    assert (
        _what(httpx.LocalProtocolError("Illegal header value b'Bearer SECRET'"))
        == "LocalProtocolError"
    )
    assert _what(httpx.ReadTimeout("")) == "ReadTimeout"
    assert _what(httpx.ConnectError("refused")) == "ConnectError: refused"


@pytest.mark.parametrize("template", ["/users/{id}", "/users"])  # per id, and one batch
def test_a_refused_header_is_not_in_the_stored_traceback(transport, template) -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.LocalProtocolError("Illegal header value b'Bearer SECRET'")

    transport(refuse)
    src = id_based_api_source("https://api.test", template, ids=[1])

    with pytest.raises(SourceError) as info:
        src.fetch({})

    assert "SECRET" not in "".join(traceback.format_exception(info.value))


def test_other_request_errors_keep_their_cause(transport) -> None:
    def refused(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    transport(refused)
    with pytest.raises(SourceError) as info:
        id_based_api_source("https://api.test", "/users/{id}", ids=[1]).fetch({})
    assert isinstance(info.value.__cause__, httpx.ConnectError)
