"""Unit tests for ApiDestination."""

import asyncio
import base64
import inspect
import json
import logging
from typing import Any, List
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from reflowfy import destination
from reflowfy.destinations.api import ApiDestination, api_destination
from reflowfy.destinations.fan_out import as_destination, fan_out
from reflowfy.execution.content_dedup import destination_identity, with_place
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError


def json_sent(content, headers):
    """The JSON a request carries, or None: bodies are encoded before httpx sees them."""
    is_json = (headers or {}).get(b"Content-Type") == b"application/json"
    return json.loads(content) if is_json else None


def _query(url):
    """The query a request is sent with (part of its URL), or None."""
    params = httpx.URL(url).params
    if not params:
        return None
    return {k: v[0] if len(v := params.get_list(k)) == 1 else v for k in params}


class TestApiDestinationFactory:
    def test_factory_returns_instance(self):
        dest = api_destination(url="https://api.example.com/webhook")
        assert isinstance(dest, ApiDestination)

    def test_default_config(self):
        dest = api_destination(url="https://api.example.com/webhook")
        assert dest.config["method"] == "POST"
        assert dest.config["timeout"] == 30.0
        assert dest.config["params"] is None
        assert dest.config["body"] is None

    def test_custom_body_stored_dict(self):
        dest = api_destination(
            url="https://api.example.com/webhook",
            body={"events": [{"id": 1}]},
        )
        assert dest.config["body"] == {"events": [{"id": 1}]}

    def test_custom_body_stored_list(self):
        dest = api_destination(url="https://api.example.com/webhook", body=[{"id": 1}])
        assert dest.config["body"] == [{"id": 1}]

    def test_method_uppercased(self):
        dest = api_destination(url="https://api.example.com/webhook", method="put")
        assert dest.config["method"] == "PUT"

    def test_batch_requests_kwarg_rejected(self):
        with pytest.raises(TypeError):
            api_destination(url="https://api.example.com", batch_requests=True)


class TestSendVerbatim:
    @pytest.fixture
    def mock_response(self):
        resp = MagicMock()
        resp.raise_for_status = MagicMock()
        return resp

    async def _capture(self, dest, mock_response):
        calls = []

        async def fake_request(method, url, *, content=None, params=None, headers=None):
            calls.append(
                {
                    "method": method,
                    "url": url.partition("?")[0],
                    "json": json_sent(content, headers),
                    "content": content,
                    "params": _query(url),
                }
            )
            return mock_response

        client = MagicMock()

        dest._open = AsyncMock(return_value=client)

        client.request = fake_request
        return calls

    async def test_dict_body_sent_verbatim_single_request(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/ingest",
            body={"events": [{"id": 1}, {"id": 2}], "src": "x"},
            params={"tenant": "acme"},
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}, {"id": 2}])
        assert len(calls) == 1
        assert calls[0]["json"] == {"events": [{"id": 1}, {"id": 2}], "src": "x"}
        assert calls[0]["params"] == {"tenant": "acme"}

    async def test_list_body_sent_verbatim(self, mock_response):
        dest = api_destination(url="https://api.example.com/ingest", body=[{"id": 1}, {"id": 2}])
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}, {"id": 2}])
        assert len(calls) == 1
        assert calls[0]["json"] == [{"id": 1}, {"id": 2}]

    async def test_none_body_omits_json(self, mock_response):
        dest = api_destination(url="https://api.example.com/ingest")
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}])
        assert len(calls) == 1
        assert calls[0]["json"] is None
        assert calls[0]["content"] is None

    async def test_str_body_sent_as_raw_content(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/ingest",
            body="<events><id>1</id></events>",
            headers={"Content-Type": "application/xml"},
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}])
        assert len(calls) == 1
        assert calls[0]["content"] == b"<events><id>1</id></events>"
        assert calls[0]["json"] is None


class TestAuthentication:
    async def _headers(self, dest):
        with patch.object(httpx.AsyncClient, "request", new_callable=AsyncMock):
            client = await dest._connection()
            return dict(client.headers)

    async def test_bearer_auth_header(self):
        dest = api_destination(
            url="https://api.example.com", auth_type="bearer", auth_token="my-secret-token"
        )
        headers = await self._headers(dest)
        assert headers.get("authorization") == "Bearer my-secret-token"
        await dest.close()

    async def test_apikey_auth_header(self):
        dest = api_destination(
            url="https://api.example.com", auth_type="apikey", auth_token="my-api-key"
        )
        headers = await self._headers(dest)
        assert headers.get("x-api-key") == "my-api-key"
        await dest.close()

    async def test_basic_auth_header(self):
        dest = api_destination(
            url="https://api.example.com", auth_type="basic", auth_token="alice:s3cret"
        )
        headers = await self._headers(dest)
        expected = base64.b64encode(b"alice:s3cret").decode("ascii")
        assert headers.get("authorization") == f"Basic {expected}"
        await dest.close()

    async def test_no_auth_no_headers_added(self):
        dest = api_destination(url="https://api.example.com")
        headers = await self._headers(dest)
        assert "authorization" not in headers
        assert "x-api-key" not in headers
        await dest.close()


class TestErrorHandling:
    @pytest.fixture
    def dest(self):
        return api_destination(url="https://api.example.com/ingest", body={"k": "v"})

    async def test_http_4xx_raises_destination_error(self, dest):
        error_response = httpx.Response(
            401,
            request=httpx.Request("POST", "https://api.example.com/ingest"),
            text="Unauthorized",
        )
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.request = AsyncMock(return_value=error_response)
        with pytest.raises(PermanentDestinationError) as exc_info:
            await dest.send([{"id": 1}])
        assert "HTTP 401 Unauthorized (text/plain, 12 bytes)" in str(exc_info.value)
        assert isinstance(exc_info.value, DestinationError)

    async def test_network_error_raises_destination_error(self, dest):
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.request = AsyncMock(
            side_effect=httpx.RequestError("Connection refused", request=MagicMock())
        )
        with pytest.raises(DestinationError) as exc_info:
            await dest.send([{"id": 1}])
        assert "Request failed" in str(exc_info.value)


class TestHealthCheck:
    async def test_health_check_true_on_2xx(self):
        dest = api_destination(url="https://api.example.com")
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.head = AsyncMock(return_value=mock_resp)
        assert await dest.health_check() is True

    async def test_health_check_disabled_skips_requests(self):
        dest = api_destination(url="https://api.example.com", health_check_enabled=False)
        assert await dest.health_check() is True
        assert dest._own_pool is None

    async def test_close_clears_client(self):
        dest = api_destination(url="https://api.example.com")
        mock_client = MagicMock()
        mock_client.aclose = AsyncMock()
        dest._open = AsyncMock(return_value=mock_client)
        await dest._connection()
        await dest.close()
        mock_client.aclose.assert_awaited_once()
        assert dest._own_pool is None


class TestPerRecord:
    """per_record=True: one request per record, like kafka_destination."""

    @pytest.fixture
    def mock_response(self):
        resp = MagicMock()
        resp.raise_for_status = MagicMock()
        return resp

    async def _capture(self, dest, mock_response):
        calls = []

        async def fake_request(method, url, *, content=None, params=None, headers=None):
            calls.append(
                {
                    "method": method,
                    "url": url.partition("?")[0],
                    "json": json_sent(content, headers),
                    "content": content,
                    "params": _query(url),
                }
            )
            return mock_response

        client = MagicMock()

        dest._open = AsyncMock(return_value=client)

        client.request = fake_request
        return calls

    async def test_one_request_per_record_with_record_as_body(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/ingest", params={"t": "acme"}
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}, {"id": 2}, {"id": 3}])
        assert [c["json"] for c in calls] == [{"id": 1}, {"id": 2}, {"id": 3}]
        assert all(c["url"] == "https://api.example.com/ingest" for c in calls)
        assert all(c["params"] == {"t": "acme"} for c in calls)

    async def test_url_placeholders_filled_from_each_record_and_encoded(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/tenants/{tenant}/users/{user_id}",
            method="PUT",
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"tenant": "a", "user_id": 7}, {"tenant": "b c/d", "user_id": "x?y"}])
        assert [c["url"] for c in calls] == [
            "https://api.example.com/tenants/a/users/7",
            "https://api.example.com/tenants/b%20c%2Fd/users/x%3Fy",
        ]
        assert all(c["method"] == "PUT" for c in calls)

    async def test_body_field_sends_only_that_field(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/users/{id}", body_field="payload"
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1, "payload": {"name": "a"}}, {"id": 2, "name": "b"}])
        # Missing field → whole record, as kafka_destination does.
        assert [c["json"] for c in calls] == [{"name": "a"}, {"id": 2, "name": "b"}]
        assert [c["url"] for c in calls] == [
            "https://api.example.com/users/1",
            "https://api.example.com/users/2",
        ]

    async def test_str_payload_sent_raw(self, mock_response):
        dest = api_destination(url="https://api.example.com", body_field="xml").for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"xml": "<a/>"}])
        assert calls[0]["content"] == b"<a/>"
        assert calls[0]["json"] is None

    async def test_empty_records_send_nothing(self, mock_response):
        dest = api_destination(url="https://api.example.com").for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([])
        assert calls == []

    async def test_missing_placeholder_field_fails_without_request(self, mock_response):
        dest = api_destination(url="https://api.example.com/users/{user_id}").for_each_record()
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"\{user_id\}.*record 2 of 2"):
            await dest.send([{"user_id": 1}, {"name": "no id"}])
        assert calls == []  # every request is built before the first is sent

    async def test_placeholder_on_non_dict_record_fails(self, mock_response):
        dest = api_destination(url="https://api.example.com/{id}").for_each_record()
        await self._capture(dest, mock_response)
        with pytest.raises(ValueError):
            await dest.send(["raw line"])

    async def test_failure_names_the_record_and_stops(self, monkeypatch):
        monkeypatch.setenv("TRANSFORM_CONCURRENCY", "1")  # one at a time: the stop is visible
        ok = MagicMock()
        ok.raise_for_status = MagicMock()
        bad = httpx.Response(
            404,
            request=httpx.Request("PUT", "https://api.example.com/2"),
            json={"error": "no such user", "id": 2},
        )
        dest = api_destination(url="https://api.example.com/{id}").for_each_record()
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.request = AsyncMock(side_effect=[ok, bad, ok])
        with pytest.raises(PermanentDestinationError) as exc_info:
            await dest.send([{"id": 1}, {"id": 2}, {"id": 3}])
        assert str(exc_info.value).startswith(
            "Destination 'api' error: record 2 of 3: HTTP 404 Not Found (application/json, 31 bytes)"
        )
        assert "no such user" not in str(exc_info.value)  # the body stays out of the message
        assert client.request.await_count == 2

    async def test_health_check_probes_url_before_first_placeholder(self):
        dest = api_destination(url="https://api.example.com/users/{id}").for_each_record()
        resp = MagicMock()
        resp.status_code = 200
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.head = AsyncMock(return_value=resp)
        assert await dest.health_check() is True
        assert client.head.await_args.args[0] == "https://api.example.com/users/"

    def test_placeholders_refused_for_the_whole_job(self):
        made = api_destination(url="https://api.example.com/{id}", body={"a": 1})
        with pytest.raises(ValueError, match=r"url has the placeholder \{id\}.*per_record=True"):
            as_destination(made)

    async def test_param_placeholders_filled_from_each_record(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/users/{id}",
            params={"tenant": "acme", "v": "{version}", "q": "id:{id}", "tags": "{tags}"},
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1, "version": 3, "tags": ["a", "b"]}])
        # "{field}" alone keeps the value's type; mixed text is formatted.
        assert calls[0]["params"] == {"tenant": "acme", "v": "3", "q": "id:1", "tags": ["a", "b"]}
        # The record is still the body, unchanged.
        assert calls[0]["json"] == {"id": 1, "version": 3, "tags": ["a", "b"]}

    async def test_param_placeholders_reach_the_wire_encoded(self):
        seen = []
        transport = httpx.MockTransport(lambda req: (seen.append(req.url), httpx.Response(200))[1])
        dest = api_destination(
            url="https://api.example.com/x", params={"q": "{q}", "t": "{t}"}
        ).for_each_record()
        dest._open = AsyncMock(return_value=httpx.AsyncClient(transport=transport))
        await dest.send([{"q": "a b&c", "t": ["1", "2"]}])
        await dest.close()
        assert str(seen[0]) == "https://api.example.com/x?q=a+b%26c&t=1&t=2"

    async def test_params_are_added_to_the_urls_own_query(self):
        """httpx's ``params=`` replaces it: the key written in the URL was lost."""
        seen = []
        transport = httpx.MockTransport(
            lambda req: (seen.append(str(req.url)), httpx.Response(200))[1]
        )
        url = "https://api.example.com/upsert?key={id}&v=1"
        records = [{"id": 1}, {"id": 2, "query": {"v": "2"}}, {"id": 3, "query": {"dry": None}}]
        for params in ({"dry": "no"}, {}):
            dest = api_destination(url=url, params=params, params_field="query").for_each_record()
            dest._open = AsyncMock(return_value=httpx.AsyncClient(transport=transport))
            await dest.send(records)
            await dest.close()
        batch = api_destination(url="https://api.example.com/in?v=1", body={}, params={"dry": 1})
        batch._open = AsyncMock(return_value=httpx.AsyncClient(transport=transport))
        await batch.send(records)
        await batch.close()
        assert sorted(u.partition("?")[2] for u in seen) == [
            "key=1&v=1",
            "key=1&v=1&dry=no",
            "key=2&v=2",
            "key=2&v=2&dry=no",
            "key=3&v=1",
            "key=3&v=1",
            "v=1&dry=1",
        ]

    async def test_missing_param_placeholder_field_fails_without_request(self, mock_response):
        dest = api_destination(
            url="https://api.example.com", params={"v": "{version}"}
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"params\['v'\].*\{version\}.*record 2 of 2"):
            await dest.send([{"version": 1}, {"id": 2}])
        assert calls == []

    def test_param_placeholders_refused_for_the_whole_job(self):
        made = api_destination(url="https://api.example.com", params={"n": 1, "v": "{version}"})
        with pytest.raises(ValueError, match=r"params\['v'\] has the placeholder \{version\}"):
            made.check_for_the_job()

    @pytest.mark.parametrize("method, warned", [("POST", 1), ("PATCH", 1), ("DELETE", 0)])
    async def test_a_request_without_the_records_warns_once(
        self, mock_response, caplog, monkeypatch, method, warned
    ):
        monkeypatch.setattr("reflowfy.destinations.api._warned_no_body", set())
        with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.api"):
            for _ in range(2):  # a destination is built per job
                dest = api_destination(url="https://u:PW@api.example.com/x?t=T", method=method)
                await self._capture(dest, mock_response)
                await dest.send([{"id": 1}])
            await dest.send([])
        assert caplog.text.count("has no body, so the job's 1 record(s) are not sent") == warned
        assert "PW" not in caplog.text and "?t=" not in caplog.text

    async def test_a_body_or_no_records_does_not_warn(self, mock_response, caplog, monkeypatch):
        monkeypatch.setattr("reflowfy.destinations.api._warned_no_body", set())
        with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.api"):
            for body, records in (({"a": 1}, [{"id": 1}]), (None, [])):
                dest = api_destination(url="https://api.example.com", body=body)
                await self._capture(dest, mock_response)
                await dest.send(records)
        assert "has no body" not in caplog.text

    async def test_params_field_merged_over_params_and_left_out_of_body(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/users/{id}",
            params={"tenant": "acme", "mode": "full"},
            params_field="query",
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send(
            [
                {"id": 1, "name": "a", "query": {"mode": "patch", "dry_run": "true"}},
                {"id": 2, "name": "b"},
                {"id": 3, "query": {"tenant": None}},
                {"id": 4, "query": None},
            ]
        )
        assert [c["params"] for c in calls] == [
            {"tenant": "acme", "mode": "patch", "dry_run": "true"},
            {"tenant": "acme", "mode": "full"},
            {"mode": "full"},
            {"tenant": "acme", "mode": "full"},
        ]
        assert [c["json"] for c in calls] == [
            {"id": 1, "name": "a"},
            {"id": 2, "name": "b"},
            {"id": 3},
            {"id": 4},
        ]

    async def test_params_field_without_static_params(self, mock_response):
        dest = api_destination(url="https://api.example.com", params_field="q").for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1, "q": {"a": 1}}, {"id": 2}, "raw line"])
        assert [c["params"] for c in calls] == [{"a": "1"}, None, None]
        assert calls[2]["content"] == b"raw line"

    async def test_params_field_with_body_field(self, mock_response):
        dest = api_destination(
            url="https://api.example.com",
            body_field="payload",
            params_field="query",
        ).for_each_record()
        calls = await self._capture(dest, mock_response)
        await dest.send([{"payload": {"x": 1}, "query": {"a": "1"}}])
        assert calls[0]["json"] == {"x": 1}
        assert calls[0]["params"] == {"a": "1"}

    async def test_a_large_body_is_not_kept_encoded_and_arrives_whole(
        self, mock_response, monkeypatch
    ):
        from reflowfy.destinations import record_fields

        monkeypatch.setattr(record_fields, "KEEP_ENCODED_BYTES", 8)
        dest = api_destination(url="https://api.example.com").for_each_record()
        calls = await self._capture(dest, mock_response)
        record = {"name": "é" * 20}
        await dest.send([record])
        assert [json.loads(call["content"]) for call in calls] == [record]

    async def test_params_field_not_a_dict_fails_without_request(self, mock_response):
        dest = api_destination(url="https://api.example.com", params_field="q").for_each_record()
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"'q' on record 1 of 1 must be a dict.*str"):
            await dest.send([{"q": "a=1"}])
        assert calls == []

    @pytest.mark.parametrize(
        "option, says",
        [
            ({"params_field": "q"}, "params_field= names a field of the record"),
            ({"body_field": "q"}, "body_field= names a field of the record"),
            ({"headers": lambda record: {}}, "headers= is a function of the record"),
        ],
    )
    async def test_what_needs_a_record_is_refused_for_the_whole_job(
        self, mock_response, option, says
    ):
        """In a list too, before its other destinations are sent to; and by a bare send()."""
        made = api_destination(url="https://api.example.com", **option)
        calls = await self._capture(made, mock_response)
        for produced in (made, [api_destination(url="https://x", body=1), made]):
            with pytest.raises(ValueError, match=f"{says}.*@destination"):
                as_destination(produced)
        with pytest.raises(ValueError, match=says):
            await made.send([{"id": 1}])
        assert calls == []
        as_destination([destination("ok", per_record=True)(lambda record, params: made)])

    def test_params_field_same_as_body_field_rejected(self):
        with pytest.raises(ValueError, match="must differ"):
            api_destination(
                url="https://api.example.com", body_field="p", params_field="p"
            ).for_each_record()

    def test_body_with_body_field_rejected(self):
        with pytest.raises(ValueError, match="pass body= or body_field=, not both"):
            api_destination(url="https://api.example.com", body={"a": 1}, body_field="payload")

    async def _sent(self, mock_response, build, records) -> List[Any]:
        """The bodies ``@destination(per_record=True)`` sends for what ``build`` returns."""
        sent: List[Any] = []

        async def request(self: Any, built: Any) -> None:
            sent.append(None if built.body is None else json.loads(built.body.encoded()))

        router = destination("ut_each", per_record=True)(build)()
        with patch.object(ApiDestination, "_request", request):
            await router.send(records, {})
        return sent

    async def test_the_decorator_makes_it_one_request_per_record(self, mock_response):
        """What each way of saying the body sends: the record, a part of it, nothing. Equal
        requests are sent as often as there are records (they were sent once)."""
        url = "https://api.example.com/u"
        records = [{"id": 1, "x": {"a": 1}}, {"id": 2, "x": None}, {"id": 3, "x": {"a": 1}}]
        cases = [
            (lambda record, params: api_destination(url=url), records),
            (
                lambda record, params: api_destination(url=url, body=record["x"]),
                [{"a": 1}, {"a": 1}, None],
            ),
            (lambda record, params: api_destination(url=url, body={"n": 1}), [{"n": 1}] * 3),
            (  # two requests of a record that differ in the body alone; True is not 1
                lambda record, params: [
                    api_destination(url=url, body=part) for part in (True, 1, record["id"])
                ],
                [True] * 3 + [1] * 3 + [2, 3],
            ),
            (lambda record, params: api_destination(url=url, body=None), [None] * 3),
            (lambda record, params: api_destination(url=url, method="GET"), [None] * 3),
        ]
        for build, expected in cases:
            sent = await self._sent(mock_response, build, records)
            assert sorted(sent, key=repr) == sorted(expected, key=repr)

    async def test_a_record_that_cannot_be_sent_fails_the_job_with_nothing_sent(
        self, mock_response
    ):
        """Each record has a destination of its own here, and the others were sent to."""

        def build(record: Any, params: Any) -> Any:
            return api_destination(url="https://api.example.com/{id}", body=record["x"])

        router = destination("ut_bad", per_record=True)(build)()
        records = [{"id": 1, "x": 1}, {"id": 2, "x": {1, 2}}]
        with patch.object(ApiDestination, "_request") as request:
            with pytest.raises(ValueError, match="record 2 of 2 is not JSON serializable"):
                await router.send(records, {})
        request.assert_not_called()

        async def refused(self: Any, built: Any) -> None:
            if built.url.endswith("/2"):
                raise PermanentDestinationError("api", "HTTP 404")

        router = destination("ut_refused", per_record=True)(build)()
        records = [{"id": 1, "x": 1}, {"id": 2, "x": 2}]
        with patch.object(ApiDestination, "_request", refused):
            with pytest.raises(PermanentDestinationError, match="record 2 of 2: HTTP 404"):
                await router.send(records, {})

    async def test_records_that_differ_in_the_body_are_one_destination(self, mock_response, caplog):
        """One that fails lets the requests on the wire end: cancelled, a record the server has
        would be sent again. And what is said about the job is said once."""
        ended: List[str] = []

        async def request(self: Any, built: Any) -> None:
            if built.url.endswith("/3"):
                raise PermanentDestinationError("api", "HTTP 400")
            await asyncio.sleep(0.05)
            ended.append(built.url[-1])

        def build(record: Any, params: Any) -> Any:
            url = "https://api.example.com/{id}"
            return api_destination(url=url, body=record["x"], params_field="query")

        router = destination("ut_one", per_record=True)(build)()
        records = [{"id": i, "x": i} for i in (1, 2, 3)]
        with patch.object(ApiDestination, "_request", request):
            with pytest.raises(PermanentDestinationError, match="record 3 of 3"):
                await router.send(records, {})
        assert sorted(ended) == ["1", "2"] and len(router.destinations) == 1
        said = [r for r in caplog.records if "params_field" in r.getMessage()]
        assert len(said) == 1

        # Not for the one record of an optional request: the others may have the field.
        def optional(record: Any, params: Any) -> Any:
            made = build(record, params)
            return fan_out(made, optional=[made])

        router = destination("ut_one_optional", per_record=True)(optional)()
        caplog.clear()
        with patch.object(ApiDestination, "_request", request):
            await router.send([{"id": 1, "x": 1}, {"id": 2, "x": 2, "query": {"a": 1}}], {})
        assert not [r for r in caplog.records if "params_field" in r.getMessage()]

    async def test_the_removed_parameter_fails_the_job_whatever_on_error_says(self):
        """Skipped like a bad record, every record would be dropped after the upgrade."""
        call: Any = api_destination

        def build(record: Any, params: Any) -> Any:
            return call(url="https://api.example.com/u", per_record=True)

        async def build_async(record: Any, params: Any) -> Any:
            return build(record, params)

        for function in (build, build_async):
            router = destination("ut_old", per_record=True, on_error="skip")(function)()
            with pytest.raises(TypeError, match="per_record= was removed"):
                await router.route([{"id": 1}], {})
        with pytest.raises(TypeError, match="unexpected keyword argument 'boddy'"):
            call(url="https://api.example.com/u", boddy=1)

    async def test_one_built_once_serves_a_job_and_each_record(self, mock_response):
        """Used for one pipeline's whole job, it is not changed by another's decorator."""
        shared = api_destination(url="https://api.example.com/u", body={"n": 1})
        router = destination("ut_shared", per_record=True)(lambda record, params: shared)()
        await router.route([{"id": 1}, {"id": 2}], {})
        (each,) = router.destinations  # one for all the records
        assert (each.record_pacing, shared.record_pacing) == ("per_request", "refuse")
        assert as_destination(shared) is shared and shared.config["per_record"] is False
        assert shared.for_each_record().for_each_record() is shared.for_each_record()
        # Beside another one, it still sends one request for the whole job.
        with patch.object(ApiDestination, "_request") as request:
            await as_destination([shared, api_destination(url="https://x", body=1)]).send([1, 2])
        assert request.await_count == 2
        assert "body: Any = <not given>" in str(inspect.signature(api_destination))

    async def test_records_sent_before_the_upgrade_keep_their_identity(self):
        """A duplicate-protected pipeline must not send them all again."""
        url = "https://api.example.com/u"

        def config(made: Any) -> Any:
            return destination_identity(made.for_each_record())["config"]

        was = {
            "url": url,
            "method": "POST",
            "headers": {},
            "timeout": 30.0,
            "params": None,
            "health_check_enabled": True,
            "body_field": None,
            "params_field": None,
        }
        # As per_record=True wrote it, and as a function's own request without it did.
        assert config(api_destination(url=url)) == {**was, "body": None, "per_record": True}
        own = config(api_destination(url=url, body={"a": 1}))
        assert own == {**was, "body": {"a": 1}, "per_record": False}

        def part(record: Any) -> Any:
            return record and record["x"]

        def build(record: Any, params: Any) -> Any:
            return api_destination(url=url, body=part(record))

        router = destination("ut_ids", per_record=True)(build)()
        records = [{"x": 1}, {"x": {"a": 1}}, {"x": {"token": "b"}}, {"x": {"token": "c"}}, None]
        await router.route(records, {})
        places: List[Any] = []
        for record in records:
            (target,) = router.destinations_for(record)
            places.append(with_place(destination_identity(target), target, record))
            # What a destination made for this record alone has, its body's token hashed too.
            alone = api_destination(url=url, body=part(record)).for_each_record()
            assert places[-1] == destination_identity(alone)
        assert places[2] != places[3]

    async def test_an_optional_request_fails_for_its_record_alone(self, mock_response):
        """Joined with the others' requests, its failure stopped theirs, or was the job's."""
        sent: List[Any] = []

        async def request(self: Any, built: Any) -> None:
            body = built.body.encoded().decode()
            if body == "bad":
                raise PermanentDestinationError("api", "HTTP 400")
            sent.append(body)

        def build(record: Any, params: Any) -> Any:
            extra = api_destination(url="https://api.example.com/u", body=record["x"])
            if record["x"] == "must":
                return extra
            same = api_destination(url="https://api.example.com/u", body=record["id"])
            main = api_destination(url="https://api.example.com/u", body=record["id"])
            return fan_out(extra, same, main, optional=[extra, same])

        router = destination("ut_opt", per_record=True, concurrency=1)(build)()
        records = [{"id": i, "x": x} for i, x in enumerate(["bad", "must", "b", "c"])]
        with patch.object(ApiDestination, "_request", request):
            await router.send(records, {})
        # Each record's own id once, though an optional request is equal to it.
        assert sorted(sent) == ["0", "2", "3", "b", "c", "must"]
        assert router.failed_optional == ["ApiDestination"]


class TestPerRecordRetryResumes:
    """A retry of a per-record send sends only the requests that did not complete."""

    async def test_a_retry_sends_only_the_failed_record(self):
        from reflowfy.core.retry import RetryConfig

        calls: list = []
        failed: set = set()

        async def fake_request(method, url, *, content=None, params=None, headers=None):
            record_id = json.loads(content)["id"]
            calls.append(record_id)
            if record_id == 3 and 3 not in failed:
                failed.add(3)
                raise httpx.ConnectError("reset")
            resp = MagicMock()
            resp.raise_for_status = MagicMock()
            return resp

        dest = api_destination(
            url="https://api.example.com/ingest",
            retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0),
        ).for_each_record()
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.request = fake_request
        records = [{"id": n} for n in range(1, 7)]

        await dest.send_with_retry(records)

        assert sorted(calls) == [1, 2, 3, 3, 4, 5, 6]

    async def test_a_custom_destination_writing_through_two_others_sends_both(self):
        # A custom send writing through one per-record destination and then another:
        # the second found every position marked by the first and sent nothing.
        from typing import Any, Dict, List, Optional

        from reflowfy.destinations.base import BaseDestination

        calls: Dict[str, list] = {"first": [], "second": []}

        def fake(name: str) -> Any:
            async def request(method, url, *, content=None, params=None, headers=None):
                calls[name].append(json.loads(content)["id"])
                resp = MagicMock()
                resp.raise_for_status = MagicMock()
                return resp

            return request

        first = api_destination(url="https://a.example.com/in").for_each_record()
        second = api_destination(url="https://b.example.com/in").for_each_record()
        for name, dest in (("first", first), ("second", second)):
            client = MagicMock()
            dest._open = AsyncMock(return_value=client)
            client.request = fake(name)

        class Both(BaseDestination):
            async def send(
                self, records: List[Any], metadata: Optional[Dict[str, Any]] = None
            ) -> None:
                await first.send(records, metadata)
                await second.send(records, metadata)

            async def health_check(self) -> bool:
                return True

        await Both({}).send_with_retry([{"id": n} for n in range(1, 4)])

        assert calls == {"first": [1, 2, 3], "second": [1, 2, 3]}
