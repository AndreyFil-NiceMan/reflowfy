"""Unit tests for ApiDestination."""

import base64
import json
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from reflowfy.destinations.api import ApiDestination, api_destination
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
            url="https://api.example.com/ingest", per_record=True, params={"t": "acme"}
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}, {"id": 2}, {"id": 3}])
        assert [c["json"] for c in calls] == [{"id": 1}, {"id": 2}, {"id": 3}]
        assert all(c["url"] == "https://api.example.com/ingest" for c in calls)
        assert all(c["params"] == {"t": "acme"} for c in calls)

    async def test_url_placeholders_filled_from_each_record_and_encoded(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/tenants/{tenant}/users/{user_id}",
            method="PUT",
            per_record=True,
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"tenant": "a", "user_id": 7}, {"tenant": "b c/d", "user_id": "x?y"}])
        assert [c["url"] for c in calls] == [
            "https://api.example.com/tenants/a/users/7",
            "https://api.example.com/tenants/b%20c%2Fd/users/x%3Fy",
        ]
        assert all(c["method"] == "PUT" for c in calls)

    async def test_body_field_sends_only_that_field(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/users/{id}", per_record=True, body_field="payload"
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1, "payload": {"name": "a"}}, {"id": 2, "name": "b"}])
        # Missing field → whole record, as kafka_destination does.
        assert [c["json"] for c in calls] == [{"name": "a"}, {"id": 2, "name": "b"}]
        assert [c["url"] for c in calls] == [
            "https://api.example.com/users/1",
            "https://api.example.com/users/2",
        ]

    async def test_str_payload_sent_raw(self, mock_response):
        dest = api_destination(url="https://api.example.com", per_record=True, body_field="xml")
        calls = await self._capture(dest, mock_response)
        await dest.send([{"xml": "<a/>"}])
        assert calls[0]["content"] == b"<a/>"
        assert calls[0]["json"] is None

    async def test_empty_records_send_nothing(self, mock_response):
        dest = api_destination(url="https://api.example.com", per_record=True)
        calls = await self._capture(dest, mock_response)
        await dest.send([])
        assert calls == []

    async def test_missing_placeholder_field_fails_without_request(self, mock_response):
        dest = api_destination(url="https://api.example.com/users/{user_id}", per_record=True)
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"\{user_id\}.*record 2 of 2"):
            await dest.send([{"user_id": 1}, {"name": "no id"}])
        assert calls == []  # every request is built before the first is sent

    async def test_placeholder_on_non_dict_record_fails(self, mock_response):
        dest = api_destination(url="https://api.example.com/{id}", per_record=True)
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
        dest = api_destination(url="https://api.example.com/{id}", per_record=True)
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
        dest = api_destination(url="https://api.example.com/users/{id}", per_record=True)
        resp = MagicMock()
        resp.status_code = 200
        client = MagicMock()
        dest._open = AsyncMock(return_value=client)
        client.head = AsyncMock(return_value=resp)
        assert await dest.health_check() is True
        assert client.head.await_args.args[0] == "https://api.example.com/users/"

    def test_placeholders_refused_without_per_record(self):
        with pytest.raises(ValueError, match=r"url has the placeholder \{id\}.*per_record=True"):
            api_destination(url="https://api.example.com/{id}", body={"a": 1})

    async def test_param_placeholders_filled_from_each_record(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/users/{id}",
            per_record=True,
            params={"tenant": "acme", "v": "{version}", "q": "id:{id}", "tags": "{tags}"},
        )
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
            url="https://api.example.com/x", per_record=True, params={"q": "{q}", "t": "{t}"}
        )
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
            dest = api_destination(url=url, per_record=True, params=params, params_field="query")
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
            url="https://api.example.com", per_record=True, params={"v": "{version}"}
        )
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"params\['v'\].*\{version\}.*record 2 of 2"):
            await dest.send([{"version": 1}, {"id": 2}])
        assert calls == []

    def test_param_placeholders_refused_without_per_record(self):
        with pytest.raises(ValueError, match=r"params\['v'\] has the placeholder \{version\}"):
            api_destination(url="https://api.example.com", params={"n": 1, "v": "{version}"})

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
            per_record=True,
            params={"tenant": "acme", "mode": "full"},
            params_field="query",
        )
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
        dest = api_destination(url="https://api.example.com", per_record=True, params_field="q")
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1, "q": {"a": 1}}, {"id": 2}, "raw line"])
        assert [c["params"] for c in calls] == [{"a": "1"}, None, None]
        assert calls[2]["content"] == b"raw line"

    async def test_params_field_with_body_field(self, mock_response):
        dest = api_destination(
            url="https://api.example.com",
            per_record=True,
            body_field="payload",
            params_field="query",
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"payload": {"x": 1}, "query": {"a": "1"}}])
        assert calls[0]["json"] == {"x": 1}
        assert calls[0]["params"] == {"a": "1"}

    async def test_a_large_body_is_not_kept_encoded_and_arrives_whole(
        self, mock_response, monkeypatch
    ):
        from reflowfy.destinations import record_fields

        monkeypatch.setattr(record_fields, "KEEP_ENCODED_BYTES", 8)
        dest = api_destination(url="https://api.example.com", per_record=True)
        calls = await self._capture(dest, mock_response)
        record = {"name": "é" * 20}
        await dest.send([record])
        assert [json.loads(call["content"]) for call in calls] == [record]

    async def test_params_field_not_a_dict_fails_without_request(self, mock_response):
        dest = api_destination(url="https://api.example.com", per_record=True, params_field="q")
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"'q' on record 1 of 1 must be a dict.*str"):
            await dest.send([{"q": "a=1"}])
        assert calls == []

    def test_params_field_without_per_record_rejected(self):
        with pytest.raises(ValueError, match="per_record"):
            api_destination(url="https://api.example.com", params_field="q")

    def test_params_field_same_as_body_field_rejected(self):
        with pytest.raises(ValueError, match="must differ"):
            api_destination(
                url="https://api.example.com", per_record=True, body_field="p", params_field="p"
            )

    async def test_a_body_function_chooses_what_each_record_sends(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/u/{id}", per_record=True, body=lambda r: r["x"]
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1, "x": {"a": 1}}, {"id": 2, "x": None}, {"id": 3, "x": "<a/>"}])
        assert [c["url"][-1] for c in calls] == ["1", "2", "3"]
        # A dict as JSON, None as no body, a str as it is: what body= does in one request.
        assert [c["content"] for c in calls] == [b'{"a":1}', None, b"<a/>"]

    @pytest.mark.parametrize("size", [1, 70_000])
    async def test_a_body_function_may_reuse_one_object(self, mock_response, size):
        """A large body is encoded again as it is sent: by then it was the last record's."""
        shared = {"text": "x" * size}

        def fill(record):
            shared["id"] = record["id"]
            return shared

        dest = api_destination(url="https://api.example.com/{id}", per_record=True, body=fill)
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}, {"id": 2}, {"id": 3}])
        assert [(c["url"][-1], c["json"]["id"]) for c in calls] == [("1", 1), ("2", 2), ("3", 3)]

    @pytest.mark.parametrize(
        "body, kept",
        [
            (lambda r: r, False),
            (lambda r: r["data"], False),
            (lambda r: r["data"]["x"], False),
            (lambda r: {"x": r["data"]["x"]}, True),
        ],
    )
    def test_a_large_part_of_the_record_is_not_held_twice(self, body, kept):
        dest = api_destination(url="https://api.example.com", per_record=True, body=body)
        [request] = dest._build_requests([{"data": {"x": "x" * 70_000}}])
        assert (request.body.content is not None) is kept

    async def test_a_body_value_is_sent_with_every_record(self, mock_response):
        dest = api_destination(
            url="https://api.example.com/u/{id}", per_record=True, body={"state": "{done}"}
        )
        calls = await self._capture(dest, mock_response)
        await dest.send([{"id": 1}, {"id": 2}])
        assert [(c["url"][-1], c["json"]) for c in calls] == [
            ("1", {"state": "{done}"}),
            ("2", {"state": "{done}"}),
        ]

    async def test_a_body_function_that_raises_sends_nothing(self, mock_response):
        dest = api_destination(
            url="https://api.example.com", per_record=True, body=lambda r: r["secret"]
        )
        calls = await self._capture(dest, mock_response)
        with pytest.raises(ValueError, match=r"body function failed on record 2 of 2: KeyError$"):
            await dest.send([{"secret": 1}, {"id": 2}])
        assert calls == []

    def test_a_body_function_without_per_record_rejected(self):
        with pytest.raises(ValueError, match="a body function needs per_record=True"):
            api_destination(url="https://api.example.com", body=lambda r: r)

    def test_body_with_body_field_rejected(self):
        with pytest.raises(ValueError, match="not both"):
            api_destination(
                url="https://api.example.com", per_record=True, body={"a": 1}, body_field="x"
            )

    def test_body_functions_sending_other_parts_are_other_places_for_dedup(self):
        def place(fn, record, **kwargs):
            url = "https://api.example.com"
            return api_destination(url=url, per_record=True, body=fn, **kwargs).record_place(record)

        record = {"x": 1, "y": 2}
        assert place(lambda r: r["x"], record) != place(lambda r: r["y"], record)
        assert place(lambda r: r["x"], record) == place(lambda r: r["x"], {"x": 1, "z": 9})
        assert place(lambda r: {"a": 1, "b": 2}, 0) == place(lambda r: {"b": 2, "a": 1}, 0)
        assert place(lambda r: b"1", 0) == place(lambda r: b"1", 1)
        # No body, JSON and text are three requests, also when the bytes are the same.
        assert len({place(lambda r: r, body) for body in (None, "null", 1, "1", {}, "{}")}) == 6
        # Keys that cannot be sorted together are sent, so they are told apart too.
        assert place(lambda r: {None: r["x"], "a": 1}, record) != place(
            lambda r: {None: r["y"], "a": 1}, record
        )
        assert place(lambda r: r["nope"], record) is None  # the send says it
        assert place(lambda r: r["x"], record, dedup_identity="mine") is None
        assert place(None, record) is None

    def test_body_field_without_per_record_rejected(self):
        with pytest.raises(ValueError, match="per_record"):
            api_destination(url="https://api.example.com", body_field="payload")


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
            per_record=True,
            retry_config=RetryConfig(max_attempts=2, min_wait_seconds=0),
        )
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

        first = api_destination(url="https://a.example.com/in", per_record=True)
        second = api_destination(url="https://b.example.com/in", per_record=True)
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
