"""api_destination errors: what is retried, how long it waits, what the message says.

- 4xx other than 408/425/429 → PermanentDestinationError, sent once (not retried).
- 429/503 honour Retry-After (seconds or HTTP date), capped at max_wait_seconds.
- Messages carry status, type and size — never the body; the body is a debug log,
  truncated to 200 characters. The id_based_api source formats its errors the same way.
- Health check: one retry before failing; a healthy result is cached for 30 s per host
  when the destination is pooled.
"""

import asyncio
import email.utils
import logging
import time
import traceback
from typing import Any, Callable, List
from unittest.mock import AsyncMock

import httpx
import pytest

import reflowfy.destinations.pool as pool_mod
from reflowfy.core.http_errors import (
    describe_response,
    is_permanent,
    log_response_body,
    retry_after_seconds,
)
from reflowfy.destinations.api import ApiDestination, api_destination
from reflowfy.destinations.base import RetryConfig
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.destinations.pool import loop_pool_scope

Handler = Callable[[httpx.Request], httpx.Response]


@pytest.fixture
def transport(monkeypatch: pytest.MonkeyPatch) -> Callable[[Handler], List[httpx.Request]]:
    real = httpx.AsyncClient

    def install(handler: Handler) -> List[httpx.Request]:
        seen: List[httpx.Request] = []

        def recording(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return handler(request)

        mock = httpx.MockTransport(recording)
        monkeypatch.setattr(
            httpx, "AsyncClient", lambda **kw: real(transport=mock, **kw)  # type: ignore[misc]
        )
        return seen

    return install


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> List[float]:
    """Every asyncio.sleep the retry loop asked for, without waiting."""
    waited: List[float] = []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds: float, *args: Any, **kwargs: Any) -> None:
        waited.append(seconds)
        await real_sleep(0)  # the pool's sweeper sleeps in a loop: never yielding, it hung here

    monkeypatch.setattr("asyncio.sleep", fake_sleep)
    return waited


def _resp(status: int, **kw: Any) -> httpx.Response:
    return httpx.Response(status, request=httpx.Request("POST", "https://sink.test/in"), **kw)


RETRY = RetryConfig(max_attempts=3, min_wait_seconds=1, max_wait_seconds=10, multiplier=1)


# ---------------------------------------------------------------- the helpers


class TestDescribe:
    def test_status_type_and_size(self):
        resp = _resp(404, json={"secret": "x" * 790})
        assert describe_response(resp) == (
            f"HTTP 404 Not Found (application/json, {len(resp.content)} bytes)"
        )

    def test_charset_is_dropped_and_an_empty_body_still_has_a_size(self):
        assert (
            describe_response(_resp(500, headers={"content-type": "text/html; charset=utf-8"}))
            == "HTTP 500 Internal Server Error (text/html, 0 bytes)"
        )
        assert describe_response(_resp(500)) == "HTTP 500 Internal Server Error (0 bytes)"

    def test_unknown_status_and_unread_streams(self):
        stream = httpx.Response(
            599,
            headers={"content-length": "42"},
            stream=httpx.ByteStream(b"x" * 42),
            request=httpx.Request("GET", "https://x"),
        )
        assert describe_response(stream) == "HTTP 599 (42 bytes)"

    @pytest.mark.parametrize(
        "status,permanent",
        [
            (400, True),
            (401, True),
            (404, True),
            (422, True),
            (408, False),
            (425, False),
            (429, False),
            (500, False),
            (503, False),
            (302, True),
        ],
    )
    def test_is_permanent(self, status: int, permanent: bool):
        assert is_permanent(status) is permanent

    def test_retry_after_seconds(self):
        assert retry_after_seconds(_resp(429, headers={"retry-after": "7"})) == 7.0
        assert retry_after_seconds(_resp(503, headers={"retry-after": " 2.5 "})) == 2.5
        assert retry_after_seconds(_resp(503, headers={"retry-after": "-3"})) == 0.0
        assert retry_after_seconds(_resp(503, headers={"retry-after": "nan"})) is None
        assert retry_after_seconds(_resp(503, headers={"retry-after": "soon"})) is None
        assert retry_after_seconds(_resp(503)) is None
        assert retry_after_seconds(_resp(500, headers={"retry-after": "7"})) is None  # not 429/503

    def test_retry_after_http_date(self):
        future = email.utils.formatdate(time.time() + 120, usegmt=True)
        waited = retry_after_seconds(_resp(429, headers={"retry-after": future}))
        assert waited is not None and 100 < waited <= 120
        past = email.utils.formatdate(time.time() - 120, usegmt=True)
        assert retry_after_seconds(_resp(429, headers={"retry-after": past})) == 0.0
        naive = "Mon, 01 Jan 2001 00:00:00 -0000"  # no zone: read as UTC
        assert retry_after_seconds(_resp(429, headers={"retry-after": naive})) == 0.0

    def test_body_is_logged_at_debug_only_and_truncated(self, caplog: pytest.LogCaptureFixture):
        logger = logging.getLogger("test.http_errors")
        resp = _resp(400, text="y" * 500)
        logger.setLevel(logging.INFO)
        with caplog.at_level(logging.INFO, logger="test.http_errors"):
            log_response_body(logger, resp, "owner")
        assert caplog.records == []
        logger.setLevel(logging.DEBUG)
        with caplog.at_level(logging.DEBUG, logger="test.http_errors"):
            log_response_body(logger, resp, "owner")
        (record,) = caplog.records
        assert record.getMessage().endswith(": " + "y" * 200)

    def test_an_unreadable_body_is_not_logged(self, caplog: pytest.LogCaptureFixture):
        logger = logging.getLogger("test.http_errors.unread")
        logger.setLevel(logging.DEBUG)
        resp = httpx.Response(
            400, stream=httpx.ByteStream(b"x"), request=httpx.Request("GET", "https://x")
        )
        with caplog.at_level(logging.DEBUG, logger="test.http_errors.unread"):
            log_response_body(logger, resp, "owner")
        assert caplog.records == []


# ---------------------------------------------------------------- retries


class TestRetries:
    async def test_a_4xx_is_permanent_and_sent_once(self, transport, sleeps):
        seen = transport(lambda r: httpx.Response(404, json={"error": "no such thing"}))
        dest = api_destination(url="https://sink.test/in", body={"a": 1}, retry_config=RETRY)
        with pytest.raises(PermanentDestinationError) as exc:
            await dest.send_with_retry([])
        assert len(seen) == 1 and sleeps == []
        message = str(exc.value)
        assert "HTTP 404 Not Found (application/json, 25 bytes)" in message
        assert "not retried" in message and "no such thing" not in message

    @pytest.mark.parametrize("status", [408, 425, 429, 500, 502])
    async def test_retryable_statuses_are_retried(self, transport, sleeps, status: int):
        seen = transport(lambda r: httpx.Response(status))
        dest = api_destination(url="https://sink.test/in", body={}, retry_config=RETRY)
        with pytest.raises(DestinationError) as exc:
            await dest.send_with_retry([])
        assert not isinstance(exc.value, PermanentDestinationError)
        assert len(seen) == 3

    async def test_retry_after_is_honoured(self, transport, sleeps):
        statuses = iter([_r(429, "3"), _r(503, "4"), httpx.Response(200)])
        seen = transport(lambda r: next(statuses))
        dest = api_destination(url="https://sink.test/in", body={}, retry_config=RETRY)
        await dest.send_with_retry([])
        assert len(seen) == 3 and sleeps == [3.0, 4.0]

    async def test_retry_after_is_capped_at_max_wait(self, transport, sleeps):
        statuses = iter([_r(429, "3600"), httpx.Response(200)])
        transport(lambda r: next(statuses))
        dest = api_destination(url="https://sink.test/in", body={}, retry_config=RETRY)
        await dest.send_with_retry([])
        assert sleeps == [10.0]

    async def test_without_retry_after_the_backoff_applies(self, transport, sleeps):
        statuses = iter([httpx.Response(503), httpx.Response(200)])
        transport(lambda r: next(statuses))
        dest = api_destination(url="https://sink.test/in", body={}, retry_config=RETRY)
        await dest.send_with_retry([])
        assert sleeps == [1.0]

    async def test_per_record_keeps_the_class_and_retry_after(self, transport, sleeps):
        statuses = iter([_r(429, "2"), httpx.Response(200), httpx.Response(200)])
        seen = transport(lambda r: next(statuses))
        dest = api_destination(url="https://sink.test/{id}", retry_config=RETRY).for_each_record()
        await dest.send_with_retry([{"id": 1}])
        assert sleeps == [2.0] and len(seen) == 2

        transport(lambda r: httpx.Response(403))
        dest = api_destination(url="https://sink.test/{id}", retry_config=RETRY).for_each_record()
        with pytest.raises(PermanentDestinationError, match=r"record 1 of 1: HTTP 403 Forbidden"):
            await dest.send_with_retry([{"id": 1}])

    def test_errors_keep_their_reason_and_retry_after(self):
        err = DestinationError("api", "HTTP 503", retry_after=5)
        assert (err.reason, err.retry_after) == ("HTTP 503", 5)
        assert isinstance(PermanentDestinationError("api", "x"), DestinationError)


def _r(status: int, retry_after: str) -> httpx.Response:
    return httpx.Response(status, headers={"retry-after": retry_after})


# ---------------------------------------------------------------- health check


class TestHealth:
    async def test_one_retry_recovers(self, transport, sleeps):
        statuses = iter([503, 200])
        seen = transport(lambda r: httpx.Response(next(statuses)))
        assert await api_destination(url="https://sink.test/in").health_check()
        assert [r.method for r in seen] == ["HEAD", "HEAD"]
        assert sleeps == [1.0]

    async def test_cached_per_host_for_30s_in_a_pool(self, transport, monkeypatch):
        seen = transport(lambda r: httpx.Response(200))
        now = [1000.0]
        monkeypatch.setattr(pool_mod.time, "monotonic", lambda: now[0])
        async with loop_pool_scope():
            for path in ("/a", "/b", "/c"):  # three destinations, one host
                dest = api_destination(url=f"https://sink.test{path}")
                assert await dest.health_check()
                await dest.close()
            assert len(seen) == 1
            now[0] += 31
            assert await api_destination(url="https://sink.test/d").health_check()
            assert len(seen) == 2

    async def test_an_unhealthy_result_is_not_cached(self, transport, sleeps):
        statuses = iter([503, 503, 200])
        seen = transport(lambda r: httpx.Response(next(statuses)))
        async with loop_pool_scope():
            dest = api_destination(url="https://sink.test/in")
            assert not await dest.health_check()
            assert await dest.health_check()  # probed again: the host came back
            assert await dest.health_check()  # now cached
        assert len(seen) == 3

    async def test_a_5xx_probe_is_logged_with_its_status(self, transport, sleeps, caplog):
        # The job failed with "destination health check failed" and nothing else.
        transport(lambda r: httpx.Response(502))
        with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.api"):
            assert not await api_destination(url="https://sink.test/in?k=1").health_check()
        lines = [r for r in caplog.records if getattr(r, "event", None) == "health_check_failed"]
        assert lines and lines[0].getMessage().startswith(
            "API destination health check failed: HEAD https://sink.test answered HTTP 502"
        )
        assert getattr(lines[0], "status_code") == 502

    async def test_a_server_that_does_not_implement_head_is_healthy(self, transport, sleeps):
        # http.server answers 501 to HEAD/OPTIONS it has no handler for: it is up.
        seen = transport(lambda r: httpx.Response(501))
        assert await api_destination(url="https://sink.test/in").health_check()
        assert [r.method for r in seen] == ["HEAD"]

    async def test_the_options_probe_is_named_when_head_raised(self, transport, sleeps, caplog):
        def answer(request: httpx.Request) -> httpx.Response:
            if request.method == "HEAD":
                raise httpx.RemoteProtocolError("HEAD refused")
            return httpx.Response(503)

        transport(answer)
        with caplog.at_level(logging.WARNING, logger="reflowfy.destinations.api"):
            assert not await api_destination(url="https://sink.test/in").health_check()
        assert any(
            "OPTIONS https://sink.test answered HTTP 503" in r.getMessage() for r in caplog.records
        )

    async def test_different_hosts_are_probed_separately(self, transport):
        seen = transport(lambda r: httpx.Response(200))
        async with loop_pool_scope():
            assert await api_destination(url="https://a.test/x").health_check()
            assert await api_destination(url="https://b.test/x").health_check()
        assert sorted(r.url.host for r in seen) == ["a.test", "b.test"]

    async def test_no_key_means_no_cache(self):
        class NoKey(ApiDestination):
            probes = 0

            def health_key(self) -> Any:
                return None

            async def health_check(self) -> bool:
                async def probe() -> bool:
                    NoKey.probes += 1
                    return True

                return await self._cached_health(probe)

        async with loop_pool_scope():
            dest = NoKey(url="http://a.test")
            await dest.health_check()
            await dest.health_check()
        assert NoKey.probes == 2


# ---------------------------------------------------------------- the id_based_api source


def test_source_errors_carry_no_body(monkeypatch: pytest.MonkeyPatch):
    from reflowfy.sources import id_based_api_source
    from reflowfy.sources.api import logger as source_logger
    from reflowfy.core.exceptions import SourceError
    from test_worker_executor_paths import capture_logs  # type: ignore[import-not-found]

    real = httpx.Client
    mock = httpx.MockTransport(
        lambda r: httpx.Response(500, text="stack trace with password=hunter2")
    )
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: real(transport=mock, **kw)  # type: ignore[misc]
    )
    with capture_logs(source_logger.name) as logs:
        with pytest.raises(SourceError) as exc:
            id_based_api_source("https://api.test", "/b").fetch({})
    assert str(exc.value).endswith("HTTP 500 Internal Server Error (text/plain, 33 bytes)")
    assert "hunter2" not in str(exc.value)
    assert any("hunter2" in m for m in logs)  # at debug level only


class TestRequestsHttpxRefusesToBuild:
    """httpx quotes a header value it refuses ("Illegal header value b'Bearer …'"):
    the token or a record value went into the job's error, and it was retried."""

    @staticmethod
    def _failing(error: Exception) -> Any:
        dest = api_destination(
            url="http://h/x",
            retry_config=RetryConfig(max_attempts=3, min_wait_seconds=0, max_wait_seconds=0),
        )
        calls: List[int] = []

        async def request(*args: Any, **kwargs: Any) -> Any:
            calls.append(1)
            raise error

        async def client() -> Any:
            return type("C", (), {"request": staticmethod(request)})()

        setattr(dest, "_open", client)
        return dest, calls

    @pytest.mark.parametrize(
        "error",
        [
            httpx.LocalProtocolError("Illegal header value b'Bearer SECRET-\\nX'"),
            httpx.UnsupportedProtocol("Request URL has an unsupported protocol 'ftp://'."),
            httpx.InvalidURL("Invalid non-printable ASCII character in URL, 'SECRET\\n'"),
        ],
    )
    async def test_it_fails_once_naming_only_the_type(self, error: Exception) -> None:
        dest, calls = self._failing(error)

        with pytest.raises(PermanentDestinationError) as info:
            await dest.send_with_retry([{"id": 1}])

        assert (
            str(info.value) == f"Destination 'api' error: Invalid request: {type(error).__name__}"
        )
        assert "SECRET" not in str(info.value) and calls == [1]
        # Nor in the traceback the worker stores: httpx's own error is not chained.
        assert "SECRET" not in "".join(traceback.format_exception(info.value))

    async def test_an_error_with_no_message_still_names_its_type(self) -> None:
        dest, _ = self._failing(httpx.ReadTimeout(""))

        with pytest.raises(DestinationError, match=r"Request failed: ReadTimeout \(to http://h\)$"):
            await dest.send([{"id": 1}])

    async def test_a_connection_error_names_the_host_not_the_path_or_credentials(self) -> None:
        dest = api_destination(url="https://user:SECRET@api.example.com:8443/users/7?t=1")
        client = type(
            "C", (), {"request": staticmethod(self._raise(httpx.ConnectError("refused")))}
        )()
        dest._open = AsyncMock(return_value=client)

        with pytest.raises(DestinationError) as info:
            await dest.send([{"id": 1}])

        assert str(info.value).endswith(
            "Request failed: ConnectError: refused (to https://api.example.com:8443)"
        )
        assert "SECRET" not in str(info.value) and "users" not in str(info.value)

    @staticmethod
    def _raise(error: Exception) -> Any:
        async def request(*args: Any, **kwargs: Any) -> Any:
            raise error

        return request

    def test_origin_of_a_url_that_cannot_be_parsed(self) -> None:
        from reflowfy.destinations.api import origin

        assert origin("not a url") == "(invalid URL)"
        assert origin("http://h.example/a?b=1") == "http://h.example"

    def test_origin_keeps_the_brackets_of_an_ipv6_address(self) -> None:
        from reflowfy.destinations.api import origin

        assert origin("http://user:pw@[::1]:8080/x?k=v") == "http://[::1]:8080"

    def test_the_health_log_withholds_a_header_value(self, caplog) -> None:
        from reflowfy.core.health import log_unhealthy

        with caplog.at_level(logging.WARNING):
            log_unhealthy(
                logging.getLogger("t"),
                "API destination",
                httpx.LocalProtocolError("b'Bearer SECRET'"),
            )

        assert "SECRET" not in caplog.text and "message withheld" in caplog.text


class TestTimeoutIsCheckedWhenBuilt:
    """A bad timeout failed at the first request as ``Invalid request: TypeError``,
    naming no option, and permanently (never retried)."""

    @pytest.mark.parametrize("bad", ["bad", 0, -1, float("nan"), True, [5]])
    def test_a_bad_timeout_is_refused_naming_the_option(self, bad: Any):
        with pytest.raises(ValueError, match=r"timeout= must be a number of seconds > 0"):
            api_destination(url="http://h", timeout=bad)

    @pytest.mark.parametrize("good", [0.5, 30, None])
    def test_a_good_timeout_is_kept(self, good: Any):
        assert api_destination(url="http://h", timeout=good).config["timeout"] == good


class TestQueryValuesAndGetBodies:
    """A dict in a query param went out as a Python repr (``v={'a': 1}``); a GET body was
    sent although many servers drop or refuse it."""

    @pytest.mark.parametrize("bad", [{"a": 1}, [1, {"a": 1}], [[1, 2]]])
    def test_a_dict_or_nested_list_query_value_fails_before_any_request(self, bad: Any):
        dest = api_destination(url="http://h/u/{id}", params={"v": "{v}"}).for_each_record()
        records = [{"id": 1, "v": 1}, {"id": 2, "v": bad}]
        with pytest.raises(ValueError, match=r"params\['v'\] on record 2 of 2 is a (dict|list)"):
            dest.check_messages(records)

    @pytest.mark.parametrize("good", [1, "x", None, True, [1, "a"]])
    def test_scalars_and_flat_lists_pass(self, good: Any):
        dest = api_destination(url="http://h/u", params={"v": "{v}"}).for_each_record()
        dest.check_messages([{"v": good}])

    @pytest.mark.parametrize("method", ["GET", "head"])
    def test_a_body_with_get_or_head_is_refused_when_built(self, method: str):
        with pytest.raises(ValueError, match=f"method={method.upper()} sends no body"):
            api_destination(url="http://h", method=method, body={"n": 1})
        api_destination(url="http://h", method=method, params={"n": 1})


@pytest.mark.parametrize("per_record", [True, False])
async def test_a_url_that_is_none_is_refused_without_its_value(per_record: bool) -> None:
    made = api_destination(
        url="http://h/x\x01SECRET",
        params={"v": 1},
        body=None if per_record else {},
    )
    if per_record:
        made = made.for_each_record()
    with pytest.raises(PermanentDestinationError, match="not a valid one") as raised:
        await made.send([{"id": 1}])
    assert "SECRET" not in str(raised.value)
