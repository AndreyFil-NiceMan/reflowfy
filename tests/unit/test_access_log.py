"""The services' HTTP access log hides credentials passed as query parameters
(observability/access_log.py, wired into both services' ``main()``)."""

import io
import logging
from typing import Any, Dict, List

import pytest

from reflowfy.observability.access_log import (
    RedactQueryFilter,
    redact_path,
    uvicorn_log_config,
)


class TestRedactPath:
    @pytest.mark.parametrize(
        "path, expected",
        [
            ("/pipelines/x/run?api_token=s3cr3t&n=1", "/pipelines/x/run?api_token=***&n=1"),
            ("/run?token=a&password=b&api_key=c", "/run?token=***&password=***&api_key=***"),
            ("/run?X-Api-Key=k&Authorization=Bearer%20t", "/run?X-Api-Key=***&Authorization=***"),
            # A URL in a value keeps its user and host; its password goes.
            (
                "/run?url=postgresql://u:pw@h/db&mode=local",
                "/run?url=postgresql://u:***@h/db&mode=local",
            ),
            # Encoded the way a client sends it: decoded for reading, still masked.
            ("/run?url=postgresql%3A%2F%2Fu%3Apw%40h%2Fdb", "/run?url=postgresql://u:***@h/db"),
            ("/run?token=", "/run?token=***"),
        ],
    )
    def test_credentials_in_the_query_are_masked(self, path: str, expected: str) -> None:
        assert redact_path(path) == expected

    @pytest.mark.parametrize(
        "path",
        ["/health", "/run?", "/run?n=1&env=prod", "/run?url=https://example.com/x", "/a%20b?n=1"],
    )
    def test_a_path_with_nothing_to_hide_is_returned_as_is(self, path: str) -> None:
        assert redact_path(path) == path


def _access_record(*args: Any) -> logging.LogRecord:
    return logging.LogRecord(
        "uvicorn.access", logging.INFO, __file__, 1, '%s - "%s %s HTTP/%s" %d', args, None
    )


class TestRedactQueryFilter:
    def test_the_path_argument_of_an_access_record_is_rewritten(self) -> None:
        record = _access_record("1.2.3.4:5", "POST", "/run?token=s3cr3t&n=1", "1.1", 202)

        assert RedactQueryFilter().filter(record) is True

        assert record.args == ("1.2.3.4:5", "POST", "/run?token=***&n=1", "1.1", 202)
        assert "s3cr3t" not in record.getMessage()
        assert record.getMessage() == '1.2.3.4:5 - "POST /run?token=***&n=1 HTTP/1.1" 202'

    def test_a_clean_record_is_left_alone(self) -> None:
        args = ("1.2.3.4:5", "GET", "/health", "1.1", 200)
        record = _access_record(*args)
        assert RedactQueryFilter().filter(record) is True
        assert record.args == args

    @pytest.mark.parametrize("args", [(), ("a", "b"), ("a", "b", 3, "1.1", 200)])
    def test_records_of_another_shape_pass_unchanged(self, args: Any) -> None:
        record = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", args, None)
        before = record.args
        assert RedactQueryFilter().filter(record) is True
        assert record.args == before

    def test_a_record_with_a_mapping_for_args_passes(self) -> None:
        record = logging.LogRecord("x", logging.INFO, __file__, 1, "%(a)s", ({"a": 1},), None)
        assert RedactQueryFilter().filter(record) is True
        assert record.args == {"a": 1}


class TestUvicornLogConfig:
    def test_the_access_handler_carries_the_filter(self) -> None:
        config = uvicorn_log_config()
        assert config["filters"]["redact_query"] == {"()": RedactQueryFilter}
        assert config["handlers"]["access"]["filters"] == ["redact_query"]
        assert "filters" not in config["handlers"]["default"]  # only the access log

    def test_uvicorns_own_config_is_not_changed(self) -> None:
        from uvicorn.config import LOGGING_CONFIG

        uvicorn_log_config()
        assert "filters" not in LOGGING_CONFIG["handlers"]["access"]
        assert "redact_query" not in LOGGING_CONFIG.get("filters", {})

    def test_a_handler_built_from_it_writes_no_credential(self) -> None:
        config = uvicorn_log_config()
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        for name in config["handlers"]["access"]["filters"]:
            handler.addFilter(config["filters"][name]["()"]())
        logger = logging.Logger("access-log-test")  # not registered: no global state
        logger.addHandler(handler)

        logger.info('%s - "%s %s HTTP/%s" %d', "c:1", "POST", "/run?api_token=s3cr3t", "1.1", 200)

        assert "s3cr3t" not in stream.getvalue()
        assert '"POST /run?api_token=*** HTTP/1.1" 200' in stream.getvalue()


def _serve(monkeypatch) -> List[Dict[str, Any]]:
    from reflowfy.core import serving

    served: List[Dict[str, Any]] = []

    def run(self: Any) -> None:
        config = self.config
        self.started = True
        served.append(
            {
                "app": config.app,
                "host": config.host,
                "port": config.port,
                "log_config": config.log_config,
            }
        )

    monkeypatch.setattr(serving.StreamingServer, "run", run)
    # Building a uvicorn Config applies its log config to the whole process.
    monkeypatch.setattr(serving.uvicorn.Config, "configure_logging", lambda self: None)
    return served


def _has_the_filter(log_config: Any) -> bool:
    return (
        isinstance(log_config, dict)
        and log_config["handlers"]["access"]["filters"] == ["redact_query"]
        and log_config["filters"]["redact_query"] == {"()": RedactQueryFilter}
    )


def test_the_manager_serves_with_the_redacting_log_config(monkeypatch) -> None:
    import reflowfy.reflow_manager.app as manager_app

    served = _serve(monkeypatch)
    monkeypatch.setenv("HOST", "127.0.0.1")
    monkeypatch.setenv("PORT", "9102")

    manager_app.main()

    (call,) = served
    assert (call["app"], call["host"], call["port"]) == (manager_app.app, "127.0.0.1", 9102)
    assert _has_the_filter(call["log_config"])


def test_the_api_serves_with_the_redacting_log_config(monkeypatch) -> None:
    import reflowfy.api.app as api_app

    served = _serve(monkeypatch)
    monkeypatch.setattr(api_app, "setup_logging", lambda service_name="api": None)
    monkeypatch.setattr(api_app, "discover_and_load_pipelines", lambda: None)
    monkeypatch.setattr(api_app, "setup_pipeline_routes", lambda app: None)

    api_app.main()

    (call,) = served
    assert _has_the_filter(call["log_config"])
