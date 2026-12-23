"""The HTTP access log of the API and the manager, with credentials hidden.

A pipeline's scalar parameters are query parameters of its ``/run`` route, so
uvicorn's access line (``"POST /pipelines/x/run?api_token=… HTTP/1.1" 200``) used to
write a credential passed that way in clear text. :class:`RedactQueryFilter` rewrites
the path of each access record: the value of a credential-named query parameter
(:func:`~reflowfy.core.secrets.is_sensitive_query_key`) becomes ``***`` and the password of
any ``scheme://user:password@`` URL in a value is masked. So is the run's reason
(``run_reason``): a person's own words, kept on the execution and never logged.
"""

import copy
import logging
from typing import Any, Dict, Tuple
from urllib.parse import parse_qsl

from reflowfy.core.run_reason import RUN_REASON_PARAM
from reflowfy.core.secrets import REDACTED, is_sensitive_query_key, mask_url_password

# uvicorn's access record: args = (client_addr, method, full_path, http_version, status)
_PATH_ARG = 2


def _is_hidden(key: str) -> bool:
    return key == RUN_REASON_PARAM or is_sensitive_query_key(key)


def redact_path(path: str) -> str:
    """``/run?api_token=x&n=1`` → ``/run?api_token=***&n=1``; a path with no query as is."""
    base, sep, query = path.partition("?")
    if not sep or not query:
        return path
    pairs = parse_qsl(query, keep_blank_values=True)
    redacted = [
        (key, REDACTED if _is_hidden(key) else mask_url_password(value)) for key, value in pairs
    ]
    if redacted == pairs:
        return path
    # For reading, not for requesting: values are shown decoded.
    return f"{base}?" + "&".join(f"{key}={value}" for key, value in redacted)


class RedactQueryFilter(logging.Filter):
    """Hide credentials in the request path of a uvicorn access record."""

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and len(args) > _PATH_ARG:
            items: Tuple[Any, ...] = args
            path = items[_PATH_ARG]
            if isinstance(path, str):
                masked = redact_path(path)
                if masked != path:
                    record.args = items[:_PATH_ARG] + (masked,) + items[_PATH_ARG + 1 :]
        return True


def uvicorn_log_config() -> Dict[str, Any]:
    """uvicorn's default logging config with :class:`RedactQueryFilter` on its access log."""
    from uvicorn.config import LOGGING_CONFIG

    config: Dict[str, Any] = copy.deepcopy(LOGGING_CONFIG)
    config.setdefault("filters", {})["redact_query"] = {"()": RedactQueryFilter}
    config["handlers"]["access"]["filters"] = ["redact_query"]
    return config
