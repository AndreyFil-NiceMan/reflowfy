"""Why a connector's health probe failed.

A probe returns ``False`` rather than raising, and the caller only logs that the
check failed; without this the cause (refused connection, bad credentials, DNS) was
gone. The message has URL passwords masked: a driver error often quotes the
connection URL.
"""

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Generator, List, Optional

import httpx

from reflowfy.core.secrets import mask_url_passwords_in_text

# The reasons of the probes that failed inside a ``health_reasons()`` scope. A list,
# not a value: a destination with several groups probes them in tasks of their own,
# which share this list but not a value set in them.
_reasons: ContextVar[Optional[List[str]]] = ContextVar("health_reasons", default=None)


@contextmanager
def health_reasons() -> Generator[List[str], None, None]:
    """Collect why the health checks run inside the block failed.

    The caller that fails the job on an unhealthy destination puts them in its error
    (:func:`unhealthy_message`): it used to say only "destination health check
    failed", the cause being in a warning line.
    """
    reasons: List[str] = []
    token = _reasons.set(reasons)
    try:
        yield reasons
    finally:
        _reasons.reset(token)


def note_unhealthy(reason: str) -> None:
    """Add ``reason`` to the enclosing :func:`health_reasons` scope, if any."""
    reasons = _reasons.get()
    if reasons is not None and reason not in reasons:
        reasons.append(reason)


def unhealthy_message(reasons: List[str]) -> str:
    """The error of a job whose destination is unhealthy, with what the probes saw."""
    if not reasons:
        return "Destination health check failed"
    return "Destination health check failed: " + "; ".join(reasons)


def log_unhealthy(log: Any, what: str, exc: BaseException) -> bool:
    """Log ``health_check_failed`` for ``what`` (e.g. "SQL source"); returns False."""
    detail = (
        # httpx refusing a header quotes its value (an auth token, a record value).
        "(message withheld: it can quote a header value)"
        if isinstance(exc, httpx.LocalProtocolError)
        else mask_url_passwords_in_text(str(exc))
    )
    log.warning(
        "%s health check failed: %s: %s",
        what,
        type(exc).__name__,
        detail,
        extra={"event": "health_check_failed", "error_type": type(exc).__name__},
    )
    note_unhealthy(f"{what}: {type(exc).__name__}: {detail}")
    return False


__all__ = ["health_reasons", "log_unhealthy", "note_unhealthy", "unhealthy_message"]
