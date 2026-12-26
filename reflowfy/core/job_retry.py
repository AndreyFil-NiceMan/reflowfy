"""Automatic job retries: :class:`JobRetryConfig` (opt-in, per pipeline).

A pipeline that sets ``job_retry`` has a failed job put back in the queue, after a
backoff, when its error looks transient (a source or destination that was down, a
timeout, a refused connection) instead of failing it at once::

    class Orders(AbstractPipeline[RuntimeParams]):
        name = "orders"
        job_retry = JobRetryConfig(max_retries=2, backoff_seconds=30)

The manager copies the config into every job message (``metadata["job_retry"]``) and the
worker that ran the job decides: the error matches and retries are left -> the job goes
back to ``pending`` with ``jobs.next_attempt_at = now + backoff``; otherwise it fails as
it always did. ``job_retry = None`` (the default) changes nothing.

This is not the job lease (``JOB_MAX_ATTEMPTS``): that one re-runs a job whose *worker*
disappeared (killed, OOM) and never saw an error. This one re-runs a job that *failed*.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, cast

from reflowfy.core.error_match import (
    ExceptionTypes,
    asked_wait,
    default_never_retry,
    default_retry_on,
    error_chain,
    exception_types,
    load_types,
    matches,
    type_name,
    unless_named,
)
from reflowfy.core.exceptions import failure_type
from reflowfy.core.secrets import mask_error_text

# How many earlier failures a job's stats keep (type + short message each).
ERROR_HISTORY_MAX = 5
ERROR_MESSAGE_MAX = 200


def describe_error(error: BaseException) -> Dict[str, str]:
    """One ``error_history`` entry: the type and the start of the message."""
    # Masked before it is cut: a URL's password must not survive as its first half.
    message = mask_error_text(str(error)) or ""
    if len(message) > ERROR_MESSAGE_MAX:
        message = message[: ERROR_MESSAGE_MAX - 1] + "…"
    return {"type": failure_type(error), "message": message}


@dataclass(frozen=True)
class JobRetryConfig:
    """How a failed job is retried. Set it as a pipeline's ``job_retry``.

    Args:
        max_retries: Retries after the first failure (2 = up to 3 runs in all).
        backoff_seconds: Wait before the first retry.
        multiplier: Each further retry waits this many times longer.
        max_backoff_seconds: Longest wait.
        retry_on: Errors that are retried (anywhere in the error's cause chain).
            Default: :func:`default_retry_on`.
        never_retry: Errors that are never retried, even when they match ``retry_on``
            (wins). Default: :func:`default_never_retry`, minus any class ``retry_on``
            names exactly.

    A retried job runs again from the start: records it had already sent are sent again,
    unless the pipeline uses ``enable_duplicate_records = False``.
    """

    max_retries: int = 2
    backoff_seconds: float = 30.0
    multiplier: float = 2.0
    max_backoff_seconds: float = 600.0
    retry_on: ExceptionTypes = field(default_factory=default_retry_on)
    never_retry: ExceptionTypes = field(default_factory=default_never_retry)

    def __post_init__(self) -> None:
        max_retries = cast(object, self.max_retries)
        if isinstance(max_retries, bool) or not isinstance(max_retries, int):
            raise TypeError(f"JobRetryConfig.max_retries must be an int, got {self.max_retries!r}")
        if self.max_retries < 0:
            raise ValueError(f"JobRetryConfig.max_retries must be >= 0, got {self.max_retries}")
        if self.backoff_seconds < 0 or self.max_backoff_seconds < 0:
            raise ValueError("JobRetryConfig backoff seconds must be >= 0")
        if self.multiplier < 1:
            raise ValueError(f"JobRetryConfig.multiplier must be >= 1, got {self.multiplier}")
        for name in ("retry_on", "never_retry"):
            checked = exception_types(f"JobRetryConfig.{name}", getattr(self, name))
            object.__setattr__(self, name, checked)
        if self.never_retry == default_never_retry() and self.retry_on != default_retry_on():
            # never_retry left at its default: what retry_on names exactly is retried.
            object.__setattr__(self, "never_retry", unless_named(self.never_retry, self.retry_on))

    def should_retry(self, error: BaseException) -> bool:
        """Whether this error may be retried (retries left is the caller's check)."""
        return matches(error, self.retry_on, self.never_retry)

    def why_not_retried(self, error: BaseException) -> str:
        """Which rule refuses ``error``: never_retry (naming the match) or retry_on.

        The log used to say "error is not retried" either way, so it could not be told
        whether to add the error to ``retry_on`` or take it out of ``never_retry``.
        """
        chain = error_chain(error)
        for e in chain:
            for cls in self.never_retry:
                if isinstance(e, cls):
                    name = type(e).__name__
                    match = name if cls is type(e) else f"{name}, a {cls.__name__},"
                    return f"{match} is in never_retry"
        names = ", ".join(type(e).__name__ for e in chain)
        return f"none of {names} is in retry_on"

    def delay_for(self, retry_number: int, error: Optional[BaseException] = None) -> float:
        """Seconds to wait before retry number ``retry_number`` (1 for the first).

        Exponential, capped at ``max_backoff_seconds``. A server that asked for more
        (an error with ``retry_after``, e.g. HTTP ``Retry-After``) is given it, up to
        the same cap.
        """
        try:
            delay = self.backoff_seconds * self.multiplier ** max(retry_number - 1, 0)
        except OverflowError:  # past the 1000th retry
            delay = self.max_backoff_seconds
        delay = min(delay, self.max_backoff_seconds)
        asked = asked_wait(error)
        if asked is not None:
            delay = max(delay, min(asked, self.max_backoff_seconds))
        return float(delay)

    def to_dict(self) -> Dict[str, Any]:
        """JSON form carried in the job message (exception classes by import path)."""
        return {
            "max_retries": self.max_retries,
            "backoff_seconds": self.backoff_seconds,
            "multiplier": self.multiplier,
            "max_backoff_seconds": self.max_backoff_seconds,
            # dict.fromkeys: asyncio.TimeoutError is TimeoutError since 3.11 (listed twice).
            "retry_on": list(dict.fromkeys(type_name(t) for t in self.retry_on)),
            "never_retry": list(dict.fromkeys(type_name(t) for t in self.never_retry)),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "JobRetryConfig":
        """Rebuild the config from :meth:`to_dict`. An exception class the worker cannot
        import is left out (it could not have been raised there either)."""

        return cls(
            max_retries=int(data.get("max_retries", 2)),
            backoff_seconds=float(data.get("backoff_seconds", 30.0)),
            multiplier=float(data.get("multiplier", 2.0)),
            max_backoff_seconds=float(data.get("max_backoff_seconds", 600.0)),
            retry_on=load_types(data.get("retry_on") or []),
            never_retry=load_types(data.get("never_retry") or []),
        )

    @classmethod
    def from_payload(cls, job_payload: Dict[str, Any]) -> Optional["JobRetryConfig"]:
        """The config a job message carries, or None (retries off)."""
        metadata: Any = job_payload.get("metadata")
        if not isinstance(metadata, dict):
            return None
        data: Any = cast(Dict[str, Any], metadata).get("job_retry")
        if not isinstance(data, dict):
            return None
        return cls.from_dict(cast(Dict[str, Any], data))
