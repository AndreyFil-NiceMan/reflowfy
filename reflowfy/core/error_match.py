"""Which errors are retried: the one matching rule of the two retry configs.

``RetryConfig`` (:mod:`reflowfy.core.retry`, a step inside the job) and ``JobRetryConfig``
(:mod:`reflowfy.core.job_retry`, the whole job) wait and count in their own ways; what
``retry_on`` and ``never_retry`` mean is the same for both and lives here.
"""

import asyncio
import importlib
import socket
from typing import Any, Iterable, List, Optional, Tuple, Type, cast

from reflowfy.core.exceptions import (
    DestinationError,
    PermanentDestinationError,
    RecordValidationError,
    SourceError,
    StepOutputError,
)

ExceptionTypes = Tuple[Type[BaseException], ...]


def exception_types(owner: str, value: Any) -> ExceptionTypes:
    """``value`` as a tuple of exception classes (a single class is accepted), or ``TypeError``."""
    if isinstance(value, type):
        value = (value,)
    if not isinstance(value, tuple) or not all(
        isinstance(t, type) and issubclass(t, BaseException) for t in cast(Tuple[Any, ...], value)
    ):
        raise TypeError(f"{owner} must be a tuple of exception classes")
    return cast(ExceptionTypes, value)


def matches(error: BaseException, retry_on: ExceptionTypes, never_retry: ExceptionTypes) -> bool:
    """Whether ``error``, or anything it wraps, is in ``retry_on`` and none of it is in
    ``never_retry``, which wins."""
    chain = error_chain(error)
    if any(isinstance(e, never_retry) for e in chain):
        return False
    return any(isinstance(e, retry_on) for e in chain)


def asked_wait(error: Optional[BaseException]) -> Optional[float]:
    """The seconds ``error``, or what it wraps, asks to wait (``retry_after``, an HTTP
    ``Retry-After``), or None."""
    for e in error_chain(error) if error is not None else []:
        retry_after = getattr(e, "retry_after", None)
        if isinstance(retry_after, (int, float)) and not isinstance(retry_after, bool):
            return float(retry_after)
    return None


def error_chain(error: BaseException) -> List[BaseException]:
    """``error`` and what it wraps (``raise ... from`` and ``original_error``), outermost first.

    The framework wraps user errors (``pipeline_step`` turns a ``SourceError`` from a
    hook into a ``PipelineError``), so a match is looked for along the whole chain.
    """
    chain: List[BaseException] = []
    current: Optional[BaseException] = error
    while current is not None and current not in chain and len(chain) < 10:
        chain.append(current)
        wrapped = current.__cause__ or getattr(current, "original_error", None)
        current = wrapped if isinstance(wrapped, BaseException) else None
    return chain


def default_retry_on() -> ExceptionTypes:
    """What is retried unless a pipeline says otherwise: errors of something outside the job.

    A source or destination that failed, a timeout, a refused or reset connection.
    """
    import httpx

    # dict.fromkeys: asyncio.TimeoutError is TimeoutError since 3.11, listed once, so a
    # config read back from a job message equals the one that wrote it.
    return tuple(
        dict.fromkeys(
            (
                SourceError,
                DestinationError,
                TimeoutError,
                asyncio.TimeoutError,
                ConnectionError,
                socket.gaierror,
                httpx.TransportError,
            )
        )
    )


def default_never_retry() -> ExceptionTypes:
    """What is never retried: bad data and bugs, which fail the same way every time.

    ``never_retry`` wins over ``retry_on``: a ``PermanentDestinationError`` (an HTTP 4xx)
    is a ``DestinationError`` but is not retried. ``TemplateError`` is a ``ValueError``.
    """
    return (
        RecordValidationError,
        StepOutputError,
        PermanentDestinationError,
        KeyError,
        TypeError,
        ValueError,
    )


def unless_named(never_retry: ExceptionTypes, retry_on: ExceptionTypes) -> ExceptionTypes:
    """The default ``never_retry`` minus the classes ``retry_on`` names exactly.

    ``retry_on=(KeyError,)`` used to do nothing: ``KeyError`` is in the default
    ``never_retry``, which wins. A class named on purpose is retried; a subclass of one
    is not freed (``retry_on=(DestinationError,)`` still never retries an HTTP 4xx).
    """
    return tuple(t for t in never_retry if t not in retry_on)


def type_name(error_type: Type[BaseException]) -> str:
    return f"{error_type.__module__}.{error_type.__qualname__}"


def load_type(name: str) -> Optional[Type[BaseException]]:
    """The exception class named ``module.Qual.Name``, or None if it cannot be found."""
    module_name, _, qualname = name.rpartition(".")
    # A nested class (module.Outer.Inner): walk back until a module imports.
    parts: List[str] = [qualname]
    while module_name:
        try:
            obj: Any = importlib.import_module(module_name)
        except ImportError:
            module_name, _, head = module_name.rpartition(".")
            parts.insert(0, head)
            continue
        for part in parts:
            obj = getattr(obj, part, None)
            if obj is None:
                return None
        if isinstance(obj, type) and issubclass(obj, BaseException):
            return obj
        return None
    return None


def load_types(names: Iterable[Any]) -> ExceptionTypes:
    """The classes of :func:`type_name` names; one that cannot be found is left out."""
    found = (load_type(str(name)) for name in names)
    return tuple(t for t in found if t is not None)
