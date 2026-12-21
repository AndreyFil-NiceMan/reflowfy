"""A pipeline's record rate limit as the destinations see it: the job's pacer, if any.

The worker enters :func:`record_rate_scope` around a job's send with the job's pacer
(:class:`reflowfy.execution.record_rate.JobPacer`); destinations read it with
:func:`current_pacer` and take one token per record they hand on. Kept in ``core`` (a
protocol and a ``ContextVar``) so destinations need not import ``execution``. Outside
a scope — ``reflowfy test``, ``reflowfy.testing``, a pipeline with no record limit —
there is no pacer and nothing waits.

Only a record's first attempt costs a token: :func:`first_attempts` marks one send
(retries included) and :func:`pay_once` skips a request that already paid in it.
"""

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, Generator, List, Optional, Protocol, Set

from reflowfy.core.async_utils import call_hook
from reflowfy.core.exceptions import PipelineError

logger = logging.getLogger(__name__)


class RecordPacer(Protocol):
    """Hands out record tokens for one job (see ``execution.record_rate.JobPacer``)."""

    @property
    def slice_size(self) -> int:
        """Records a sliceable destination sends per token request (about a second's worth)."""
        ...

    async def acquire(self, n: int) -> None:
        """Return once ``n`` tokens are held; raise :class:`RecordRateStopped` if the run ended."""
        ...


class RecordRateStopped(PipelineError):
    """The execution ended (cancelled or failed) while this job was waiting for tokens.

    Its record bucket is gone, so nothing more may be sent: the job stops and ends
    ``cancelled``. A :class:`PipelineError`, so no step retry or ``job_retry`` retries it.
    """


class RecordRateNotSupported(ValueError):
    """The destination cannot follow a record rate limit (it sends a job in one request).

    A ``ValueError``: no retry of any kind retries it.
    """


_pacer: ContextVar[Optional[RecordPacer]] = ContextVar("reflowfy_record_pacer", default=None)
_paid: ContextVar[Optional[Set[int]]] = ContextVar("reflowfy_record_paid", default=None)


Progress = Callable[[str, List[Any]], None]
_progress: ContextVar[Optional[Progress]] = ContextVar("reflowfy_record_progress", default=None)


_sent_hook: ContextVar[Optional[Callable[..., Any]]] = ContextVar("record_sent_hook", default=None)


def observing_sends() -> bool:
    return _sent_hook.get() is not None or _progress.get() is not None


async def report_sent(destination: str, records: List[Any], params: Any) -> None:
    """A successful destination call, independent of token acquisition and retries."""
    progress = _progress.get()
    if progress is not None:
        progress(destination, records)
    hook = _sent_hook.get()
    if hook is not None:
        for record in records:
            try:
                await call_hook(hook, record, destination, params)
            except Exception as exc:
                # The write already succeeded. Never put it back into retry handling.
                logger.warning(
                    "on_record_sent failed after a successful %s write (%s)",
                    destination,
                    type(exc).__name__,
                    extra={"event": "record_sent_hook_failed", "destination_type": destination},
                )


@contextmanager
def record_rate_scope(
    pacer: Optional[RecordPacer], progress: Optional[Progress] = None, *, pipeline: Any = None
) -> Generator[None, None, None]:
    """Make ``pacer`` the one destinations take tokens from inside this block (None: none)."""
    hook = getattr(pipeline, "on_record_sent", None)
    if hook is not None:
        from reflowfy.core.abstract_pipeline import AbstractPipeline

        if getattr(hook, "__func__", None) is AbstractPipeline.on_record_sent:
            hook = None
    callback = _sent_hook.set(hook)
    token = _pacer.set(pacer)
    observer = _progress.set(progress if pacer is not None else None)
    try:
        yield
    finally:
        _sent_hook.reset(callback)
        _progress.reset(observer)
        _pacer.reset(token)


def current_pacer() -> Optional[RecordPacer]:
    """The job's pacer, or None when its pipeline has no record rate limit."""
    return _pacer.get()


@contextmanager
def first_attempts() -> Generator[None, None, None]:
    """One send and its retries: a request that paid in it does not pay again."""
    token = _paid.set(set())
    try:
        yield
    finally:
        _paid.reset(token)


async def pay_once(request: int) -> None:
    """Take one token for ``request`` (its position in the send), unless it already paid."""
    pacer = _pacer.get()
    if pacer is None:
        return
    paid = _paid.get()
    if paid is not None and request in paid:
        return
    await pacer.acquire(1)
    if paid is not None:
        paid.add(request)
