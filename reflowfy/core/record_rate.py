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

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Generator, Optional, Protocol, Set

from reflowfy.core.exceptions import PipelineError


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


@contextmanager
def record_rate_scope(pacer: Optional[RecordPacer]) -> Generator[None, None, None]:
    """Make ``pacer`` the one destinations take tokens from inside this block (None: none)."""
    token = _pacer.set(pacer)
    try:
        yield
    finally:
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
