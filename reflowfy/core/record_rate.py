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

import asyncio
import logging
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from typing import Any, AsyncGenerator, Callable, Generator, List, Optional, Protocol, Set

from reflowfy.core.async_utils import call_hook
from reflowfy.core.exceptions import PipelineError, UserCodeError, error_name

logger = logging.getLogger(__name__)


class RecordPacer(Protocol):
    """Hands out record tokens for one job (see ``execution.record_rate.JobPacer``)."""

    @property
    def slice_size(self) -> int:
        """Records a sliceable destination sends per token request (about a second's worth)."""
        ...

    async def acquire_slice(self, n: int) -> int:
        """Acquire up to n for a destination supporting variable sized slices."""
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


#: Told which destination (the instance) acknowledged which records.
Acknowledged = Callable[[Any, List[Any]], None]
_acknowledged: ContextVar[Optional[Acknowledged]] = ContextVar(
    "reflowfy_records_acknowledged", default=None
)


@contextmanager
def acknowledged_scope(callback: Optional[Acknowledged]) -> Generator[None, None, None]:
    """Tell ``callback`` of every record a destination acknowledges inside this block."""
    token = _acknowledged.set(callback)
    try:
        yield
    finally:
        _acknowledged.reset(token)


def observing_sends() -> bool:
    return any(seen.get() is not None for seen in (_sent_hook, _progress, _acknowledged))


async def report_sent(sender: Any, records: List[Any], params: Any) -> None:
    """A successful call of the destination ``sender``, independent of token acquisition
    and retries."""
    acknowledged = _acknowledged.get()
    if acknowledged is not None:
        acknowledged(sender, records)
    destination = type(sender).__name__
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


HOOK_QUEUE_SIZE = 32
HOOK_TIMEOUT_SECONDS = 5.0


@asynccontextmanager
async def delivery_scope(
    pacer: Optional[RecordPacer], progress: Optional[Progress], pipeline: Any
) -> AsyncGenerator[None, None]:
    """Keep observation off the send path, with bounded buffering and an ordered drain."""
    with record_rate_scope(pacer, progress, pipeline=pipeline):
        hook = _sent_hook.get()
        if hook is None:
            yield
            return
        queue: asyncio.Queue[Optional[tuple[Any, str, Any]]] = asyncio.Queue(HOOK_QUEUE_SIZE)

        async def enqueue(record: Any, name: str, params: Any) -> None:
            await queue.put((record, name, params))

        async def observe() -> None:
            # Do not recursively observe sends made from the callback.
            disabled = False
            with record_rate_scope(None):
                while (item := await queue.get()) is not None:
                    if disabled:
                        continue
                    try:
                        await asyncio.wait_for(call_hook(hook, *item), HOOK_TIMEOUT_SECONDS)
                    except (asyncio.CancelledError, UserCodeError) as exc:
                        # A callback can cancel itself. Never strand the producer on
                        # a full queue when the callback exits in this way.
                        if shutting_down.is_set() and not isinstance(exc, UserCodeError):
                            raise
                        disabled = True
                        logger.warning(
                            "on_record_sent ended itself (%s), skipping remaining callbacks "
                            "for this delivery",
                            error_name(exc),
                            extra={"event": "record_sent_hook_cancelled"},
                        )
                    except asyncio.TimeoutError:
                        disabled = True
                        logger.warning(
                            "on_record_sent timed out, skipping remaining callbacks for this delivery",
                            extra={"event": "record_sent_hook_timeout"},
                        )
                    except Exception as exc:
                        logger.warning(
                            "on_record_sent failed after a successful %s write (%s)",
                            item[1],
                            type(exc).__name__,
                            extra={"event": "record_sent_hook_failed", "destination_type": item[1]},
                        )

        shutting_down = asyncio.Event()
        token = _sent_hook.set(enqueue)
        consumer = asyncio.create_task(observe())
        try:
            yield
        finally:
            _sent_hook.reset(token)
            try:
                await queue.put(None)
                await asyncio.shield(consumer)
            finally:
                if not consumer.done():
                    shutting_down.set()
                    consumer.cancel()
                    await asyncio.gather(consumer, return_exceptions=True)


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
