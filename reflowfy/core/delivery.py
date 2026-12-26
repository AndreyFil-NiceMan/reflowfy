"""A job's send as its destinations see it: which job it is, and who is told what was written.

**Which job.** A destination's ``metadata`` is the job's runtime params, and they hold no job
id: a pipeline may have a parameter of that name. The worker (and ``reflowfy test``) enters
:func:`delivering` around a job's send, for a destination that names what it writes.

**What was written.** ``BaseDestination`` calls :func:`report_sent` with the records a
destination took; the worker's content dedup (:func:`acknowledged_scope`), the pacer's
progress and the pipeline's ``on_record_sent`` (:func:`delivery_scope`) are told.
"""

import asyncio
import logging
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from typing import Any, AsyncGenerator, Awaitable, Callable, Generator, List, NamedTuple, Optional

from reflowfy.core.async_utils import call_hook
from reflowfy.core.exceptions import UserCodeError, error_name
from reflowfy.core.record_rate import Progress, RecordPacer, current_progress, record_rate_scope

# The name these events have always been logged under.
logger = logging.getLogger("reflowfy.core.record_rate")


class Delivery(NamedTuple):
    job_id: str
    #: Records of the job sent before these: not 0 only for one resumed after parking
    #: (``worker/parking.py``). It tells two of its slices apart when their records are equal.
    position: int = 0


_current: ContextVar[Optional[Delivery]] = ContextVar("reflowfy_delivery", default=None)


def current_delivery() -> Optional[Delivery]:
    """The delivery this runs in; None for a send outside a job."""
    return _current.get()


@contextmanager
def delivering(job_id: str, position: int = 0) -> Generator[None, None, None]:
    token = _current.set(Delivery(job_id, position))
    try:
        yield
    finally:
        _current.reset(token)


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


#: Takes ``(record, destination, params)`` of one write for the pipeline's ``on_record_sent``.
_sent_hook: ContextVar[Optional[Callable[[Any, str, Any], Awaitable[None]]]] = ContextVar(
    "record_sent_hook", default=None
)


async def report_sent(sender: Any, records: List[Any], params: Any) -> None:
    """A successful call of the destination ``sender``, independent of token acquisition
    and retries."""
    acknowledged = _acknowledged.get()
    if acknowledged is not None:
        acknowledged(sender, records)
    destination = type(sender).__name__
    progress = current_progress()
    if progress is not None:
        progress(destination, records)
    hook = _sent_hook.get()
    if hook is not None:
        for record in records:
            await hook(record, destination, params)


def _hook_of(pipeline: Any) -> Optional[Callable[..., Any]]:
    """The pipeline's own ``on_record_sent``; None when it does not define one."""
    hook = getattr(pipeline, "on_record_sent", None)
    if hook is not None:
        from reflowfy.core.abstract_pipeline import AbstractPipeline

        if getattr(hook, "__func__", None) is AbstractPipeline.on_record_sent:
            hook = None
    return hook


HOOK_QUEUE_SIZE = 32
HOOK_TIMEOUT_SECONDS = 5.0


@asynccontextmanager
async def delivery_scope(
    pacer: Optional[RecordPacer], progress: Optional[Progress], pipeline: Any
) -> AsyncGenerator[None, None]:
    """Keep observation off the send path, with bounded buffering and an ordered drain."""
    with record_rate_scope(pacer, progress):
        hook = _hook_of(pipeline)
        if hook is None:
            token = _sent_hook.set(None)
            try:
                yield
            finally:
                _sent_hook.reset(token)
            return
        queue: asyncio.Queue[Optional[tuple[Any, str, Any]]] = asyncio.Queue(HOOK_QUEUE_SIZE)

        async def enqueue(record: Any, name: str, params: Any) -> None:
            await queue.put((record, name, params))

        async def observe() -> None:
            # Do not recursively observe sends made from the callback (this task's context
            # is its own, so there is nothing to reset).
            _sent_hook.set(None)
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
