"""Running async code from the framework's synchronous entry points."""

import asyncio
import concurrent.futures
import contextvars
import inspect
import sys
import threading
import time
from typing import Any, Awaitable, Callable, Coroutine, List, Optional, Sequence, Set, TypeVar

from typing_extensions import ParamSpec

from reflowfy.core.exceptions import ForcedExit, UserCodeError
from reflowfy.core.start_buffer import follow_seconds, following

P = ParamSpec("P")
T = TypeVar("T")

_NOT_FROM_A_THREAD = (
    StopIteration,
    SystemExit,
    KeyboardInterrupt,
    GeneratorExit,
    asyncio.CancelledError,
    concurrent.futures.CancelledError,
)


class CountedThreads(concurrent.futures.ThreadPoolExecutor):
    """A pool that knows which of its threads run something now (``running``)."""

    def __init__(self, *, thread_name_prefix: str, max_workers: Optional[int] = None) -> None:
        super().__init__(max_workers=max_workers, thread_name_prefix=thread_name_prefix)
        self.running: Set[int] = set()

    def submit(
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> "concurrent.futures.Future[T]":
        def run() -> T:
            self.running.add(threading.get_ident())
            try:
                return fn(*args, **kwargs)
            finally:
                self.running.discard(threading.get_ident())

        return super().submit(run)


def run_coroutine_sync(coro: Coroutine[Any, Any, T]) -> T:
    """Run ``coro`` to completion from synchronous code and return its result.

    With no event loop running in this thread it is plain ``asyncio.run``. With one
    running (sync callers inside async tests), the coroutine runs on a fresh loop in a helper
    thread: blocking the running loop on itself would deadlock. The caller's
    contextvars travel along, so ``log_context`` fields stay bound.
    """
    try:
        asyncio.get_running_loop()
        running = True
    except RuntimeError:
        running = False
    if not running:
        # Outside the except block: an error from the job would otherwise be chained to
        # "RuntimeError: no running event loop", which read like a framework bug.
        return asyncio.run(coro)
    context = contextvars.copy_context()
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(context.run, asyncio.run, coro).result()


async def wait_for(make: Callable[[], Awaitable[T]], timeout: float) -> T:
    """``make()``'s result, or ``TimeoutError("timed out after Ns")`` once ``timeout`` is over.

    A ``TimeoutError`` the call raises itself (a connect timeout, say) is passed on as it
    is: since Python 3.11 the two are one class, and the call's own was reported as this one.
    """
    own: List[BaseException] = []

    async def call() -> T:
        try:
            return await make()
        except asyncio.TimeoutError as exc:
            own.append(exc)
            raise

    try:
        return await _wait_for(call, timeout)
    except asyncio.TimeoutError as exc:
        if exc in own:
            raise
        # The bare asyncio.TimeoutError says nothing on its own.
        raise TimeoutError(f"timed out after {timeout}s") from exc


# Before Python 3.12 ``asyncio.wait_for`` drops a cancellation that lands together with the
# call's end: a job stopped at its time limit went on to send. ``asyncio.wait`` never does.
_WAIT_FOR_DROPS_A_STOP = sys.version_info < (3, 12)


async def _wait_for(make: Callable[[], Awaitable[T]], timeout: float) -> T:
    """``asyncio.wait_for(make(), timeout)``, but that a stop is never dropped (see above),
    and that the time of pipelines ``reflowfy test`` follows from this job's depth meanwhile
    is not counted (one blocks the loop, so a sibling record waits on it too): a child never
    trips a step's timeout, while the step's own time still does.

    Raises ``asyncio.TimeoutError``, as ``asyncio.wait_for`` does.
    """
    if not following() and not _WAIT_FOR_DROPS_A_STOP:
        return await asyncio.wait_for(make(), timeout)
    started, followed = time.monotonic(), follow_seconds()
    task = asyncio.ensure_future(make())
    try:
        while True:
            # Runs followed meanwhile (by this call or a sibling blocking the loop, or one
            # still in progress in a thread) are not this call's time.
            paused = follow_seconds() - followed
            remaining = timeout + paused - (time.monotonic() - started)
            if remaining <= 0:
                task.cancel()
                await asyncio.wait({task})
                if task.cancelled():
                    raise asyncio.TimeoutError()
                return task.result()  # the call caught its cancellation and answered
            done, _ = await asyncio.wait({task}, timeout=remaining)
            if done:
                return task.result()
    finally:  # timed out, or this call was cancelled: the call goes with it
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class LoopWatch:
    """How long the event loop stood still, from ``with`` to its end.

    A callback due every ``EVERY`` seconds measures how late it runs, so it sees whatever
    holds the loop: code of the watched coroutine that does not ``await``, or of any task it
    started. Nothing else could run meanwhile, and no ``timeout`` could stop it. Busy Python
    threads of the process hold it up too, and look the same from here.

    A hold began at some point of the ``EVERY`` seconds before the callback was due, so it
    reads up to ``EVERY`` too long, never too short. One under ``SLOW`` is not counted.
    """

    EVERY = 0.02
    #: A shorter hold is ordinary work between two awaits (what asyncio's debug mode calls slow).
    SLOW = 0.1

    def __init__(self) -> None:
        self.held = 0.0

    def __enter__(self) -> "LoopWatch":
        self._loop = asyncio.get_running_loop()
        self._again()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._timer.cancel()
        self._measure()  # a hold that ends with the block: the callback has not run

    def _again(self) -> None:
        self._due = self._loop.time() + self.EVERY
        self._followed = follow_seconds()
        self._timer = self._loop.call_later(self.EVERY, self._tick)

    def _tick(self) -> None:
        self._measure()
        self._again()

    def _measure(self) -> None:
        # A pipeline that `reflowfy test` runs at the call holds the loop only there.
        late = self._loop.time() - self._due - (follow_seconds() - self._followed)
        held = late + self.EVERY
        if held >= self.SLOW:
            self.held += held


def call_user_code(fn: Callable[..., T], *args: Any) -> T:
    """Call a pipeline's synchronous code, in a thread; see :class:`UserCodeError`.

    A thread is never cancelled and never sees a signal: all of these are the code's own.
    """
    try:
        return fn(*args)
    except _NOT_FROM_A_THREAD as exc:
        raise UserCodeError(exc) from exc


# ``Task.cancelling()``, Python 3.11: whether someone asked a task to stop.
_KNOWS_CANCELLING = hasattr(asyncio.Task, "cancelling")


async def await_user_code(call: Awaitable[T]) -> T:
    """Await a pipeline's asynchronous code; see :class:`UserCodeError`.

    A ``CancelledError`` passes when this task is being cancelled (the worker stops, a
    sibling record failed, a timeout). ``KeyboardInterrupt`` passes too: on the event loop
    it is Ctrl-C.
    """
    if _KNOWS_CANCELLING:
        return await _await_user_code(call)
    # Python 3.10: in a task of its own, only a cancel of ours is raised by the wait.
    task = asyncio.ensure_future(_await_user_code(call))
    try:
        await asyncio.wait({task})
    except asyncio.CancelledError:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    try:
        return task.result()
    except asyncio.CancelledError as exc:
        raise UserCodeError(exc) from exc


def _running_in(task: Any) -> bool:
    try:
        return asyncio.current_task() is task
    except RuntimeError:  # no loop runs here
        return False


async def _await_user_code(call: Awaitable[T]) -> T:
    task: Any = asyncio.current_task()
    try:
        return await call
    except ForcedExit:
        raise
    except GeneratorExit as exc:
        if not _running_in(task):
            raise  # this coroutine is being closed, not run
        raise UserCodeError(exc) from exc
    except SystemExit as exc:
        raise UserCodeError(exc) from exc
    except asyncio.CancelledError as exc:
        if not _KNOWS_CANCELLING or task.cancelling():
            raise
        raise UserCodeError(exc) from exc


async def run_in_thread(fn: Callable[..., T], *args: Any) -> T:
    """``asyncio.to_thread`` for anything that runs a pipeline's code.

    Never use ``asyncio.to_thread`` for it: a ``StopIteration`` the code lets out cannot be
    set on the future, and on Python 3.11 and 3.12 the caller then waits for ever; a
    ``sys.exit()`` ends the process.
    """
    return await asyncio.to_thread(call_user_code, fn, *args)


async def call_hook(fn: Callable[..., Any], *args: Any) -> Any:
    """Call a user hook from the event loop, whichever way it was written.

    An ``async def`` is awaited here; anything else runs in a thread, so it never
    stalls the loop (and with it the worker's Kafka heartbeat). A sync function that
    returns an awaitable (a wrapper around an async hook) has it awaited as well.
    """
    if inspect.iscoroutinefunction(fn):
        result = await await_user_code(fn(*args))
    else:
        result = await run_in_thread(fn, *args)
    if inspect.isawaitable(result):
        result = await await_user_code(result)
    return result


def call_hook_sync(fn: Callable[..., Any], *args: Any) -> Any:
    """:func:`call_hook` for synchronous callers: an async hook is run to completion."""
    result = fn(*args)
    if inspect.isawaitable(result):

        async def wait() -> Any:
            return await result

        result = run_coroutine_sync(wait())
    return result


async def for_each_concurrently(
    items: Sequence[T], concurrency: int, fn: Callable[[int, T], Awaitable[None]]
) -> None:
    """Await ``fn(index, item)`` for every item, at most ``concurrency`` at once.

    ``concurrency=1`` goes in order. A fixed pool of workers
    pulls from one iterator (``next()`` never awaits, so no item is taken twice):
    memory stays flat for a job of any size, unlike a task per item. Items start in
    order but may finish out of order. The first failure cancels the rest and is
    raised.
    """
    pending = iter(enumerate(items))

    # Before Python 3.12 ``wait_for`` drops a cancellation that lands together with its
    # result: a worker cancelled then went on to send the rest of the items.
    stopped = False

    async def worker() -> None:
        for index, item in pending:
            await fn(index, item)
            if stopped:
                return

    workers = [asyncio.ensure_future(worker()) for _ in range(min(max(1, concurrency), len(items)))]
    try:
        running = set(workers)
        while running:
            # Not gather(): cancelled, it cancels the workers before ``stopped`` is set.
            done, running = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
            for task in workers:
                if task in done:
                    task.result()
    except BaseException:
        stopped = True
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        raise
