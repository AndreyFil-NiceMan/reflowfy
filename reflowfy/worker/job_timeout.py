"""``JOB_TIMEOUT_SECONDS``: end a job whose code never returns (0, the default: no limit).

A ``fetch`` waiting on a dead socket keeps its worker for ever: the heartbeat goes on, so the
manager's lease never expires, the jobs behind it on the partition wait, and SIGTERM waits
for it too. Past the limit ``WorkerExecutor._run_job`` cancels the job and records it as
failed with ``JobTimeoutError`` (``job_retry`` decides as for any error). Cancelling frees an
``async`` step; a thread cannot be stopped, so when one is still busy the worker commits the
message and exits (``KafkaJobConsumer``), and the platform starts it again.

Waiting for record-rate tokens or for PostgreSQL is not the job's time (:func:`not_counted`),
so at a low rate a hung call beside records that wait for tokens is noticed late.
"""

import logging
import math
import os
import sys
import threading
import time
import traceback
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from types import FrameType
from typing import Callable, Dict, Generator, List, Optional, Set, TypeVar, cast

from typing_extensions import ParamSpec

from reflowfy.observability.tracing import flush_tracing

P = ParamSpec("P")
T = TypeVar("T")

#: How long a cancelled job may take to clean up, and its threads to come back.
CANCEL_GRACE_SECONDS = 10.0
THREAD_GRACE_SECONDS = 5.0

#: The threads ``await source.fetch_async()`` reads in (``sources/step_fetch.py``).
_FETCH_THREADS = "source-fetch"


def _frames() -> Dict[int, FrameType]:
    """The line every thread is at."""
    return cast(Dict[int, FrameType], getattr(sys, "_current_frames")())


def _fetching() -> Set[int]:
    """The fetch threads at work. A pool of its own, so :class:`JobThreads` does not see
    them; an idle one is in the pool's own ``_worker`` loop."""
    frames = _frames()
    return {
        thread.ident
        for thread in threading.enumerate()
        if thread.name.startswith(_FETCH_THREADS)
        and thread.ident in frames
        and frames[thread.ident].f_code.co_name != "_worker"
    }


def job_timeout_seconds() -> float:
    """The limit (0: none). ``ValueError`` for anything but a number of seconds."""
    raw = os.getenv("JOB_TIMEOUT_SECONDS", "").strip() or "0"
    try:
        seconds = float(raw)
    except ValueError:
        seconds = -1.0
    if not (math.isfinite(seconds) and seconds >= 0):
        raise ValueError(f"JOB_TIMEOUT_SECONDS must be a number of seconds (0: off), not {raw!r}")
    return seconds


class JobClock:
    """The time a job's own work has taken."""

    def __init__(self) -> None:
        self._started = time.monotonic()
        self._pauses = 0
        self._paused_at = 0.0
        self._skipped = 0.0

    def elapsed(self) -> float:
        now = time.monotonic()
        waiting = now - self._paused_at if self._pauses else 0.0
        return now - self._started - self._skipped - waiting

    @contextmanager
    def paused(self) -> Generator[None, None, None]:
        """Stop the clock; records sent at once may each wait, so pauses can overlap."""
        if not self._pauses:
            self._paused_at = time.monotonic()
        self._pauses += 1
        try:
            yield
        finally:
            self._pauses -= 1
            if not self._pauses:
                self._skipped += time.monotonic() - self._paused_at


#: The running job's clock (None: no limit, or no job).
job_clock: ContextVar[Optional[JobClock]] = ContextVar("job_clock", default=None)


@contextmanager
def not_counted() -> Generator[None, None, None]:
    """What happens inside does not use up the job's time."""
    clock = job_clock.get()
    if clock is None:
        yield
        return
    with clock.paused():
        yield


class JobThreads(ThreadPoolExecutor):
    """The event loop's threads while there is a limit. ``busy`` counts those still running
    a job's code, and the fetch threads that do."""

    def __init__(self) -> None:
        super().__init__(thread_name_prefix="reflowfy-job")
        self._busy: Set[int] = set()

    def submit(self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> "Future[T]":
        def run() -> T:
            self._busy.add(threading.get_ident())
            try:
                return fn(*args, **kwargs)
            finally:
                self._busy.discard(threading.get_ident())

        return super().submit(run)

    @property
    def busy(self) -> int:
        return len(self._busy | _fetching())

    def where(self) -> str:
        """The innermost lines each busy thread is at (for the log: code, no values)."""
        frames = _frames()
        stacks: List[str] = [
            "".join(traceback.format_stack(frames[ident])[-4:])
            for ident in self._busy | _fetching()
            if ident in frames
        ]
        return "\n".join(stacks[:3])


def exit_process() -> None:
    """End the process although a thread is still busy: a normal exit waits for it."""
    flush_tracing()
    logging.shutdown()
    os._exit(1)
