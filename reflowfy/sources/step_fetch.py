"""Sources read by a pipeline's own code: ``source.fetch(...)`` inside a transformation or hook.

The job runner reads a job's main source itself (retries, one source per job). A source
a transformation builds and reads is wrapped here instead, on every ``BaseSource``
subclass, so that such a call

- honours the source's ``retry=``;
- shares one connection per address and credentials with the other fetches of its job
  (:func:`shared_client`), closed when the job ends;
- is made once per job in ``define_transformations``, which runs again before every step
  (:func:`remembering`);
- is counted: ``source_fetches`` in the job's stats and log.
"""

import asyncio
import functools
import hashlib
import inspect
import json
import pickle
import threading
import time
import weakref
from contextvars import ContextVar, copy_context
from contextlib import contextmanager
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    TypeVar,
    cast,
)

from reflowfy.core.async_utils import CountedThreads, call_user_code, run_in_thread
from reflowfy.core.literal import literal
from reflowfy.core.moments import ParamDate, as_text
from reflowfy.core.retry import retry_async, retry_sync
from reflowfy.observability.logging import get_logger

logger = get_logger("sources.step_fetch")

T = TypeVar("T")

MEMORY_MAX_BYTES = 1_000_000
"""How much a job keeps of what ``define_transformations`` fetched, pickled."""

MAX_THREADS = 32
"""Fetches of ``fetch_async`` running at once in a process. Its own pool: asyncio's has
CPU count + 4 threads, which would cap a step's concurrency on a small pod."""

fetch_threads = CountedThreads(max_workers=MAX_THREADS, thread_name_prefix="source-fetch")
_MISSING: Any = object()


class JobFetches:
    """What the fetches of one job's own code share: connections, memory and counts."""

    def __init__(self) -> None:
        self.counts: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.Lock()
        self._clients: Dict[str, Tuple[Any, Callable[[Any], None]]] = {}
        self._remembered: Dict[bytes, bytes] = {}
        self._size = 0
        self._closed = False

    def client(self, key: str, create: Callable[[], Any], close: Callable[[Any], None]) -> Any:
        with self._lock:
            if self._closed:  # a thread its step gave up on (a timeout): nobody would close it
                raise RuntimeError("the job that made this fetch has ended")
            if key not in self._clients:
                self._clients[key] = (create(), close)
            return self._clients[key][0]

    def count(self, source: str, seconds: float, records: int) -> None:
        with self._lock:
            entry = self.counts.setdefault(source, {"calls": 0, "records": 0, "seconds": 0.0})
            entry["calls"] += 1
            entry["records"] += records
            entry["seconds"] = round(entry["seconds"] + seconds, 3)

    def recall(self, key: bytes) -> Any:
        with self._lock:
            found = self._remembered.get(key)
        return _MISSING if found is None else pickle.loads(found)

    def remember(self, key: bytes, source: str, records: List[Any]) -> None:
        # Pickled: the hook may change the rows it got, and each call gets its own.
        rows = _pickled(records)
        with self._lock:
            fits = rows is not None and self._size + len(rows) <= MEMORY_MAX_BYTES
            if rows is not None and fits:
                self._size += len(rows)
                self._remembered[key] = rows
        if not fits:
            logger.warning(
                "What %s fetched in define_transformations is too large to keep for the job "
                "(or cannot be copied): it is fetched again before every step; fetch it "
                "inside a transformation",
                source,
                extra={"event": "hook_fetch_not_kept", "source_type": source},
            )

    def close(self) -> None:
        with self._lock:
            self._closed = True
        for client, close in self._clients.values():
            try:
                close(client)
            except Exception as exc:
                logger.debug("Closing a source connection failed: %s", type(exc).__name__)


_job: ContextVar[Optional[JobFetches]] = ContextVar("reflowfy_job_fetches", default=None)
_counts: ContextVar[Optional[Dict[str, Dict[str, Any]]]] = ContextVar(
    "reflowfy_fetch_counts", default=None
)
_remembering: ContextVar[bool] = ContextVar("reflowfy_remember_fetches", default=False)
_asked: ContextVar[Optional[Tuple[Dict[bytes, bytes], Dict[bytes, bytes]]]] = ContextVar(
    "reflowfy_asked", default=None
)
# The source the runner is fetching (the job's own), and the one a wrapped call is in:
# both hold the instance, so another source's fetch made inside one is still wrapped.
_main: ContextVar[Any] = ContextVar("reflowfy_main_source", default=None)
_current: ContextVar[Any] = ContextVar("reflowfy_current_source", default=None)
_in_pool: ContextVar[bool] = ContextVar("reflowfy_in_fetch_thread", default=False)


@contextmanager
def _set(var: "ContextVar[T]", value: T) -> Generator[None, None, None]:
    token = var.set(value)
    try:
        yield
    finally:
        var.reset(token)


@contextmanager
def count_fetches(into: Dict[str, Dict[str, Any]]) -> Generator[None, None, None]:
    """Collect in ``into`` the fetches made by the job run inside (the worker's stats)."""
    with _set(_counts, into):
        yield


@contextmanager
def job_fetches() -> Generator[None, None, None]:
    """One job: its fetches share connections, closed and reported at the end."""
    job = JobFetches()
    try:
        # Not remembering: `reflowfy test` runs a started pipeline's jobs inside the call.
        with _set(_job, job), _set(_remembering, False):
            yield
    finally:
        job.close()
        if job.counts:
            into = _counts.get()
            if into is not None:
                into.update(add_fetches(into, job.counts))
            logger.info(
                "Sources read by the job's own code: %s",
                ", ".join(
                    f"{name} x{c['calls']} ({c['records']} records)"
                    for name, c in sorted(job.counts.items())
                ),
                extra={
                    "event": "source_fetches",
                    "fetches": sum(c["calls"] for c in job.counts.values()),
                },
            )


def add_fetches(
    before: Dict[str, Dict[str, Any]], more: Dict[str, Dict[str, Any]]
) -> Dict[str, Dict[str, Any]]:
    """Two sets of counts as one, per source class."""
    summed = {source: dict(entry) for source, entry in before.items()}
    for source, entry in more.items():
        had = summed.setdefault(source, {})
        for name, value in entry.items():
            total = had.get(name, 0) + value
            had[name] = round(total, 3) if isinstance(total, float) else total
    return summed


@contextmanager
def remembering() -> Generator[None, None, None]:
    """``define_transformations`` runs inside: the same fetch again returns the same rows."""
    with _set(_remembering, True):
        yield


@contextmanager
def asking(known: Dict[bytes, bytes]) -> Generator[None, None, None]:
    """One of several questions to ``define_transformations``: what the earlier ones
    fetched (``known``) is not fetched again, also nothing, or more than a job keeps.

    Only the first time a question asks for it: a hook may wait for rows, fetching until
    there are some.
    """
    fetched: Dict[bytes, bytes] = {}
    with _set(_asked, (known, fetched)):
        yield
    known.update(fetched)


@contextmanager
def main_source(source: Any) -> Generator[None, None, None]:
    """The runner reads ``source`` inside: it does the retries, and it is not counted."""
    with _set(_main, source):
        yield


def is_lookup(source: Any) -> bool:
    """Whether a job's own code is reading ``source``, not the runner."""
    return _job.get() is not None and _main.get() is not source


# A source object kept between jobs (built at module level) keeps its own connection, as a
# pool should: the first job that read it, then the connection with the settings it is for.
_read_by: "weakref.WeakKeyDictionary[Any, weakref.ref[JobFetches]]" = weakref.WeakKeyDictionary()
_kept: "weakref.WeakKeyDictionary[Any, Tuple[str, Any]]" = weakref.WeakKeyDictionary()
_kept_lock = threading.Lock()


def shared_client(
    source: Any, settings: Any, create: Callable[[], T], close: Callable[[T], None]
) -> Optional[T]:
    """The job's connection for these ``settings``, or None outside a job. A source an
    earlier job read too gets one that stays open for as long as the source lives.

    ``settings`` holds everything the connection is built from, credentials included, so
    two sources share one only when it would be the same.
    """
    job = _job.get()
    if job is None:
        return None
    # default=repr: an object (a pool class, an SSL context) is itself, by its address.
    key = f"{type(source).__name__}:{json.dumps(settings, sort_keys=True, default=repr)}"
    # The runner's own source is new for every job, and an unhashable one cannot be known again.
    if _main.get() is source or type(source).__hash__ is None:
        return cast(T, job.client(key, create, close))
    with _kept_lock:
        if _read_by.setdefault(source, weakref.ref(job))() is not job:
            kept = _kept.get(source)
            if kept is None or kept[0] != key:  # the old one may be in use: not closed here
                kept = _kept[source] = (key, create())
            return cast(T, kept[1])
    return cast(T, job.client(key, create, close))


async def in_fetch_thread(call: Callable[[], T]) -> T:
    """Run ``call`` in the fetch threads, with this task's context."""
    if _in_pool.get():
        # A source that reads another one: waiting here for a second thread of the pool
        # could wait forever, with every thread held by a fetch doing the same.
        return await run_in_thread(call)
    with _set(_in_pool, True):
        context = copy_context()
    return await asyncio.get_running_loop().run_in_executor(
        fetch_threads, lambda: context.run(call_user_code, call)
    )


_blocking_warned: Set[str] = set()


def _warn_if_blocking(source: str) -> None:
    """``fetch`` in an ``async def`` stops every other record of the job while it waits,
    and the worker's Kafka heartbeat with them. Said once per source class."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return  # a thread: nothing waits on it
    if source not in _blocking_warned:
        _blocking_warned.add(source)
        logger.warning(
            "%s.fetch() was called in an async def: it blocks the job's other records; "
            "use `await source.fetch_async(runtime_params)`",
            source,
            extra={"event": "fetch_blocks_event_loop", "source_type": source},
        )


def _dates_as_text(source: Any) -> None:
    """A parameter's date a source keeps beside its config (``self.day = day``) as the text a
    worker's rebuilt source has there: the config itself holds text already."""
    own: Dict[str, Any] = getattr(source, "__dict__", {})
    for name in [name for name, value in own.items() if isinstance(value, ParamDate)]:
        own[name] = as_text(own[name])


def _passes_through(source: Any) -> bool:
    """The runner's own fetch, or a nested call of one fetch (``super().fetch``)."""
    return _main.get() is source or _current.get() is source


def _pickled(value: Any) -> Optional[bytes]:
    """``value`` by its content, or None when it cannot be copied (a lock, a client)."""
    try:
        return pickle.dumps(value)
    except Exception:  # whatever a class raises: remembering must never fail a job
        return None


def _memory_key(source: Any, args: Tuple[Any, ...], kwargs: Dict[str, Any]) -> Optional[bytes]:
    """The whole call: everything the source holds (a class may keep state outside its
    config) and every param (it may read any, and a step may have changed one)."""
    pickled = _pickled([id(source.__class__), vars(source), args, kwargs])
    return None if pickled is None else hashlib.sha256(pickled).digest()


class _Call:
    """One wrapped fetch: what it recalls, retries and counts."""

    def __init__(self, source: Any, args: Tuple[Any, ...], kwargs: Dict[str, Any]) -> None:
        self.source = source
        self.name = type(source).__name__
        self.retry = getattr(source, "retry", None)
        self.job = _job.get()
        self.key = _memory_key(source, args, kwargs) if self.job and _remembering.get() else None
        self.started = time.monotonic()

    def recalled(self) -> Any:
        if not self.job or not self.key:
            return _MISSING
        known, fetched = _asked.get() or ({}, {})
        if self.key in known and self.key not in fetched:
            fetched[self.key] = known[self.key]
            return pickle.loads(known[self.key])
        return self.job.recall(self.key)

    def rows(self, result: Any) -> Any:
        """``result``, read in full when it is retried or kept: a generator fails while read.
        Anything else is the caller's as it is (a custom source may return a dict)."""
        if isinstance(result, Iterator) and (self.key is not None or self.retry is not None):
            return list(cast(Iterator[Any], result))
        return cast(Any, result)

    def done(self, result: Any) -> Any:
        """Count, keep and mark: a fetched value put into another query is data."""
        if isinstance(result, Iterator):
            return self._read(cast(Iterator[Any], result))
        marked = literal(result)
        if self.job is not None:
            count = len(cast(List[Any], result)) if isinstance(result, (list, tuple)) else 0
            self.job.count(self.name, time.monotonic() - self.started, count)
            # Nothing yet is not kept: a hook may be waiting for it.
            empty = result is None or (isinstance(result, (list, tuple, dict)) and not result)
            if self.key is not None and not empty:
                self.job.remember(self.key, self.name, marked)
            asked = _asked.get()
            rows = _pickled(marked) if self.key is not None and asked is not None else None
            if self.key is not None and asked is not None and rows is not None:
                asked[1][self.key] = rows
        return marked

    def _read(self, rows: Iterator[Any]) -> Iterator[Any]:
        """A lazy result, still one fetch while it is read."""
        records, seconds = 0, time.monotonic() - self.started
        try:
            while True:
                started = time.monotonic()
                with _set(_current, self.source):
                    row = next(rows, _MISSING)
                seconds += time.monotonic() - started
                if row is _MISSING:
                    return
                records += 1
                yield literal(row)
        finally:
            if self.job is not None:
                self.job.count(self.name, seconds, records)


def wrap_fetch(original: Callable[..., Any]) -> Callable[..., Any]:
    """``original`` (a source class's ``fetch``) as the pipeline's own code calls it."""

    @functools.wraps(original)
    def fetch(self: Any, *args: Any, **kwargs: Any) -> Any:
        _dates_as_text(self)
        if _passes_through(self):
            return original(self, *args, **kwargs)
        call = _Call(self, args, kwargs)
        found = call.recalled()
        if found is not _MISSING:
            return found
        if call.job is not None:
            _warn_if_blocking(call.name)
        with _set(_current, self):
            result = retry_sync(
                lambda: call.rows(original(self, *args, **kwargs)),
                call.retry,
                step=f"source:{call.name}",
            )
        return call.done(result)

    return fetch


def wrap_fetch_async(original: Callable[..., Any]) -> Callable[..., Any]:
    """:func:`wrap_fetch` for an ``AsyncSource``'s ``fetch_async``."""

    @functools.wraps(original)
    async def fetch_async(self: Any, *args: Any, **kwargs: Any) -> Any:
        _dates_as_text(self)
        if _passes_through(self):
            return await original(self, *args, **kwargs)
        call = _Call(self, args, kwargs)
        found = call.recalled()
        if found is not _MISSING:
            return found

        async def attempt() -> Any:
            return call.rows(await original(self, *args, **kwargs))

        with _set(_current, self):
            result = await retry_async(attempt, call.retry, step=f"source:{call.name}")
        return call.done(result)

    return fetch_async


def wrap_source_class(cls: type) -> None:
    """Wrap the ``fetch`` / ``fetch_async`` that ``cls`` itself defines."""
    for name, wrap in (("fetch", wrap_fetch), ("fetch_async", wrap_fetch_async)):
        method = cls.__dict__.get(name)
        if not inspect.isfunction(method) or getattr(method, "__isabstractmethod__", False):
            continue
        if name == "fetch_async" and not inspect.iscoroutinefunction(method):
            continue
        setattr(cls, name, wrap(method))
