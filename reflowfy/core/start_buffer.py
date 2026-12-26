"""The per-job buffer behind ``start_pipeline`` and ``pipeline_destination``.

Neither starts anything when called. Each adds a :class:`StartRequest` to the buffer of
the job that is running (a ``ContextVar``, so the job's tasks and threads share it); the
worker writes the buffer in the same transaction that marks the job ``completed``, and the
manager starts the child runs from there. A job that fails, or is dropped, writes nothing.

Every attempt of a retried step (:func:`attempt_scope`, entered by the retry engine) gets
a buffer of its own, kept only when the attempt succeeds: a step retried after it asked
for a start asks once, not twice. Requests made while ``define_destination`` runs carry
that origin, so the worker can discard them before calling it again (content dedup).

Plain data and a ``ContextVar``: no imports from the rest of the framework, so the retry
engine can use it.
"""

import json
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Generator, List, Optional, Sequence, Set

#: ``start_pipeline`` called from a transformation (or any other job code).
ORIGIN_CALL = "call"
#: Called while ``define_destination`` ran: dropped if the worker calls it again.
ORIGIN_DEFINE_DESTINATION = "define_destination"
#: Called while ``define_transformations`` ran: refused.
ORIGIN_DEFINE_TRANSFORMATIONS = "define_transformations"
#: A ``pipeline_destination`` that was sent records.
ORIGIN_DESTINATION = "destination"


def _no_params() -> Dict[str, Any]:
    return {}


@dataclass(frozen=True)
class StartRequest:
    """One request to start ``pipeline``: with ``records`` (a PushPipeline) or without."""

    pipeline: str
    records: Optional[List[Any]] = None
    params: Dict[str, Any] = field(default_factory=_no_params)
    rate_limit: Optional[float] = None
    origin: str = ORIGIN_CALL
    #: Which of the job's records a per-record step was working on (see tracking_records).
    record: Optional[int] = None

    def group_key(self) -> str:
        """Requests with the same key become one child run (records concatenated)."""
        return json.dumps(
            [self.pipeline, self.params, self.rate_limit], sort_keys=True, default=str
        )

    @property
    def record_count(self) -> int:
        return len(self.records) if self.records is not None else 0


class StartBuffer:
    """The start requests of one job (or of one attempt of one step, see attempt_scope)."""

    def __init__(self, depth: int = 0, parent: Optional["StartBuffer"] = None):
        #: The chain depth of the execution the job belongs to (0 = started by a user).
        self.depth = depth
        self.parent = parent
        self._requests: List[StartRequest] = []
        #: Requests a follower (``reflowfy test``) ran at the call, kept on the job's
        #: root buffer whatever later happens to the attempt or the job.
        self.followed: List[StartRequest] = []
        self._lock = threading.Lock()

    def root(self) -> "StartBuffer":
        """The job's own buffer (an attempt's buffer hangs under it)."""
        return self if self.parent is None else self.parent.root()

    def add(self, request: StartRequest) -> None:
        with self._lock:
            self._requests.append(request)

    def extend(self, requests: List[StartRequest]) -> None:
        with self._lock:
            self._requests.extend(requests)

    @property
    def requests(self) -> List[StartRequest]:
        with self._lock:
            return list(self._requests)

    def drop_origin(self, origin: str) -> int:
        """Forget the requests made with ``origin``; how many were dropped."""
        with self._lock:
            kept = [r for r in self._requests if r.origin != origin]
            dropped = len(self._requests) - len(kept)
            self._requests = kept
        return dropped

    def drop_records(self, records: Set[int], since: int) -> None:
        """Forget what was asked, after the first ``since`` requests, while working on
        ``records``: they failed in a later step and run again on their own, asking again."""
        with self._lock:
            later = [r for r in self._requests[since:] if r.record not in records]
            self._requests[since:] = later

    def records_for(self, key: str) -> int:
        """Records already requested under ``key`` here and in the enclosing buffers."""
        total = sum(r.record_count for r in self.requests if r.group_key() == key)
        return total + (self.parent.records_for(key) if self.parent is not None else 0)

    def grouped(self) -> List[StartRequest]:
        """One request per (pipeline, params, rate_limit), records concatenated in order."""
        groups: Dict[str, StartRequest] = {}
        for request in self.requests:
            key = request.group_key()
            seen = groups.get(key)
            if seen is None:
                groups[key] = StartRequest(
                    pipeline=request.pipeline,
                    records=list(request.records) if request.records is not None else None,
                    params=request.params,
                    rate_limit=request.rate_limit,
                    origin=request.origin,
                )
            elif request.records is not None:
                assert seen.records is not None  # same pipeline: same kind of target
                seen.records.extend(request.records)
        return list(groups.values())


def summarize(requests: List[StartRequest]) -> Dict[str, Dict[str, int]]:
    """``{target: {"runs": n, "records": m}}`` for the job's stats and logs."""
    summary: Dict[str, Dict[str, int]] = {}
    for request in requests:
        entry = summary.setdefault(request.pipeline, {"runs": 0, "records": 0})
        entry["runs"] += 1
        entry["records"] += request.record_count
    return summary


_current: ContextVar[Optional[StartBuffer]] = ContextVar("reflowfy_start_buffer", default=None)
_origin: ContextVar[str] = ContextVar("reflowfy_start_origin", default=ORIGIN_CALL)


#: Which of the job's records each record of the running step came from (None: untracked),
#: and the one being worked on.
_records: ContextVar[Optional[Sequence[int]]] = ContextVar("reflowfy_step_records", default=None)
_record: ContextVar[Optional[int]] = ContextVar("reflowfy_step_record", default=None)


@contextmanager
def tracking_records(records: Optional[Sequence[int]]) -> Generator[None, None, None]:
    """Tag each start request a per-record step makes with the job's record it is about."""
    tokens = _records.set(records), _record.set(None)
    try:
        yield
    finally:
        _records.reset(tokens[0])
        _record.reset(tokens[1])


def take_tracked_records() -> Optional[Sequence[int]]:
    """What :func:`tracking_records` was given, for the step it was meant for: one that this
    step calls itself, on records of its own, finds None."""
    records = _records.get()
    _records.set(None)
    return records


def mark_record(record: int) -> None:
    """The step now works on what came of the job's ``record``."""
    _record.set(record)


def current_record() -> Optional[int]:
    return _record.get()


def current_buffer() -> Optional[StartBuffer]:
    """The buffer of the job running in this context, or None outside a job."""
    return _current.get()


def current_origin() -> str:
    return _origin.get()


#: Called with each checked request and the child's depth, at the call. Set only by
#: ``reflowfy test``, which runs the child there; the worker never sets it.
Follower = Callable[[StartRequest, int], None]
_follower: ContextVar[Optional[Follower]] = ContextVar("reflowfy_start_follower", default=None)


def current_follower() -> Optional[Follower]:
    return _follower.get()


def following() -> bool:
    """True while start requests are run at the call: a step's timeout then leaves
    out the time the followed runs take (``async_utils.wait_for``)."""
    return _follower.get() is not None


class FollowClock:
    """Seconds followed runs took, counting a run still in progress (overlapping runs once):
    time a step or route with a ``timeout`` did not spend on its own work."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._total = 0.0
        self._running = 0
        self._since = 0.0

    def enter(self) -> None:
        with self._lock:
            if self._running == 0:
                self._since = time.monotonic()
            self._running += 1

    def leave(self) -> None:
        with self._lock:
            self._running -= 1
            if self._running == 0:
                self._total += time.monotonic() - self._since

    def seconds(self) -> float:
        with self._lock:
            running = time.monotonic() - self._since if self._running else 0.0
            return self._total + running


#: One clock per calling depth. A followed run blocks the job's loop (``start_pipeline``
#: is sync), so every timed call of that depth waits on it, not only the one that asked;
#: deeper calls run inside the child and keep their own time.
# ponytail: process-wide, keyed by depth only: right for one `reflowfy test` per process;
# two unrelated runs at once would share a depth's clock (key it by run if that is needed).
_clocks: Dict[int, FollowClock] = {}
_clocks_lock = threading.Lock()


def _depth_clock(depth: int) -> FollowClock:
    with _clocks_lock:
        return _clocks.setdefault(depth, FollowClock())


def follow_seconds() -> float:
    """Seconds runs followed from the running job's depth have taken so far (0 outside a
    job). A timed call subtracts what passed while it ran."""
    buffer = _current.get()
    return _depth_clock(buffer.depth).seconds() if buffer is not None else 0.0


@contextmanager
def timed_follow(depth: int) -> Generator[None, None, None]:
    """Around a follower called from a job at ``depth``: the run is clocked for it."""
    clock = _depth_clock(depth)
    clock.enter()
    try:
        yield
    finally:
        clock.leave()


@contextmanager
def follow_starts(follower: Follower) -> Generator[None, None, None]:
    """Run ``follower`` on every start request made inside this block."""
    token = _follower.set(follower)
    try:
        yield
    finally:
        _follower.reset(token)


@contextmanager
def collect_starts(
    depth: int = 0, buffer: Optional[StartBuffer] = None
) -> Generator[StartBuffer, None, None]:
    """Collect the start requests made inside this block (one job), into ``buffer``
    when the caller made it (to read it after the block, even if the block raised)."""
    buffer = buffer if buffer is not None else StartBuffer(depth=depth)
    token = _current.set(buffer)
    try:
        yield buffer
    finally:
        _current.reset(token)


@contextmanager
def attempt_scope() -> Generator[None, None, None]:
    """One attempt of a step: its requests are kept only if it does not raise.

    Free outside a job (no buffer). The retry engine enters it around every attempt,
    so a step that asked for a start and then failed (and was retried, or skipped by
    ``on_error="skip"``) leaves nothing behind.
    """
    parent = _current.get()
    if parent is None:
        yield
        return
    child = StartBuffer(depth=parent.depth, parent=parent)
    token = _current.set(child)
    try:
        yield
    except BaseException:
        raise
    else:
        parent.extend(child.requests)
    finally:
        _current.reset(token)


@contextmanager
def origin_scope(origin: str) -> Generator[None, None, None]:
    """Tag the requests made inside this block with ``origin``."""
    token = _origin.set(origin)
    try:
        yield
    finally:
        _origin.reset(token)
