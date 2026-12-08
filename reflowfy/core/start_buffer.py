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
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Dict, Generator, List, Optional

#: ``start_pipeline`` called from a transformation (or any other job code).
ORIGIN_CALL = "call"
#: Called while ``define_destination`` ran: dropped if the worker calls it again.
ORIGIN_DEFINE_DESTINATION = "define_destination"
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
        self._lock = threading.Lock()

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


def current_buffer() -> Optional[StartBuffer]:
    """The buffer of the job running in this context, or None outside a job."""
    return _current.get()


def current_origin() -> str:
    return _origin.get()


def drop_current(origin: str) -> int:
    """Forget the running job's requests made with ``origin`` (0 outside a job)."""
    buffer = _current.get()
    return buffer.drop_origin(origin) if buffer is not None else 0


@contextmanager
def collect_starts(depth: int = 0) -> Generator[StartBuffer, None, None]:
    """Collect the start requests made inside this block (one job)."""
    buffer = StartBuffer(depth=depth)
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
