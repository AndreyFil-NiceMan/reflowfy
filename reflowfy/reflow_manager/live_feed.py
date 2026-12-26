"""The executions as they change, for every open console from one read.

A console used to poll the list and the open run's stats every two or three seconds, each
tab on its own. :class:`LiveFeed` reads them once a round whatever the number of viewers,
only while there is one, and tells each viewer what changed. A viewer that reads slowly is
sent the latest state, not a backlog: what waits for it is one row per execution.

The rows are the ones ``GET /executions`` and ``GET /executions/{id}/stats`` answer, so a
console reads them as it reads those.
"""

import asyncio
import time
from typing import AsyncGenerator, Callable, Dict, FrozenSet, List, Mapping, Optional, Set, Tuple
from typing import Any

from pydantic import TypeAdapter
from sqlalchemy.exc import DataError
from sqlalchemy.orm import Session

from reflowfy.observability.logging import get_logger
from reflowfy.observability.metrics import live_feed_read_seconds, live_streams
from reflowfy.reflow_manager.execution import ExecutionPage, with_live_counts
from reflowfy.reflow_manager.factory import make_manager
from reflowfy.reflow_manager.redaction import redact_row
from reflowfy.reflow_manager.schemas import ExecutionStats, ExecutionSummary
from reflowfy.store.models import Execution
from reflowfy.store.states import ExecutionState, JobState

logger = get_logger(__name__)

Row = Dict[str, Any]

#: Seconds between two rounds.
INTERVAL_SECONDS = 1.0
#: A round that took long is followed by a rest this many times longer, so on a database
#: where counting jobs is slow the feed reads at most a sixth of the time.
REST_PER_READ = 5.0
#: The newest executions followed, beside every one that is still open: what the console lists.
EXECUTIONS_FOLLOWED = 200
#: Seconds of silence before a comment is sent, under the 30 s after which common proxies
#: (OpenShift's router among them) close a quiet connection.
KEEP_ALIVE_SECONDS = 10.0

#: Job states whose count can still move in an execution that has ended (a cancelled run's
#: jobs in hand finish after it).
_IN_HAND = (JobState.PENDING, JobState.DISPATCHED, JobState.RUNNING)

_EXECUTION: TypeAdapter[ExecutionSummary] = TypeAdapter(ExecutionSummary)
_STATS: TypeAdapter[ExecutionStats] = TypeAdapter(ExecutionStats)


def _json(adapter: TypeAdapter[Any], row: Row) -> bytes:
    """``row`` (redacted) checked against the model the route answers with, and written."""
    return adapter.dump_json(adapter.validate_python(row), exclude_unset=True)


class _Viewer:
    """One open stream: what changed since it was last sent something."""

    def __init__(self, execution_id: Optional[str]):
        self.execution_id = execution_id
        self.rows: Dict[str, bytes] = {}
        self.stats: Optional[bytes] = None
        self.ended = False
        self.news = asyncio.Event()
        self._stats_seen: Optional[bytes] = None

    def tell(self, rows: Mapping[str, bytes], stats: Optional[bytes]) -> None:
        self.rows.update(rows)
        if stats is not None and stats != self._stats_seen:
            self.stats = self._stats_seen = stats
        if self.rows or self.stats is not None:
            self.news.set()

    def end(self) -> None:
        self.ended = True
        self.news.set()

    def events(self) -> List[bytes]:
        """What waits to be sent, taken."""
        rows, self.rows = list(self.rows.values()), {}
        stats, self.stats = self.stats, None
        self.news.clear()
        found: List[bytes] = []
        if rows:
            found.append(b"event: executions\ndata: [%s]\n\n" % b",".join(rows))
        if stats is not None:
            found.append(b"event: execution\ndata: %s\n\n" % stats)
        return found


class LiveFeed:
    """Reads the executions once a round while anyone is watching, and tells the viewers."""

    def __init__(self, session_factory: Callable[[], Session]):
        self._session_factory = session_factory
        self._viewers: Set[_Viewer] = set()
        self._watching: Optional["asyncio.Task[None]"] = None
        #: What the viewers were last told, by execution id.
        self._rows: Dict[str, bytes] = {}
        #: Rows of ended executions as read (before their live counts) and their counts,
        #: which cannot move any more: only the others' jobs are counted each round.
        self._settled: Dict[str, Tuple[Row, Dict[str, int]]] = {}

    async def stream(self, execution_id: Optional[str]) -> AsyncGenerator[bytes, None]:
        """The events of one viewer: every execution followed, then each change; with
        ``execution_id``, that execution's stats too. Ends when a read fails, so the
        console goes back to asking (and shows the error its own reads get)."""
        viewer = _Viewer(execution_id)
        self._viewers.add(viewer)
        live_streams.inc()
        try:
            viewer.tell(self._rows, None)
            if self._watching is None:
                self._watching = asyncio.ensure_future(self._watch())
            yield b": open\n\n"
            while True:
                try:
                    await asyncio.wait_for(viewer.news.wait(), KEEP_ALIVE_SECONDS)
                except asyncio.TimeoutError:
                    yield b": keep-alive\n\n"
                    continue
                for event in viewer.events():
                    yield event
                if viewer.ended:
                    return
        finally:
            self._viewers.discard(viewer)
            live_streams.dec()

    async def _watch(self) -> None:
        logger.info(
            "Live feed started: a console is watching", extra={"event": "live_feed_started"}
        )
        try:
            while self._viewers:
                began = time.monotonic()
                open_runs = frozenset(v.execution_id for v in self._viewers if v.execution_id)
                rows, stats, unreadable = await asyncio.to_thread(self._read, open_runs)
                took = time.monotonic() - began
                live_feed_read_seconds.observe(took)
                changed = {key: row for key, row in rows.items() if self._rows.get(key) != row}
                self._rows = rows
                for viewer in self._viewers:
                    viewer.tell(changed, stats.get(viewer.execution_id or ""))
                    if viewer.execution_id in unreadable:
                        viewer.end()  # it asks for itself, and shows the error it gets
                await asyncio.sleep(max(INTERVAL_SECONDS, REST_PER_READ * took))
            logger.info(
                "Live feed stopped: no console is watching", extra={"event": "live_feed_stopped"}
            )
        except Exception as error:
            # The type only: a database error's message quotes the statement and its values.
            logger.warning(
                "Live feed stopped: the executions could not be read (%s)",
                type(error).__name__,
                extra={"event": "live_feed_failed", "error_type": type(error).__name__},
            )
            for viewer in self._viewers:
                viewer.end()
        finally:
            # No await since the last look at the viewers: one that comes now starts it again.
            self._watching = None
            self._rows, self._settled = {}, {}

    def _read(
        self, open_runs: FrozenSet[str]
    ) -> Tuple[Dict[str, bytes], Dict[str, bytes], Set[str]]:
        """The rows followed and the stats of ``open_runs``, by execution id, as they are
        sent, and the open runs that could not be read (in a thread)."""
        with self._session_factory() as db:
            manager = make_manager(db)
            find = manager.execution_manager.list_executions
            newest = find(ExecutionPage(), limit=EXECUTIONS_FOLLOWED)
            still_open = find(ExecutionPage(states=list(ExecutionState.ACTIVE)), limit=None)
            read = {e.execution_id: e.summary_dict() for e in [*still_open, *newest]}
            # An older run that ended is in neither: its end, and what its jobs in hand did
            # after it, are told too.
            ending = [key for key in self._rows if key not in read and key not in self._settled]
            if ending:
                found_ending = db.query(Execution).filter(Execution.execution_id.in_(ending))
                read.update({e.execution_id: e.summary_dict() for e in found_ending})
            moving = [key for key, row in read.items() if self._counts_may_move(key, row)]
            counted = manager.job_manager.counts_by_execution(moving)
            settled: Dict[str, Tuple[Row, Dict[str, int]]] = {}
            rows: Dict[str, bytes] = {}
            for key, row in read.items():
                counts = counted.get(key, {}) if key in moving else self._settled[key][1]
                rows[key] = _json(_EXECUTION, redact_row(with_live_counts(row, counts)))
                if row["state"] in ExecutionState.TERMINAL and not any(
                    counts.get(state) for state in _IN_HAND
                ):
                    settled[key] = (row, counts)
            self._settled = settled
            stats: Dict[str, bytes] = {}
            unreadable: Set[str] = set()
            for key in open_runs:
                try:
                    found = manager.get_execution_stats(key)
                    if found:
                        stats[key] = _json(_STATS, found)
                except (ValueError, DataError) as error:
                    # That execution's own trouble (an id the database refuses, a row the
                    # model does), which used to end the stream of every open console.
                    db.rollback()
                    unreadable.add(key)
                    logger.warning(
                        "Live feed: one execution could not be read (%s)",
                        type(error).__name__,
                        extra={
                            "event": "live_feed_execution_failed",
                            "error_type": type(error).__name__,
                        },
                    )
            return rows, stats, unreadable

    def _counts_may_move(self, key: str, row: Row) -> bool:
        known = self._settled.get(key)
        return known is None or known[0] != row
