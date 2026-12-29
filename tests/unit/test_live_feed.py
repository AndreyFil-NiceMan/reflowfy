"""Live updates: the manager's feed (reflow_manager/live_feed.py), its `GET /events`, and the
server that ends open streams when it is told to stop (core/serving.py)."""

import asyncio
import json
import logging
import signal
import socket
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, AsyncGenerator, Dict, List, Tuple

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.core import serving
from reflowfy.reflow_manager import event_routes, live_feed
from reflowfy.reflow_manager import manager as manager_module
from reflowfy.reflow_manager.live_feed import LiveFeed
from reflowfy.store.models import Base, Execution, Job

T0 = datetime(2026, 12, 1, 12, 0, 0)


@pytest.fixture(autouse=True)
def _not_exiting(monkeypatch):
    """A server told to exit stays so for its process; here that is the tests'."""
    monkeypatch.setattr(serving, "_exiting", False)


@pytest.fixture
def sessions(tmp_path, monkeypatch):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    monkeypatch.setattr(live_feed, "INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(live_feed, "REST_PER_READ", 0.0)
    engine = create_engine(
        f"sqlite:///{tmp_path}/live.db", connect_args={"check_same_thread": False}
    )
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


def _execution(execution_id: str, state: str = "running", minutes: int = 0, **more: Any) -> Any:
    at = T0 + timedelta(minutes=minutes)
    return Execution(
        execution_id=execution_id, pipeline_name="p", state=state, created_at=at, **more
    )


def _job(job_id: str, execution_id: str, state: str) -> Any:
    return Job(job_id=job_id, execution_id=execution_id, state=state, job_payload={})


def _add(sessions: Any, *rows: Any) -> None:
    with sessions() as db:
        db.add_all(rows)
        db.commit()


def _set_state(sessions: Any, model: Any, key: Any, state: str) -> None:
    with sessions() as db:
        db.query(model).filter(key).update({"state": state})
        db.commit()


Event = Tuple[str, Any]


def _fields(chunk: bytes) -> Dict[str, str]:
    return dict(line.split(": ", 1) for line in chunk.decode().strip().split("\n"))


def _parsed(chunk: bytes) -> Event:
    fields = _fields(chunk)
    return fields["event"], json.loads(fields["data"])


async def _next_chunk(stream: AsyncGenerator[bytes, None]) -> bytes:
    """The stream's next event as it is sent; comments are passed over."""
    while True:
        chunk = await asyncio.wait_for(stream.__anext__(), 5)
        if not chunk.startswith(b":"):
            return chunk


async def _next(stream: AsyncGenerator[bytes, None]) -> Event:
    return _parsed(await _next_chunk(stream))


async def _stopped(feed: LiveFeed) -> None:
    for _ in range(500):
        if feed._watching is None:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the feed still reads with no viewer")


class TestFeed:
    async def test_first_every_execution_then_only_what_changed(self, sessions):
        _add(sessions, _execution("a"), _execution("b", "completed", 1), _job("a1", "a", "running"))
        feed = LiveFeed(sessions)
        stream = feed.stream(None)

        name, rows = await _next(stream)
        assert name == "executions"
        by_id = {row["execution_id"]: row for row in rows}
        assert set(by_id) == {"a", "b"}
        assert by_id["a"]["jobs_completed"] == 0

        _set_state(sessions, Job, Job.job_id == "a1", "completed")
        name, rows = await _next(stream)
        assert [(row["execution_id"], row["jobs_completed"]) for row in rows] == [("a", 1)]
        await stream.aclose()
        await _stopped(feed)

    async def test_the_run_asked_for_comes_with_its_stats(self, sessions):
        _add(sessions, _execution("a"), _execution("b"), _job("a1", "a", "running"))
        feed = LiveFeed(sessions)
        stream = feed.stream("a")

        events = dict([await _next(stream), await _next(stream)])
        assert events["execution"]["execution_id"] == "a"
        assert events["execution"]["jobs_running"] == 1
        await stream.aclose()
        await _stopped(feed)

    async def test_an_unknown_execution_only_has_no_stats(self, sessions):
        _add(sessions, _execution("a"))
        feed = LiveFeed(sessions)
        stream = feed.stream("nope")
        assert (await _next(stream))[0] == "executions"
        _set_state(sessions, Execution, Execution.execution_id == "a", "paused")
        assert (await _next(stream))[0] == "executions"
        await stream.aclose()
        await _stopped(feed)

    async def test_an_open_run_older_than_the_list_is_followed(self, sessions, monkeypatch):
        monkeypatch.setattr(live_feed, "EXECUTIONS_FOLLOWED", 1)
        _add(
            sessions,
            _execution("old"),
            _execution("older", "paused", -5),
            _execution("new", "completed", 5),
        )
        feed = LiveFeed(sessions)
        stream = feed.stream(None)
        assert {row["execution_id"] for row in (await _next(stream))[1]} == {
            "old",
            "older",
            "new",
        }
        await stream.aclose()
        await _stopped(feed)

    async def test_the_end_of_a_run_older_than_the_list_is_told(self, sessions, monkeypatch):
        """Ended, it is neither open nor among the newest: a console that was never told
        would show it running for good. What its job in hand does after the end is told too."""
        monkeypatch.setattr(live_feed, "EXECUTIONS_FOLLOWED", 1)
        _add(
            sessions,
            _execution("old"),
            _execution("new", "completed", 5),
            _job("j", "old", "running"),
        )
        feed = LiveFeed(sessions)
        stream = feed.stream(None)
        await _next(stream)

        _set_state(sessions, Execution, Execution.execution_id == "old", "cancelled")
        [row] = (await _next(stream))[1]
        assert (row["execution_id"], row["state"]) == ("old", "cancelled")
        assert row["jobs_completed"] == 0

        _set_state(sessions, Job, Job.job_id == "j", "completed")
        [row] = (await _next(stream))[1]
        assert (row["execution_id"], row["jobs_completed"]) == ("old", 1)

        for _ in range(500):  # nothing more can happen to it: no longer read
            if set(feed._rows) == {"new"}:
                break
            await asyncio.sleep(0.01)
        assert set(feed._rows) == {"new"}
        await stream.aclose()
        await _stopped(feed)

    async def test_every_open_run_is_followed_however_many(self, sessions):
        many = live_feed.EXECUTIONS_FOLLOWED + 5
        _add(sessions, *(_execution(f"open-{n}", "paused", n) for n in range(many)))
        feed = LiveFeed(sessions)
        stream = feed.stream(None)
        assert len((await _next(stream))[1]) == many
        await stream.aclose()
        await _stopped(feed)

    async def test_viewers_share_one_read_and_a_late_one_gets_everything(self, sessions, caplog):
        caplog.set_level(logging.INFO, logger="reflowfy")
        _add(sessions, _execution("a"))
        feed = LiveFeed(sessions)
        first = feed.stream(None)
        await _next(first)
        watching = feed._watching

        second = feed.stream(None)
        assert [row["execution_id"] for row in (await _next(second))[1]] == ["a"]
        assert feed._watching is watching

        await first.aclose()
        assert feed._watching is watching  # one viewer is left
        await second.aclose()
        await _stopped(feed)
        said = [getattr(r, "event", "") for r in caplog.records]
        assert [e for e in said if e.startswith("live_feed")] == [
            "live_feed_started",
            "live_feed_stopped",
        ]

    async def test_a_slow_viewer_is_sent_the_latest_state_not_a_backlog(self, sessions):
        _add(sessions, _execution("a", "pending"))
        feed, viewer = LiveFeed(sessions), live_feed._Viewer(None)
        for state in ("pending", "running", "completed"):
            _set_state(sessions, Execution, Execution.execution_id == "a", state)
            viewer.tell(feed._read(frozenset())[0], None, "")
        (event,) = viewer.events()
        assert [row["state"] for row in _parsed(event)[1]] == ["completed"]
        assert not viewer.news.is_set()

    async def test_the_jobs_of_an_ended_run_are_not_counted_again(self, sessions, monkeypatch):
        _add(
            sessions,
            _execution("open"),
            _execution("done", "completed"),
            _execution("cut", "cancelled"),
            _job("d1", "done", "completed"),
            _job("c1", "cut", "running"),  # in hand when it was cancelled: still finishes
        )
        feed = LiveFeed(sessions)
        counted: List[List[str]] = []
        real = live_feed.make_manager

        def recording(db: Session) -> Any:
            manager = real(db)
            count = manager.job_manager.counts_by_execution

            def counts(ids: List[str]) -> Dict[str, Dict[str, int]]:
                counted.append(sorted(ids))
                return count(ids)

            monkeypatch.setattr(manager.job_manager, "counts_by_execution", counts)
            return manager

        monkeypatch.setattr(live_feed, "make_manager", recording)
        first, _, _ = feed._read(frozenset())
        again, _, _ = feed._read(frozenset())
        assert counted == [["cut", "done", "open"], ["cut", "open"]]
        assert again == first
        assert json.loads(again["done"])["jobs_completed"] == 1

        # Reopened by /retry-failed: its row changed, so its jobs are counted again.
        _set_state(sessions, Execution, Execution.execution_id == "done", "running")
        feed._read(frozenset())
        assert counted[-1] == ["cut", "done", "open"]

    async def test_credentials_are_hidden(self, sessions):
        _add(sessions, _execution("a", "failed", error_message="no answer from db://u:s3cr3t@h/x"))
        rows, stats, _ = LiveFeed(sessions)._read(frozenset({"a"}))
        assert "s3cr3t" not in json.dumps([rows, stats], default=str)

    async def test_a_quiet_stream_is_kept_open(self, sessions, monkeypatch):
        monkeypatch.setattr(live_feed, "KEEP_ALIVE_SECONDS", 0.05)
        feed = LiveFeed(sessions)
        stream = feed.stream(None)
        assert await stream.__anext__() == b": open\n\n"
        for _ in range(2):
            assert await asyncio.wait_for(stream.__anext__(), 5) == b": keep-alive\n\n"
        await stream.aclose()
        await _stopped(feed)

    async def test_a_failed_read_ends_the_streams_and_a_new_one_starts_over(
        self, sessions, monkeypatch, caplog
    ):
        _add(sessions, _execution("a"))
        feed = LiveFeed(sessions)
        real = feed._read

        def broken(open_runs: Any) -> Any:
            raise RuntimeError("password=s3cr3t")

        monkeypatch.setattr(feed, "_read", broken)
        with caplog.at_level(logging.WARNING, logger="reflowfy"):
            assert [chunk async for chunk in feed.stream(None)] == [b": open\n\n"]
        (line,) = [r for r in caplog.records if getattr(r, "event", "") == "live_feed_failed"]
        assert getattr(line, "error_type") == "RuntimeError"
        assert "s3cr3t" not in line.getMessage()

        monkeypatch.setattr(feed, "_read", real)
        stream = feed.stream(None)
        assert (await _next(stream))[0] == "executions"
        await stream.aclose()
        await _stopped(feed)

    async def test_a_row_the_contract_refuses_ends_the_streams_and_is_logged(
        self, sessions, caplog
    ):
        _add(sessions, _execution("a", "no-such-state"), _execution("b"))
        feed = LiveFeed(sessions)
        with caplog.at_level(logging.WARNING, logger="reflowfy"):
            assert [chunk async for chunk in feed.stream(None)] == [b": open\n\n"]
        (line,) = [r for r in caplog.records if getattr(r, "event", "") == "live_feed_failed"]
        assert getattr(line, "error_type") == "ValidationError"
        assert "no-such-state" not in line.getMessage()

    async def test_an_execution_that_cannot_be_read_ends_only_its_own_viewers(
        self, sessions, monkeypatch, caplog
    ):
        """One console open on it ended the stream of every other one."""
        _add(sessions, _execution("a"), _execution("bad"))
        real = manager_module.ReflowManager.get_execution_stats

        def stats(self: Any, execution_id: str) -> Any:
            if execution_id == "bad":
                raise ValueError("password=s3cr3t")
            return real(self, execution_id)

        monkeypatch.setattr(manager_module.ReflowManager, "get_execution_stats", stats)
        feed = LiveFeed(sessions)
        healthy = feed.stream("a")
        assert (await _next(healthy))[0] == "executions"
        with caplog.at_level(logging.WARNING, logger="reflowfy"):
            broken = [chunk async for chunk in feed.stream("bad")]
        assert broken[0] == b": open\n\n"
        line, *_ = [
            r for r in caplog.records if getattr(r, "event", "") == "live_feed_execution_failed"
        ]
        assert "s3cr3t" not in line.getMessage()

        _set_state(sessions, Execution, Execution.execution_id == "a", "completed")
        while (await _next(healthy))[0] != "executions":
            pass  # the run's own stats
        await healthy.aclose()
        await _stopped(feed)

    async def test_a_slow_read_is_followed_by_a_longer_rest(self, sessions, monkeypatch):
        monkeypatch.setattr(live_feed, "REST_PER_READ", 5.0)
        feed = LiveFeed(sessions)
        real, reads = feed._read, []

        def slow(open_runs: Any) -> Any:
            began = time.monotonic()
            time.sleep(0.05)
            answer = real(open_runs)
            reads.append((began, time.monotonic()))
            return answer

        monkeypatch.setattr(feed, "_read", slow)
        stream = feed.stream(None)
        await stream.__anext__()
        while len(reads) < 2:
            await asyncio.sleep(0.01)
        (_, ended), (next_began, _) = reads
        assert next_began - ended >= 5 * 0.05
        await stream.aclose()
        await _stopped(feed)

    async def test_open_streams_are_counted(self, sessions):
        before = live_feed.live_streams._value.get()
        feed = LiveFeed(sessions)
        stream = feed.stream(None)
        await stream.__anext__()
        assert live_feed.live_streams._value.get() == before + 1
        await stream.aclose()
        assert live_feed.live_streams._value.get() == before
        await _stopped(feed)


class TestGoingOn:
    """A stream that takes the place of another (a run was opened or closed) names the last rows
    that one was sent, and is not sent the rest again."""

    @staticmethod
    async def _first_rows(stream: AsyncGenerator[bytes, None]) -> Tuple[List[str], str]:
        """The runs in the stream's next rows, and the id to go on from them."""
        chunk = await _next_chunk(stream)
        name, rows = _parsed(chunk)
        assert name == "executions"
        return sorted(row["execution_id"] for row in rows), _fields(chunk)["id"]

    async def test_only_what_changed_since_is_sent(self, sessions):
        _add(sessions, _execution("a"), _execution("b", "completed"), _execution("c"))
        feed = LiveFeed(sessions)
        first = feed.stream(None)
        rows, told_to = await self._first_rows(first)
        assert rows == ["a", "b", "c"]
        # Told on the first one alone: what the second one's console has not heard.
        _set_state(sessions, Execution, Execution.execution_id == "a", "paused")
        rows, later = await self._first_rows(first)
        assert rows == ["a"] and later != told_to

        second = feed.stream("b", told_to)
        assert await _next(second) == ("resumed", {})
        assert await self._first_rows(second) == (["a"], later)
        name, stats = await _next(second)
        assert (name, stats["execution_id"]) == ("execution", "b")

        # One that has heard it all hears of the next change, as any stream does.
        third = feed.stream(None, later)
        assert await _next(third) == ("resumed", {})
        _set_state(sessions, Execution, Execution.execution_id == "c", "paused")
        assert (await self._first_rows(third))[0] == ["c"]
        for stream in (first, second, third):
            await stream.aclose()
        await _stopped(feed)

    async def test_a_change_that_can_no_longer_be_told_begins_it_again(self, sessions, monkeypatch):
        """An older run ended while there was no stream, and is no longer followed: only a
        stream that begins again says so, by not naming it."""
        monkeypatch.setattr(live_feed, "EXECUTIONS_FOLLOWED", 1)
        _add(sessions, _execution("old"), _execution("new", "completed", 5))
        feed = LiveFeed(sessions)
        first = feed.stream(None)
        _, before_the_end = await self._first_rows(first)
        _set_state(sessions, Execution, Execution.execution_id == "old", "cancelled")
        rows, told_the_end = await self._first_rows(first)
        assert rows == ["old"]
        for _ in range(500):
            if set(feed._rows) == {"new"}:
                break
            await asyncio.sleep(0.01)

        missed = feed.stream(None, before_the_end)
        assert (await self._first_rows(missed))[0] == ["new"]  # and no "resumed" before it
        heard = feed.stream(None, told_the_end)
        assert await _next(heard) == ("resumed", {})
        for stream in (first, missed, heard):
            await stream.aclose()
        await _stopped(feed)

    async def test_an_id_this_feed_did_not_give_begins_it_again(self, sessions):
        _add(sessions, _execution("a"))
        feed = LiveFeed(sessions)
        first = feed.stream(None)
        _, told_to = await self._first_rows(first)
        name = told_to.partition(".")[0]
        for other in ("", name, f"{name}.x", f"{name}.-1", f"{'0' * 32}.1"):
            stream = feed.stream(None, other)
            assert (await self._first_rows(stream))[0] == ["a"], other
            await stream.aclose()
        await first.aclose()
        await _stopped(feed)

        # Nobody watched for a while: what happened meanwhile, no one knows.
        again = feed.stream(None, told_to)
        assert (await self._first_rows(again))[0] == ["a"]
        await again.aclose()
        await _stopped(feed)


class TestUntilExit:
    async def test_ends_when_the_source_ends(self):
        async def two() -> AsyncGenerator[bytes, None]:
            yield b"1"
            yield b"2"

        assert [chunk async for chunk in serving.until_exit(two())] == [b"1", b"2"]
        assert serving._open_streams == set()

    async def test_a_source_that_raises_raises(self):
        async def broken() -> AsyncGenerator[bytes, None]:
            yield b"1"
            raise RuntimeError("gone")

        stream = serving.until_exit(broken())
        assert await stream.__anext__() == b"1"
        with pytest.raises(RuntimeError, match="gone"):
            await stream.__anext__()
        assert serving._open_streams == set()

    async def test_told_to_exit_it_ends_and_closes_its_source(self):
        closed: List[bool] = []

        async def endless() -> AsyncGenerator[bytes, None]:
            try:
                yield b"1"
                await asyncio.sleep(60)
            finally:
                closed.append(True)

        stream = serving.until_exit(endless())
        assert await stream.__anext__() == b"1"
        serving.end_streams()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(stream.__anext__(), 5)
        assert closed == [True]

    async def test_one_opened_after_the_signal_ends_at_once(self):
        """The server still takes requests until it looks at the signal."""

        async def endless() -> AsyncGenerator[bytes, None]:
            while True:
                yield b"1"

        serving.end_streams()
        assert [chunk async for chunk in serving.until_exit(endless())] == []
        assert serving._open_streams == set()

    async def test_one_that_never_waits_ends_too(self):
        async def endless() -> AsyncGenerator[bytes, None]:
            while True:
                yield b"1"

        stream = serving.until_exit(endless())
        assert await stream.__anext__() == b"1"
        serving.end_streams()
        with pytest.raises(StopAsyncIteration):
            await stream.__anext__()


class TestServer:
    def test_an_open_stream_does_not_hold_the_shutdown(self, sessions, monkeypatch):
        """Over a socket: uvicorn waits for open answers before the app's shutdown runs."""
        _add(sessions, _execution("a"))
        monkeypatch.setattr(event_routes, "feed", LiveFeed(sessions))
        app = FastAPI()
        app.include_router(event_routes.router)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        server = serving.StreamingServer(
            uvicorn.Config(app, host="127.0.0.1", port=port, log_config=None)
        )
        thread = threading.Thread(target=server.run)
        thread.start()
        try:
            while not server.started:
                assert thread.is_alive()
            with httpx.stream("GET", f"http://127.0.0.1:{port}/events", timeout=10) as answer:
                assert answer.headers["content-type"].startswith("text/event-stream")
                assert answer.headers["cache-control"] == "no-store"
                chunks = answer.iter_text()
                assert "open" in next(chunks)
                assert '"execution_id":"a"' in next(chunks)

                server.handle_exit(signal.SIGTERM, None)
                assert list(chunks) == []
            thread.join(10)
            assert not thread.is_alive()
        finally:
            server.force_exit = server.should_exit = True
            thread.join(10)

    def test_a_client_that_stopped_reading_does_not_hold_the_shutdown(self, monkeypatch):
        """Its stream is held in the send, where no end reaches it."""
        monkeypatch.setattr(serving, "STOP_SECONDS", 1)
        sent: List[int] = []
        stopped: List[bool] = []

        async def endless() -> AsyncGenerator[bytes, None]:
            while True:
                sent.append(1)
                yield b"x" * 1_000_000

        @asynccontextmanager
        async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
            yield
            stopped.append(True)  # where the manager hands its runs over

        app = FastAPI(lifespan=lifespan)
        app.get("/s")(lambda: StreamingResponse(serving.until_exit(endless())))
        with socket.socket() as listening:
            listening.bind(("127.0.0.1", 0))
            listening.listen()
            server = serving.StreamingServer(uvicorn.Config(app, log_config=None))
            thread = threading.Thread(target=server.run, args=([listening],))
            thread.start()
            with socket.create_connection(listening.getsockname()) as client:
                client.sendall(b"GET /s HTTP/1.1\r\nHost: x\r\n\r\n")
                seen = -1
                while not sent or len(sent) != seen:  # until nothing more fits
                    seen = len(sent)
                    time.sleep(0.3)
                server.handle_exit(signal.SIGTERM, None)
                thread.join(10)
                held = thread.is_alive()
            server.force_exit = True
            thread.join(10)
        assert not held
        assert stopped == [True]

    def test_a_server_that_cannot_start_exits_as_uvicorn_does(self, monkeypatch):
        monkeypatch.setattr(serving.StreamingServer, "run", lambda self: None)
        with pytest.raises(SystemExit) as stopped:
            serving.serve(FastAPI(), "127.0.0.1", 1)
        assert stopped.value.code == serving.STARTUP_FAILURE

    def test_ctrl_c_is_an_ordinary_stop(self, monkeypatch):
        def interrupted(self: Any) -> None:
            self.started = True
            raise KeyboardInterrupt

        monkeypatch.setattr(serving.StreamingServer, "run", interrupted)
        assert serving.serve(FastAPI(), "127.0.0.1", 1) is None
