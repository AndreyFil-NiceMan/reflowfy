"""Live updates: ``GET /events`` on the API, the manager's stream of the executions as they
change (reflow_manager/live_feed.py), which the console follows instead of polling."""

import os
import re
import socket
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator, Set

import httpx
from sqlalchemy import create_engine, text

from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.live_events import events, follow
from tests.e2e.received_traces import received, wait_for_span

PIPELINE = "e2e_ui_gateway"
MANAGER = "reflofy-e2e-reflow-manager"
API = "reflofy-e2e-api"
DATABASE_URL = os.getenv(
    "E2E_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
POSTGRES = os.getenv("E2E_POSTGRES_CONTAINER", "reflofy-e2e-postgres")


@contextmanager
def stream(**query: str) -> Iterator[httpx.Response]:
    with httpx.stream("GET", f"{API_URL}/events", params=query, timeout=30) as answer:
        assert answer.status_code == 200
        yield answer


def _run(size: int = 4) -> str:
    execution_id = f"live-{uuid.uuid4().hex[:10]}"
    response = httpx.post(
        f"{REFLOW_MANAGER_URL}/run",
        json={
            "pipeline_name": PIPELINE,
            "runtime_params": {"size": size},
            "execution_id": execution_id,
        },
        timeout=60,
    )
    assert response.status_code == 202, response.text
    return execution_id


def test_a_read_that_waits_for_postgres_holds_nothing_else() -> None:
    """The stream, /health and every other answer share the manager's event loop: a read that
    waits there (the polled ones did) stops them all. Here one waits for a locked table, and
    /health answers before it does."""
    engine = create_engine(DATABASE_URL)
    waiting = text(  # the scheduler polls the table too: only a list's count(*) is the read
        "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
        "AND query LIKE 'SELECT count(*)%dlq_jobs%'"
    )
    watching = engine.execution_options(isolation_level="AUTOCOMMIT")
    with ThreadPoolExecutor(1) as pool, engine.connect() as lock, watching.connect() as look:
        lock.execute(text("LOCK TABLE dlq_jobs IN ACCESS EXCLUSIVE MODE"))
        try:
            read = pool.submit(
                httpx.get,
                f"{REFLOW_MANAGER_URL}/dlq/jobs",
                params={"pipeline_name": "no_such_pipeline"},
                timeout=60,
            )
            deadline = time.monotonic() + 30
            while not look.execute(waiting).scalar_one():
                assert time.monotonic() < deadline, "the read never waited for the table"
                time.sleep(0.05)
            assert httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=20).status_code == 200
            assert not read.done()
        finally:
            lock.rollback()
        assert read.result().json() == {"jobs": [], "total": 0}
    engine.dispose()


def test_a_run_started_is_told_as_the_list_has_it_once_it_ended() -> None:
    before = _run()
    with stream() as answer:
        assert answer.headers["content-type"].startswith("text/event-stream")
        assert answer.headers["cache-control"] == "no-store"
        assert answer.headers["x-accel-buffering"] == "no"
        name, first = next(events(answer))  # what is there before anything changes
        assert name == "executions"
        # A run of its own: the tests beside this one add and delete theirs between two reads.
        assert before in {row["execution_id"] for row in first}

    with stream() as answer:
        execution = _run()

        def ended(event: Any) -> bool:
            return event[0] == "executions" and any(
                row["execution_id"] == execution and row["state"] == "completed" for row in event[1]
            )

        _, rows = follow(events(answer), ended)
    told = next(row for row in rows if row["execution_id"] == execution)
    listed = httpx.get(
        f"{API_URL}/executions", params={"pipeline": PIPELINE, "limit": 500}, timeout=60
    ).json()
    row = next(row for row in listed if row["execution_id"] == execution)
    # The very row the list answers with, whatever is stamped after the end apart.
    assert set(told) == set(row)
    for key in ("state", "total_jobs", "jobs_completed", "records_in", "records_out", "mode"):
        assert told[key] == row[key], key


def test_the_run_on_the_screen_comes_with_its_stats() -> None:
    execution = _run()
    with stream(execution=execution) as answer:
        _, stats = follow(
            events(answer),
            lambda event: event[0] == "execution" and event[1]["state"] == "completed",
        )
    assert (stats["execution_id"], stats["jobs_completed"]) == (execution, 2)
    asked = httpx.get(f"{API_URL}/executions/{execution}/stats", timeout=60).json()
    assert set(stats) == set(asked)


def test_a_stream_in_place_of_another_is_sent_only_what_changed() -> None:
    """The console opens another stream for every run it opens or closes: it names the last
    rows it was sent, and the 200 runs it has do not come again."""
    from sqlalchemy.orm import Session

    from reflowfy.store.models import Execution

    still = f"live-still-{uuid.uuid4().hex[:10]}"  # nothing writes to this one again
    engine = create_engine(DATABASE_URL)
    with Session(engine) as db:
        db.add(Execution(execution_id=still, pipeline_name=PIPELINE, state="completed"))
        db.commit()
    try:
        with stream() as answer:  # open all the time, so the feed goes on
            lines = answer.iter_lines()
            told_to, deadline = "", time.monotonic() + 60
            # The first rows may be what the feed read for the test before, without this run.
            for line in lines:  # never silent for long: a comment every 10 s
                assert time.monotonic() < deadline, "the run was never told"
                if line == "event: executions":
                    named_as, rows_told = next(lines), next(lines)
                    assert named_as.startswith("id: "), "the rows came without an id"
                    if still in rows_told:
                        told_to = named_as.removeprefix("id: ")
                        break

            with stream(after=told_to, execution=still) as second:
                told = events(second)
                assert next(told) == ("resumed", {})
                started = _run()
                named: Set[str] = set()
                while started not in named:
                    name, data = next(told)
                    if name == "executions":
                        named |= {row["execution_id"] for row in data}
                assert still not in named

            with stream(after=f"{'0' * 32}.1") as other:  # what another manager had told
                name, rows = next(events(other))
                assert name == "executions"
                assert still in {row["execution_id"] for row in rows}
    finally:
        with Session(engine) as db:
            db.query(Execution).filter(Execution.execution_id == still).delete()
            db.commit()
        engine.dispose()


def test_the_managers_metrics_count_the_streams() -> None:
    def metric(name: str) -> float:
        text = httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=30).text
        found = re.search(rf"^{name} (\S+)$", text, re.M)
        assert found, name
        return float(found.group(1))

    with stream() as answer:
        told = events(answer)  # kept: an iterator let go closes its answer
        next(told)
        assert metric("reflowfy_live_streams") >= 1
        assert metric("reflowfy_live_feed_read_seconds_count") >= 1


def test_a_stream_makes_no_request_span() -> None:
    """A span as long as a console stays open says nothing. Both requests come with a trace
    id every sampler keeps (its low half is tiny): the list's span arrives, sent after the
    stream ended, and the stream's trace has none."""

    def trace() -> str:
        return uuid.uuid4().hex[:16] + "0000" + uuid.uuid4().hex[:12]

    def headers(trace_id: str) -> Any:
        return {"traceparent": f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"}

    for service in (API_URL, REFLOW_MANAGER_URL):
        streamed, listed = trace(), trace()
        with httpx.stream(
            "GET", f"{service}/events", headers=headers(streamed), timeout=30
        ) as answer:
            assert next(events(answer))[0] == "executions"
        answer = httpx.get(f"{service}/executions", headers=headers(listed), timeout=60)
        assert answer.status_code == 200
        wait_for_span(listed, "GET /executions")
        assert received(streamed) == []


def test_the_end_of_a_run_older_than_the_list_is_told() -> None:
    """The feed follows the newest 200 runs and every open one. An open run from before
    those leaves both when it is cancelled, and the console has to hear of it."""
    from sqlalchemy.orm import Session

    from reflowfy.reflow_manager.live_feed import EXECUTIONS_FOLLOWED
    from reflowfy.store.models import Execution

    old = f"live-old-{uuid.uuid4().hex[:10]}"
    engine = create_engine(DATABASE_URL)
    with Session(engine) as db:
        runs = [
            Execution(execution_id=f"{old}-{n}", pipeline_name=PIPELINE, state="completed")
            for n in range(EXECUTIONS_FOLLOWED)
        ]
        runs.append(
            Execution(
                execution_id=old,
                pipeline_name=PIPELINE,
                state="paused",
                created_at=datetime(2020, 1, 1),
            )
        )
        db.add_all(runs)
        db.commit()

    def told_as(state: str) -> Any:
        return lambda event: (
            event[0] == "executions"
            and any((row["execution_id"], row["state"]) == (old, state) for row in event[1])
        )

    try:
        with stream() as answer:
            told = events(answer)
            follow(told, told_as("paused"))
            cancelled = httpx.post(f"{API_URL}/executions/{old}/cancel", timeout=60)
            assert cancelled.status_code == 200, cancelled.text
            follow(told, told_as("cancelled"))
    finally:
        with Session(engine) as db:
            db.query(Execution).filter(Execution.execution_id.like(f"{old}%")).delete()
            db.commit()
        engine.dispose()


def test_a_quiet_stream_is_kept_open() -> None:
    """Nothing runs beside this test, so nothing is told, and the comments show."""
    deadline = time.monotonic() + 90
    with stream() as answer:
        for line in answer.iter_lines():
            if line == ": keep-alive":
                return
            assert time.monotonic() < deadline, "never quiet for 10 s"
    raise AssertionError("the stream ended")


def _docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=120)


def _wait_until_served(url: str) -> None:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            if httpx.get(url, timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise AssertionError(f"{url} did not answer within 120 s")


class TestServicesStop:
    def test_an_open_stream_does_not_hold_a_managers_stop(self) -> None:
        with stream() as answer:
            told = events(answer)
            next(told)
            began = time.monotonic()
            # Killed after 60 s: left open, the stream would hold the stop until then.
            _docker("stop", "-t", "60", MANAGER)
            took = time.monotonic() - began
            try:
                for _ in told:  # ends with the manager
                    pass
                refused = httpx.get(f"{API_URL}/events", timeout=30)
                assert refused.status_code == 502
                assert refused.json() == {"error": "Live updates are unavailable"}
            finally:
                _docker("start", MANAGER)
                _wait_until_served(f"{REFLOW_MANAGER_URL}/health")
        assert took < 20

    def test_an_open_stream_does_not_hold_the_apis_stop(self) -> None:
        with stream() as answer:
            told = events(answer)
            next(told)
            began = time.monotonic()
            _docker("stop", "-t", "60", API)
            took = time.monotonic() - began
            try:
                for _ in told:  # ends as an answer does, not cut off
                    pass
            finally:
                _docker("start", API)
                _wait_until_served(f"{API_URL}/health")
        assert took < 20

    def test_a_client_that_stopped_reading_does_not_hold_a_managers_stop(self) -> None:
        """Answers asked for one after the other on a connection nobody reads: the manager is
        held in a send, and has to cut it off to get to its own shutdown."""
        asked = b"GET /openapi.json HTTP/1.1\r\nHost: manager\r\n\r\n" * 500
        with socket.create_connection(("localhost", 8002)) as client:
            client.sendall(asked)
            time.sleep(3)  # every buffer on the way is full by then
            since = datetime.now(timezone.utc).isoformat()
            began = time.monotonic()
            _docker("stop", "-t", "60", MANAGER)
            took = time.monotonic() - began
        try:
            told = subprocess.run(
                ["docker", "logs", "--since", since, MANAGER],
                check=True,
                capture_output=True,
                text=True,
                timeout=60,
            )
        finally:
            _docker("start", MANAGER)
            _wait_until_served(f"{REFLOW_MANAGER_URL}/health")
        lines = told.stdout + told.stderr
        assert "timeout graceful shutdown exceeded" in lines, lines  # it was held
        assert "Application shutdown complete" in lines, lines
        assert took < 40

    def test_a_manager_that_dies_ends_the_stream(self) -> None:
        with stream() as answer:
            told = events(answer)
            next(told)
            _docker("kill", MANAGER)
            try:
                for _ in told:
                    pass
            finally:
                _docker("start", MANAGER)
                _wait_until_served(f"{REFLOW_MANAGER_URL}/health")
        with stream() as answer:
            assert next(events(answer))[0] == "executions"

    def test_without_the_database_the_stream_ends_and_opens_again_with_it(self) -> None:
        with stream() as answer:
            told = events(answer)
            next(told)
            _docker("stop", POSTGRES)
            try:
                for _ in told:
                    pass
            finally:
                _docker("start", POSTGRES)
                _wait_until_served(f"{API_URL}/executions?limit=1")
        with stream() as answer:
            assert next(events(answer))[0] == "executions"

    def test_a_manager_that_does_not_answer_is_told_as_that(self) -> None:
        """Frozen, it takes the request and says nothing: whether a run began is not known."""
        listed = httpx.get(f"{API_URL}/pipelines", timeout=30).json()["pipelines"]
        run_path = next(p["run_path"] for p in listed if p["name"] == PIPELINE)
        _docker("pause", MANAGER)
        try:
            silent = httpx.get(f"{API_URL}/schedules", timeout=30)
            assert silent.status_code == 502 and silent.json()["error"], silent.text
            unknown = httpx.post(f"{API_URL}{run_path}", timeout=120)
        finally:
            _docker("unpause", MANAGER)
            _wait_until_served(f"{REFLOW_MANAGER_URL}/health")
        assert unknown.status_code == 502, unknown.text
        assert "could not be asked whether" in unknown.text and "/status before" in unknown.text
