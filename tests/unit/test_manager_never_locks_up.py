"""The manager and the API keep answering whatever their runs and callers do.

Every open run used to hold one of the 40 threads the routes share, a restart resumed at
most ``cpu + 4`` runs, ten slow reads stopped the event loop, ``/errors`` read every failed
job at once, and the API waited for the manager on its event loop.
"""

import asyncio
import inspect
import logging
import threading
import time
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from fastapi import Depends, FastAPI
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

import reflowfy.api.routes as api_routes
import reflowfy.reflow_manager.app as app_module
from reflowfy.api.app import create_app
from reflowfy.core.api_auth import BUDGET_PATH
from reflowfy.core.registry import pipeline_registry
from reflowfy.execution.distributed_executor import ExecutionStatus
from reflowfy.reflow_manager.database import DBRoute, get_db
from test_manager_app_routes import (
    PIPE,
    _execution,
    _job,
    db,
    engine,
    factory,
)

__all__ = ["db", "engine", "factory"]  # fixtures

# ----- the routes: database work off the event loop ------------------------------------

#: Routes that must stay on the event loop: none does database work on it (the budget route
#: and the health probes hand theirs to threads, the live feed reads in one).
ASYNC_ROUTES = {"/health", "/system/health", "/events", BUDGET_PATH}


def _manager_routes() -> List[APIRoute]:
    routes = [r for r in app_module.app.routes if isinstance(r, APIRoute)]
    assert len(routes) > 30  # the included routers' too
    return routes


def test_every_manager_route_is_a_plain_def_of_the_db_route_class() -> None:
    routes = _manager_routes()

    on_the_loop = {r.path for r in routes if inspect.iscoroutinefunction(r.endpoint)}

    assert on_the_loop == ASYNC_ROUTES, "declare it with `def`: sync work blocks the event loop"
    # A router made without route_class=DBRoute would skip the checks below.
    assert [r.path for r in routes if not isinstance(r, DBRoute)] == []


def test_an_async_route_that_takes_a_session_cannot_be_declared() -> None:
    app = FastAPI()
    app.router.route_class = DBRoute

    def nested(session: Session = Depends(get_db)) -> Session:
        return session

    async def direct(session: Session = Depends(get_db)) -> None: ...

    async def through_another(session: Session = Depends(nested)) -> None: ...

    for endpoint in (direct, through_another):
        with pytest.raises(TypeError, match=rf"{endpoint.__name__} \(/x\) uses the database"):
            app.get("/x")(endpoint)


class _Holder:
    """What a route gets instead of a session: like ReflowManager, it has one as ``.db``."""

    def __init__(self, db: Session) -> None:
        self.db = db


@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.parametrize("wrapped", [False, True])
def test_the_connection_is_back_before_the_handlers_thread_is(wrapped: bool, fails: bool) -> None:
    closed_on: List[int] = []
    handled_on: List[int] = []

    class _Session(Session):
        def close(self) -> None:
            closed_on.append(threading.get_ident())
            super().close()

    def session() -> Iterator[Any]:
        value = _Session(create_engine("sqlite://"))
        yield _Holder(value) if wrapped else value

    app = FastAPI()
    app.router.route_class = DBRoute

    @app.get("/x")
    def endpoint(db: Any = Depends(session), name: str = "n") -> Dict[str, str]:
        handled_on.append(threading.get_ident())
        assert closed_on == []
        if fails:
            raise ValueError("boom")
        return {"name": name}

    client = TestClient(app, raise_server_exceptions=False)
    response = client.get("/x")

    assert response.status_code == (500 if fails else 200)
    assert closed_on == handled_on and len(handled_on) == 1


# ----- a thread per run ----------------------------------------------------------------


@pytest.fixture
def manager(factory: Any, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.setattr(app_module, "SessionLocal", factory)
    monkeypatch.setattr(app_module, "get_pipeline_scheduler", lambda: None)

    def session() -> Iterator[Session]:
        with factory() as opened:
            yield opened

    app_module.app.dependency_overrides[get_db] = session
    yield TestClient(app_module.app)
    app_module.app.dependency_overrides.clear()


class _OpenRuns:
    """Stand-in for a run's thread body: stays open until released."""

    def __init__(self) -> None:
        self.release = threading.Event()
        self.started: List[Any] = []
        self.threads: List[threading.Thread] = []

    def __call__(self, *args: Any, **kwargs: Any) -> None:
        self.threads.append(threading.current_thread())
        self.started.append(kwargs or args[0])
        self.release.wait(30)

    def wait_for(self, count: int) -> None:
        deadline = time.monotonic() + 10
        while len(self.started) < count and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(self.started) == count


@pytest.fixture
def open_runs() -> Iterator[_OpenRuns]:
    runs = _OpenRuns()
    yield runs
    runs.release.set()
    for thread in runs.threads:
        thread.join(5)


def test_more_open_runs_than_route_threads_leave_the_routes_answering(
    manager: TestClient, open_runs: _OpenRuns, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app_module, "_dispatch_pipeline_jobs", open_runs)
    count = 45  # anyio gives every route together 40 threads

    for i in range(count):
        response = manager.post(
            "/run",
            json={
                "pipeline_name": PIPE,
                "runtime_params": {"env": "dev"},
                "execution_id": f"r{i}",
                "rate_limit": 7,
                "mode": "local",
                "enable_duplicate_records": False,
            },
        )
        assert response.status_code == 202, response.text
    open_runs.wait_for(count)

    assert manager.post("/executions/r0/cancel").status_code == 200
    # Each run's options reach its thread, and no thread keeps the process alive.
    assert {run["execution_id"] for run in open_runs.started} == {f"r{i}" for i in range(count)}
    first = open_runs.started[0]
    assert (first["rate_limit_override"], first["mode"]) == (7, "local")
    assert first["enable_duplicate_records"] is False
    assert len(set(open_runs.threads)) == count
    assert all(thread.daemon for thread in open_runs.threads)


def test_resume_and_retry_run_on_threads_of_their_own(
    manager: TestClient, db: Session, open_runs: _OpenRuns, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app_module, "_resume_execution_sync", open_runs)
    _execution(db, "paused", "paused")
    _execution(db, "failed", "failed")
    _job(db, "j", "failed", "failed", error_message="boom")

    assert manager.post("/executions/paused/resume").status_code == 200
    assert manager.post("/executions/failed/retry-failed").json()["requeued"] == 1

    open_runs.wait_for(2)
    assert sorted(open_runs.started) == ["failed", "paused"]
    assert all(thread.daemon for thread in open_runs.threads)


async def test_a_restart_resumes_every_run_and_leaves_the_loops_executor_free(
    db: Session, factory: Any, open_runs: _OpenRuns, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(app_module, "SessionLocal", factory)
    monkeypatch.setattr(app_module, "_resume_execution_sync", open_runs)
    count = 40  # the default executor has at most 32 threads
    for i in range(count):
        _execution(db, "running", f"r{i}")

    await app_module._recover_interrupted_executions()
    await asyncio.wait_for(asyncio.to_thread(open_runs.wait_for, count), 15)

    assert set(open_runs.started) == {f"r{i}" for i in range(count)}


# ----- /errors ------------------------------------------------------------------------


def test_errors_answers_at_most_a_page(
    manager: TestClient,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _execution(db, "failed")
    for i in range(5):
        _job(db, f"j{i}", "failed", error_message=f"boom {i}")
    caplog.set_level(logging.INFO, logger="reflowfy.reflow_manager.app")
    url = "/executions/e/errors"

    def ids(query: str = "") -> List[str]:
        return [row["job_id"] for row in manager.get(url + query).json()]

    assert ids() == ["j0", "j1", "j2", "j3", "j4"]
    assert ids("?limit=2") == ["j0", "j1"]
    assert ids("?limit=2&offset=4") == ["j4"]
    assert ids("?offset=9") == []
    assert manager.get(url + "?limit=1001").status_code == 422
    assert not [r for r in caplog.records if vars(r).get("event") == "execution_errors_capped"]

    monkeypatch.setattr(app_module, "MAX_ERRORS", 5)
    assert len(ids("?limit=5")) == 5
    (capped,) = [r for r in caplog.records if vars(r).get("event") == "execution_errors_capped"]
    assert vars(capped)["execution_id"] == "e"


# ----- the API ------------------------------------------------------------------------


async def test_a_manager_that_does_not_answer_leaves_the_api_answering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked, answer = threading.Event(), threading.Event()

    class _StuckClient:
        def execute(self, pipeline: Any, **_: Any) -> ExecutionStatus:
            asked.set()
            answer.wait(10)
            return ExecutionStatus("e", pipeline.name, "running")

    app = create_app()
    pipeline = pipeline_registry.get(PIPE)
    api_routes.create_pipeline_routes(app, pipeline, _StuckClient())
    path = f"{api_routes.pipeline_route_base(pipeline)}/run?env=dev"

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://api") as client:
        run = asyncio.create_task(client.post(path))
        try:
            assert await asyncio.wait_for(asyncio.to_thread(asked.wait, 5), 6)
            health = await client.get("/health")
            assert health.status_code == 200 and not run.done()
        finally:
            answer.set()
        assert (await run).status_code == 200
