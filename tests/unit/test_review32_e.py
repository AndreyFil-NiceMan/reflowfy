"""Unit checks for behaviours the coverage map claimed with no test of their own.

- the administrative ``PATCH /executions/{id}/state`` answers (``failed`` and ``cancelled``)
  carry the job counters read from the jobs table, as ``/pause`` and ``/cancel`` do;
- the API logs a run it handed to the manager as ``accepted``, not ``completed``;
- both OpenAPI documents mark ``/health`` and ``/metrics`` as needing no token
  (``security: []`` per operation) under the global bearer scheme.
"""

import logging
import types
from typing import Any, Dict, Iterator, List

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from unittest.mock import MagicMock

import reflowfy.reflow_manager.app as app_module
from reflowfy import AbstractPipeline, RuntimeParams, pipeline_registry
from reflowfy.api.routes import create_pipeline_routes
from reflowfy.execution.distributed_executor import ExecutionStatus
from reflowfy.reflow_manager.database import get_db
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.store.models import Base, Execution, Job
from reflowfy.store.states import ExecutionState, JobState

PIPE = "r32e_unit_state_route"


# ----- PATCH /executions/{id}/state answers with live counts --------------------------


@pytest.fixture
def factory(tmp_path: Any) -> Iterator["sessionmaker[Session]"]:
    engine = create_engine(
        f"sqlite:///{tmp_path}/r32e.db",
        connect_args={"timeout": 30, "check_same_thread": False},
    )
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


@pytest.fixture
def client(
    factory: "sessionmaker[Session]", monkeypatch: pytest.MonkeyPatch
) -> Iterator[TestClient]:
    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.delenv("REFLOWFY_API_TOKEN", raising=False)
    monkeypatch.setattr(app_module, "SessionLocal", factory)
    monkeypatch.setattr(app_module, "get_pipeline_scheduler", lambda: None)

    def db_override() -> Iterator[Session]:
        session = factory()
        try:
            yield session
        finally:
            session.close()

    def manager_override() -> Iterator[ReflowManager]:
        session = factory()
        try:
            yield ReflowManager(session, execution_mode="local")
        finally:
            session.close()

    app_module.app.dependency_overrides[get_db] = db_override
    app_module.app.dependency_overrides[app_module.get_reflow_manager] = manager_override
    yield TestClient(app_module.app)
    app_module.app.dependency_overrides.clear()


def _running_execution_with_jobs(factory: "sessionmaker[Session]", eid: str) -> None:
    """A running execution whose own counters are stale (0), and the jobs it really has."""
    session = factory()
    try:
        session.add(
            Execution(
                execution_id=eid,
                pipeline_name=PIPE,
                state=ExecutionState.RUNNING,
                plan_complete=True,
                jobs_completed=0,
                jobs_dispatched=0,
                jobs_failed=0,
            )
        )
        states = [
            JobState.COMPLETED,
            JobState.COMPLETED,
            JobState.DEDUPLICATED,
            JobState.FAILED,
            JobState.RUNNING,
            JobState.PENDING,
        ]
        for n, state in enumerate(states):
            job_id = f"{eid}-j{n}"
            session.add(
                Job(
                    job_id=job_id,
                    execution_id=eid,
                    job_payload={"job_id": job_id},
                    state=state,
                    batch_number=1,
                )
            )
        session.commit()
    finally:
        session.close()


def test_a_force_fail_answers_with_the_jobs_counted_as_they_are_now(
    client: TestClient, factory: "sessionmaker[Session]"
) -> None:
    _running_execution_with_jobs(factory, "ff")

    response = client.patch(
        "/executions/ff/state", json={"state": "failed", "error_message": "stuck"}
    )

    assert response.status_code == 200, response.text
    body = response.json()
    assert (body["state"], body["error_message"]) == ("failed", "stuck")
    # The row's own counters said 0: the answer reads the jobs table (2 completed + 1
    # deduplicated, 1 failed; 5 left the manager, the pending one is now cancelled).
    assert (body["jobs_completed"], body["deduplicated_jobs"], body["jobs_failed"]) == (3, 1, 1)
    assert body["jobs_dispatched"] == 5


def test_a_cancel_through_the_state_route_answers_with_the_jobs_counted_as_they_are_now(
    client: TestClient, factory: "sessionmaker[Session]"
) -> None:
    _running_execution_with_jobs(factory, "cx")

    response = client.patch("/executions/cx/state", json={"state": "cancelled"})

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["state"] == "cancelled"
    assert (body["jobs_completed"], body["deduplicated_jobs"], body["jobs_failed"]) == (3, 1, 1)
    assert body["jobs_dispatched"] == 5


# ----- the API logs a run it handed on as "accepted" ----------------------------------


@pytest.fixture
def accepted_pipeline() -> Iterator[Any]:
    name = "r32e_unit_accepted_log"

    def define_source(self: Any, runtime_params: Any) -> Any:
        return []

    def define_transformations(self: Any, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self: Any, records: Any, runtime_params: Any) -> Any:
        return None

    namespace = {
        "name": name,
        "define_source": define_source,
        "define_transformations": define_transformations,
        "define_destination": define_destination,
    }
    types.new_class(
        "_R32eAccepted", (AbstractPipeline[RuntimeParams],), {}, lambda ns: ns.update(namespace)
    )
    pipeline = pipeline_registry.get(name)
    assert pipeline is not None
    yield pipeline
    pipeline_registry.unregister(name)


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def test_the_api_logs_a_run_it_handed_to_the_manager_as_accepted(accepted_pipeline: Any) -> None:
    executor = MagicMock()
    executor.execute.return_value = ExecutionStatus(
        execution_id="exec-r32e",
        pipeline_name=accepted_pipeline.name,
        state=ExecutionState.RUNNING,
        metadata={"mode": "local"},
    )
    app = FastAPI()
    create_pipeline_routes(app, accepted_pipeline, executor)
    routes_logger = logging.getLogger("reflowfy.api.routes")
    handler = _Records()
    level = routes_logger.level
    routes_logger.addHandler(handler)
    routes_logger.setLevel(logging.INFO)
    try:
        response = TestClient(app).post(f"/pipelines/{accepted_pipeline.name}/run")
    finally:
        routes_logger.removeHandler(handler)
        routes_logger.setLevel(level)

    assert response.status_code == 200, response.text
    finished = [r for r in handler.records if getattr(r, "event", None) == "run_finished"]
    assert [r.getMessage() for r in finished] == ["Execution exec-r32e accepted (state=running)"]
    # The run goes on in the manager: "completed" said it had finished.
    assert not any("completed" in r.getMessage() for r in handler.records)


# ----- /health and /metrics need no token in the OpenAPI documents ---------------------


def _open_paths_need_no_token(schema: Dict[str, Any]) -> None:
    assert schema["security"] == [{"bearerAuth": []}]
    for path in ("/health", "/metrics"):
        operations = schema["paths"][path]
        assert operations, path
        for method, operation in operations.items():
            assert operation["security"] == [], (path, method)
    # Every other route inherits the global bearer requirement.
    assert all(
        "security" not in operation
        for path, operations in schema["paths"].items()
        if path not in ("/health", "/metrics")
        for operation in operations.values()
    )


def test_health_and_metrics_need_no_token_in_both_openapi_documents(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from reflowfy.api.app import create_app

    monkeypatch.delenv("REFLOWFY_API_TOKEN", raising=False)

    _open_paths_need_no_token(create_app().openapi())
    _open_paths_need_no_token(app_module.app.openapi())
