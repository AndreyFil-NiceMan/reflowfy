"""Text from user code that Postgres refuses is made storable where it is written."""

import json
import logging
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from reflowfy.core.exceptions import SkipJob
from reflowfy.observability.logging import ECSJSONFormatter, TextFormatter
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.store.models import Base, Execution, Job
from reflowfy.store.states import ExecutionState, JobState
from reflowfy.store.storable import ErrorText, storable
from reflowfy.worker.executor import WorkerExecutor
from test_worker_executor_paths import (
    FakeDest,
    FakePipeline,
    _payload,
    register,
)

ODD = "cut \ud83d and \x00 \U0001f600"
CLEAN = "cut ? and  \U0001f600"


def test_storable_changes_only_what_postgres_refuses() -> None:
    value = {ODD: [ODD, (ODD, 1, None, 2.5, True)], "plain": "text"}

    assert storable(value) == {CLEAN: [CLEAN, [CLEAN, 1, None, 2.5, True]], "plain": "text"}


class Raises(FakePipeline):
    def __init__(self, name: str, error: Exception) -> None:
        super().__init__(name, FakeDest())
        self.error = error

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        raise self.error


@pytest.mark.parametrize("error", [SkipJob(ODD), ValueError(ODD)], ids=["dropped", "failed"])
async def test_the_worker_writes_a_storable_row(
    tmp_path: Any,
    request: pytest.FixtureRequest,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    # pytest keeps the lines in its report, which has no way to carry half a character.
    caplog.set_level("CRITICAL", logger="reflowfy")
    add = request.getfixturevalue(register.__name__)
    add(Raises("odd_text", error))
    engine = create_engine(f"sqlite:///{tmp_path}/jobs.db")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        db.add(Execution(execution_id="e1", pipeline_name="odd_text", state="running"))
        payload = _payload("odd_text", job_id="j1", execution_id="e1", records=[{"id": 1}])
        db.add(Job(job_id="j1", execution_id="e1", state="running", job_payload=payload))
        db.commit()

    worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{tmp_path}/jobs.db")
    await worker.execute_job(payload)
    await worker.close()

    with Session(engine) as db:
        job = db.get(Job, "j1")
        assert job is not None and job.stats is not None
        if isinstance(error, SkipJob):
            assert (job.state, job.stats["skip_reason"]) == (JobState.COMPLETED, CLEAN)
        else:
            assert job.state == JobState.FAILED
            assert CLEAN in str(job.error_message) and CLEAN in str(job.error_traceback)
            assert CLEAN in job.stats["error"]
        assert storable(job.stats) == job.stats


def test_the_managers_writes_are_storable(tmp_path: Any) -> None:
    engine = create_engine(f"sqlite:///{tmp_path}/runs.db")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        db.add(Execution(execution_id="e1", pipeline_name="p", state="running"))
        db.add(Job(job_id="j1", execution_id="e1", state="running", job_payload={}))
        db.commit()

        JobManager(db).update_job_state("j1", JobState.FAILED, error_message=ODD)
        ExecutionManager(db).end_execution("e1", ExecutionState.FAILED, error_message=ODD)
        db.expire_all()

        job, execution = db.get(Job, "j1"), db.get(Execution, "e1")
        assert job is not None and execution is not None
        assert job.error_message == CLEAN
        assert execution.error_message == CLEAN


@pytest.mark.parametrize("formatter", [ECSJSONFormatter("api", "local"), TextFormatter()])
def test_a_line_with_half_a_character_can_be_written(formatter: logging.Formatter) -> None:
    def line(message: str) -> str:
        return formatter.format(logging.makeLogRecord({"msg": message, "levelname": "INFO"}))

    def shown(text: str) -> str:
        parsed = isinstance(formatter, ECSJSONFormatter)
        return str(json.loads(text)["message"]) if parsed else text

    assert "cut ? and \U0001f600" in shown(line("cut \ud83d and \U0001f600"))
    shown(line("cut \ud83d")).encode()  # what stdout and the Elasticsearch client do


URL = "postgresql://app:hunter2@db/x"
MASKED = "postgresql://app:***@db/x"


def test_every_column_that_holds_an_error_masks_it() -> None:
    named = ("error_message", "error_traceback", "hook_error", "error")
    columns = [c for t in Base.metadata.sorted_tables for c in t.columns if c.name in named]

    assert len(columns) == 8
    assert [str(c) for c in columns if not isinstance(c.type, ErrorText)] == []


def test_an_error_is_stored_without_the_password_it_quotes(tmp_path: Any) -> None:
    engine = create_engine(f"sqlite:///{tmp_path}/errors.db")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        db.add(Execution(execution_id="e1", pipeline_name="p", state="running", hook_error=URL))
        db.add(Job(job_id="j1", execution_id="e1", state="pending", job_payload={}))
        db.commit()
        JobManager(db).fail_unstarted_jobs("e1", f"The run stopped: {URL}")
        ExecutionManager(db).end_execution(
            "e1", ExecutionState.FAILED, error_message=f"no {URL}\x00"
        )

        # As the database holds them: a route would mask them again.
        run = db.execute(text("SELECT error_message, hook_error FROM executions")).one()
        job = db.execute(text("SELECT error_message FROM jobs")).scalar_one()
    assert tuple(run) == (f"no {MASKED}", MASKED)
    assert job == f"The run stopped: {MASKED}"


def test_a_text_to_look_for_is_not_masked(tmp_path: Any) -> None:
    # Masking the pattern of a search for "LINE 1: x" left "%", which finds every job.
    engine = create_engine(f"sqlite:///{tmp_path}/search.db")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        db.add(Job(job_id="j1", execution_id="e1", state="failed", job_payload={}))
        db.query(Job).update({"error_message": "boom"})
        db.commit()
        found = db.query(Job.job_id).filter(Job.error_message.contains("LINE 1: x")).all()
        assert found == []
        assert db.query(Job.job_id).filter(Job.error_message.contains("oo")).count() == 1
