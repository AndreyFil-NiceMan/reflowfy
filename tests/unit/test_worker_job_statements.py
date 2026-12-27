"""What the worker's writes to a job row cost it, apart from the database.

A small job spent more time in SQLAlchemy than anywhere else: each delivery built its
statements anew, and each UPDATE compiled an evaluator to look for changed objects in a
session that held none.
"""

from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Type

import pytest
from sqlalchemy import Select, Update, create_engine, event, select
from sqlalchemy.orm import ORMExecuteState, Session

from reflowfy.execution.content_dedup import RecordsInFlight
from reflowfy.store.models import Base, Execution, Job
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.job_store import PAUSED_EXECUTION, JobWrite

pytestmark = pytest.mark.real_claim


@pytest.fixture
async def worker(tmp_path: Path) -> AsyncIterator[WorkerExecutor]:
    """A worker, with two jobs of a running execution and one of a paused one."""
    engine = create_engine(f"sqlite:///{tmp_path}/t.db")
    Base.metadata.create_all(engine)
    zero = {
        "records_in": 0,
        "records_out": 0,
        "records_skipped": 0,
        "records_deduplicated": 0,
    }
    with Session(engine) as db:
        db.add(Execution(execution_id="e", pipeline_name="p", state="running", **zero))
        db.add(Execution(execution_id="held", pipeline_name="p", state="paused"))
        for job_id, execution_id in (("j1", "e"), ("j2", "e"), ("paused", "held")):
            db.add(
                Job(job_id=job_id, execution_id=execution_id, job_payload={}, state="dispatched")
            )
        db.commit()
    engine.dispose()
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{tmp_path}/t.db")
    yield executor
    await executor.close()


async def _claimed(worker: WorkerExecutor, job_id: str) -> JobStats:
    stats = JobStats()
    assert await worker._claim_job(job_id, stats) is None
    assert await worker._still_owns(job_id, stats)
    return stats


async def _deliver(worker: WorkerExecutor, job_id: str, **counts: int) -> None:
    """The three transactions of an ordinary job: claim, check before the send, outcome."""
    stats = await _claimed(worker, job_id)
    stats.success = True
    for name, count in counts.items():
        setattr(stats, name, count)
    assert await worker._save_outcome("e", job_id, stats) is JobWrite.SAVED


async def test_no_update_looks_for_objects_in_the_session(worker: WorkerExecutor) -> None:
    updates: List[Any] = []

    def record(state: ORMExecuteState) -> None:
        if state.is_update:
            options = state.statement.get_execution_options()
            updates.append(options.get("synchronize_session", "auto"))

    event.listen(Session, "do_orm_execute", record)
    try:
        await _deliver(worker, "j1")
        assert await worker._claim_job("paused") == PAUSED_EXECUTION
        waiting = await _claimed(worker, "j2")
        await worker._wait_for_other_job("j2", waiting, RecordsInFlight(1, ["j1"]))
    finally:
        event.remove(Session, "do_orm_execute", record)

    # Claim, outcome and totals; a refused claim and the hand-back; claim and wait.
    assert updates == [False] * 7


async def test_a_job_builds_only_the_statement_that_differs_by_outcome(
    worker: WorkerExecutor, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The first one also has the connection pool build its own ping.
    await _deliver(worker, "j1", records_input=10, records_output=7, records_skipped=3)
    built: Dict[str, int] = {"Update": 0, "Select": 0}

    def count(kind: Type[Any]) -> None:
        init = kind.__init__

        def counted(self: Any, *args: Any, **kwargs: Any) -> None:
            built[kind.__name__] += 1
            init(self, *args, **kwargs)

        monkeypatch.setattr(kind, "__init__", counted)

    count(Update)
    count(Select)
    await _deliver(worker, "j2", records_input=5, records_output=1, records_deduplicated=4)
    assert built == {"Update": 1, "Select": 0}
    monkeypatch.undo()

    # Each delivery ran them with its own values.
    async with worker.sessions() as db:
        jobs = (
            await db.execute(
                select(Job.job_id, Job.state, Job.attempts, Job.processed_records, Job.claimed_by)
                .where(Job.execution_id == "e")
                .order_by(Job.job_id)
            )
        ).all()
        totals = (
            await db.execute(
                select(
                    Execution.records_in,
                    Execution.records_out,
                    Execution.records_skipped,
                    Execution.records_deduplicated,
                ).where(Execution.execution_id == "e")
            )
        ).one()
    assert [tuple(job[:4]) for job in jobs] == [
        ("j1", "completed", 1, 7),
        ("j2", "completed", 1, 1),
    ]
    assert jobs[0].claimed_by != jobs[1].claimed_by
    assert tuple(totals) == (15, 8, 3, 4)
