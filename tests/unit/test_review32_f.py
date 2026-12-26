"""Review 32, part F: worker logs the coverage map promises, and the unhealthy-optional path
of content dedup.

- ``job_paused``: a job of a paused execution is handed back with an info line saying so
  (``reflowfy/worker/executor.py``);
- ``dedup_optional_released``: the claims of an optional ``fan_out`` destination that failed
  are given back, logged with their count (``reflowfy/worker/job_store.py``);
- the same for an optional destination skipped as unhealthy (``_unhealthy_optional`` in
  ``reflowfy/destinations/record.py``): its claims are given back too, so the next run
  writes the records there once it is healthy.
"""

import logging
from typing import Any, Dict, Iterator, List, Optional, Set
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from reflowfy.core.exceptions import DestinationError
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.destinations.fan_out import fan_out
from reflowfy.store.models import Base
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.job_store import PAUSED_EXECUTION

WORKER_LOGGER = "reflowfy.worker.executor"


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def events(self, event: str) -> List[logging.LogRecord]:
        return [r for r in self.records if getattr(r, "event", None) == event]


@pytest.fixture
def worker_logs() -> Iterator[_Records]:
    target = logging.getLogger(WORKER_LOGGER)
    handler, level = _Records(), target.level
    target.addHandler(handler)
    target.setLevel(logging.DEBUG)
    try:
        yield handler
    finally:
        target.removeHandler(handler)
        target.setLevel(level)


class Ledger(BaseDestination):
    """Writes to a class-level ledger by name; ``down`` names fail, ``sick`` are unhealthy."""

    written: Dict[str, List[Any]] = {}
    down: Set[str] = set()
    sick: Set[str] = set()

    def __init__(self, name: str):
        super().__init__({"name": name}, RetryConfig(max_attempts=1))

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        name = self.config["name"]
        if name in Ledger.down:
            raise DestinationError("ledger", "down")
        Ledger.written.setdefault(name, []).extend(records)

    async def health_check(self) -> bool:
        return self.config["name"] not in Ledger.sick


@pytest.fixture(autouse=True)
def _clean_ledger() -> Iterator[None]:
    Ledger.written, Ledger.down, Ledger.sick = {}, set(), set()
    yield
    Ledger.written, Ledger.down, Ledger.sick = {}, set(), set()


class _FanOutPipeline:
    name = "r32f-optional"

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        optional = Ledger("opt")
        return fan_out(Ledger("req"), optional, optional=[optional])


@pytest.fixture
async def dedup_worker(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    """A worker with a real (SQLite) content-dedup table; job rows are recorded, not written."""
    url = f"sqlite+aiosqlite:///{tmp_path}/r32f.db"
    engine = create_async_engine(url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()
    pipe = _FanOutPipeline()

    def get(name: str) -> Optional[_FanOutPipeline]:
        return pipe if name == pipe.name else None

    monkeypatch.setattr(pipeline_registry, "get", get)
    worker = WorkerExecutor(database_url=url)
    updates: List[JobStats] = []

    async def record(execution_id: str, job_id: str, stats: JobStats) -> None:
        updates.append(stats)

    monkeypatch.setattr(worker, "_update_job_in_db", record)
    setattr(worker, "updates", updates)
    yield worker
    await worker.close()


def _payload(job_id: str) -> Dict[str, Any]:
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": job_id,
        "pipeline_name": _FanOutPipeline.name,
        "source": {"type": "StaticSource", "config": {"records": [{"id": 1}, {"id": 2}]}},
        "metadata": {"runtime_params": {}},
        "dedup_check": True,
    }


async def _run(worker: Any, job_id: str) -> JobStats:
    await worker.execute_job(_payload(job_id))
    stats: JobStats = worker.updates[-1]
    return stats


# ---------------------------------------------------------------------------- job_paused


async def test_a_job_handed_back_for_a_paused_execution_logs_job_paused(
    monkeypatch: pytest.MonkeyPatch, worker_logs: _Records
) -> None:
    class NeverRuns:
        name = "r32f-paused"

        def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> Any:
            raise AssertionError("ran")

        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            raise AssertionError("ran")

    pipe = NeverRuns()

    def get(name: str) -> NeverRuns:
        return pipe

    monkeypatch.setattr(pipeline_registry, "get", get)
    worker = WorkerExecutor(database_url="postgresql://x/y")
    monkeypatch.setattr(worker, "_claim_job", AsyncMock(return_value=PAUSED_EXECUTION))
    monkeypatch.setattr(worker, "_update_job_in_db", AsyncMock())

    ok = await worker.execute_job(
        {"schema_version": 2, "execution_id": "e", "job_id": "j", "pipeline_name": "r32f-paused"}
    )

    assert ok is True
    [line] = worker_logs.events("job_paused")
    assert line.levelno == logging.INFO
    assert line.getMessage() == ("Execution is paused — job handed back unstarted; resume sends it")
    # Not the lines of the other short-circuits.
    assert not worker_logs.events("job_cancelled") and not worker_logs.events("job_redelivered")


# ---------------------------------------------------------------------------- dedup_optional_released


async def test_the_claims_of_a_failed_optional_destination_are_given_back_and_logged(
    dedup_worker: Any, worker_logs: _Records
) -> None:
    Ledger.down = {"opt"}

    first = await _run(dedup_worker, "j1")

    assert first.success and first.destinations_failed_optional == 1
    [line] = worker_logs.events("dedup_optional_released")
    assert line.levelno == logging.INFO
    assert line.__dict__["claims"] == 2  # one per record written nowhere else
    assert line.getMessage() == "Gave back 2 content-dedup claims of failed optional destinations"

    Ledger.down = set()
    second = await _run(dedup_worker, "j2")

    assert second.records_deduplicated == 0
    assert Ledger.written["opt"] == [{"id": 1}, {"id": 2}]
    assert len(Ledger.written["req"]) == 2  # the required one was not written twice
    assert len(worker_logs.events("dedup_optional_released")) == 1  # nothing failed this time


async def test_an_unhealthy_optional_destination_gives_back_its_claims(
    dedup_worker: Any, worker_logs: _Records
) -> None:
    Ledger.sick = {"opt"}

    first = await _run(dedup_worker, "j1")

    # Not sent to (its health check failed), counted as a failed optional destination.
    assert first.success and first.destinations_failed_optional == 1
    assert "opt" not in Ledger.written
    assert Ledger.written["req"] == [{"id": 1}, {"id": 2}]
    [line] = worker_logs.events("dedup_optional_released")
    assert line.__dict__["claims"] == 2

    Ledger.sick = set()
    second = await _run(dedup_worker, "j2")

    # Kept, the claims made this run drop both records as already written there.
    assert second.success and second.destinations_failed_optional == 0
    assert Ledger.written["opt"] == [{"id": 1}, {"id": 2}]
    assert len(Ledger.written["req"]) == 2


async def test_a_job_whose_optional_destinations_all_worked_gives_back_nothing(
    dedup_worker: Any, worker_logs: _Records
) -> None:
    stats = await _run(dedup_worker, "j1")

    assert stats.success and stats.destinations_failed_optional == 0
    assert worker_logs.events("dedup_optional_released") == []
    again = await _run(dedup_worker, "j2")
    assert again.outcome == "deduplicated"  # every claim was kept
