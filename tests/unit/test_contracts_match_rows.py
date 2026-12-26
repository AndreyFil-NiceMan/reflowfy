"""Every key a stored row is answered with is in its contract, or listed here as left out.

``Answer`` keeps the keys it does not name, so a column added to a row but not to its
contract reached the client all the same, only missing from the console's generated types.
"""

import ast
import inspect
import textwrap
from datetime import datetime
from typing import Any, Dict, FrozenSet, Optional, Set, Type

import pytest

from reflowfy.contracts._base import Answer
from reflowfy.contracts.dlq import DLQJobResponse
from reflowfy.contracts.executions import ChildRun, ExecutionRow, ExecutionSummary
from reflowfy.contracts.jobs import ErrorHistoryEntry, JobRow
from reflowfy.contracts.jobs import JobStats as StatsContract
from reflowfy.contracts.schedules import ArchivedRun, ScheduleRow
from reflowfy.contracts.system import WorkerRow
from reflowfy.core.job_retry import describe_error
from reflowfy.store.models import (
    DLQJob,
    DLQJobArchive,
    Execution,
    Job,
    PipelineSchedule,
    PipelineStart,
    WorkerProcess,
)
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.job_store import _history_entry

T0 = datetime(2026, 12, 1)
NONE: FrozenSet[str] = frozenset()

#: Keys of a job's stats the contract does not name: how the worker did it, for whoever reads
#: the row. One the console starts to read moves to the contract.
STATS_NOT_IN_THE_CONTRACT = frozenset(
    {
        "start_time",
        "end_time",
        "throughput_records_per_second",
        "error",
        "success",
        "dedup_waits",
        "sent_by_earlier_run",
        "source_fetches",
        "record_rate_limit",
        "record_rate_tokens",
        "record_rate_sends",
        "record_rate_carried",
        "record_rate_preallocated",
        "record_rate_refills",
        "record_rate_wait_seconds",
        "record_rate_stopped",
        "record_rate_parks",
        "transformed_per_slice",
        "parked",
        "resume_in_seconds",
        "trace_kept",
    }
)

EXECUTION = Execution(execution_id="e", pipeline_name="p", state="running", created_at=T0)
SCHEDULE = PipelineSchedule(pipeline_name="p", schedule_name="s", enabled="true")
WORKER = WorkerProcess(worker_id="w", hostname="h", pid=1)
START = PipelineStart(execution_id="c", parent_execution_id="e", pipeline_name="p")


@pytest.mark.parametrize(
    "row, contract, not_in_contract, added_by_the_route",
    [
        (EXECUTION.summary_dict(), ExecutionSummary, NONE, NONE),
        (EXECUTION.to_dict(), ExecutionRow, NONE, NONE),
        (Job(job_id="j", execution_id="e", state="pending").to_dict(), JobRow, NONE, NONE),
        (DLQJob(id=1).to_dict(), DLQJobResponse, NONE, {"warnings"}),
        (DLQJobArchive(id=1).to_dict(), ArchivedRun, NONE, NONE),
        (SCHEDULE.to_dict(), ScheduleRow, NONE, {"last_execution_state", "upcoming_runs"}),
        (WORKER.to_dict(), WorkerRow, NONE, {"status"}),
        (
            START.to_dict(),
            ChildRun,
            {"parent_execution_id", "parent_job_id", "rate_limit", "started_at", "updated_at"},
            {"state"},
        ),
    ],
    ids=lambda value: value.__name__ if inspect.isclass(value) else "",
)
def test_a_rows_keys_are_its_contracts(
    row: Dict[str, Any],
    contract: Type[Answer],
    not_in_contract: Set[str],
    added_by_the_route: Set[str],
) -> None:
    assert set(row) - not_in_contract == set(contract.model_fields) - added_by_the_route
    assert not_in_contract <= set(row)  # one that is gone leaves the list


def _written_keys(function: Any) -> Set[str]:
    """Every key the dict literals of ``function`` write, those of its conditional parts too:
    no single job has them all."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
    dicts = [node for node in ast.walk(tree) if isinstance(node, ast.Dict)]
    keys: list[Optional[ast.expr]] = [key for found in dicts for key in found.keys]
    return {key.value for key in keys if isinstance(key, ast.Constant)}


def test_a_jobs_stats_are_in_their_contract() -> None:
    written = _written_keys(JobStats.to_dict)
    assert set(JobStats().to_dict()) < written
    assert written - STATS_NOT_IN_THE_CONTRACT == set(StatsContract.model_fields)
    assert STATS_NOT_IN_THE_CONTRACT <= written


def test_an_earlier_failures_entry_is_its_contract() -> None:
    written = _written_keys(_history_entry) | _written_keys(describe_error)
    assert written == set(ErrorHistoryEntry.model_fields)
