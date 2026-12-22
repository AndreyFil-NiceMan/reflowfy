"""What a stored row becomes in ClickHouse (``reflowfy.analytics.facts``)."""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict

from reflowfy.analytics import facts, schema

UTC = timezone.utc
AT = datetime(2026, 12, 20, 8, 0, 0)


def _job(**overrides: Any) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        "job_id": "j1",
        "execution_id": "e1",
        "state": "completed",
        "batch_number": 3,
        "attempts": 1,
        "error_message": None,
        "error_traceback": None,
        "created_at": AT.isoformat(),
        "dispatched_at": None,
        "completed_at": (AT + timedelta(seconds=2)).isoformat(),
        "stats": {
            "records_input": 10,
            "records_output": 8,
            "records_skipped": 2,
            "duration_seconds": 1.25,
            "destination_write_time": 0.5,
            "destination_type": "KafkaDestination",
            "step_retries": {"source:X": 2},
            "record_skip_reasons": {"too old": 2},
            "started_pipelines": {"child": {"runs": 1, "records": 4}, "bad": "x"},
            "error_history": [
                {"type": "TimeoutError", "message": "slow", "at": AT.isoformat()},
                "not an entry",
            ],
            "steps": [
                {
                    "name": "a",
                    "mode": "sync",
                    "records_in": 10,
                    "records_out": 8,
                    "duration_ms": 4.5,
                    "skip_reasons": {"too old": 2},
                },
                "not a step",
                {"name": "b", "mode": "per_record", "concurrency": 16},
            ],
        },
    }
    row.update(overrides)
    return row


def test_times_become_aware_utc() -> None:
    assert facts.utc(AT) == AT.replace(tzinfo=UTC)
    plus_two = datetime(2026, 12, 20, 10, 0, tzinfo=timezone(timedelta(hours=2)))
    assert facts.utc(plus_two) == AT.replace(tzinfo=UTC)


def test_a_skipped_job_has_its_own_outcome() -> None:
    assert facts.outcome_of("completed", {"skip_reason": "empty"}) == facts.SKIPPED
    assert facts.outcome_of("completed", {}) == "completed"
    assert facts.outcome_of("failed", {"skip_reason": "x"}) == "failed"


def test_a_job_outcome_row_in_column_order() -> None:
    row = dict(zip(schema.JOB_COLUMNS, facts.job_outcome_row(_job(), "p", 2, 4000)))
    assert row["pipeline_name"] == "p" and row["depth"] == 2
    assert (row["outcome"], row["state"], row["batch_number"]) == ("completed", "completed", 3)
    assert (row["records_input"], row["records_output"], row["records_skipped"]) == (10, 8, 2)
    assert (row["duration_ms"], row["destination_write_ms"]) == (1250.0, 500.0)
    assert row["step_retries"] == {"source:X": 2}
    assert row["skip_reasons"] == {"too old": 2}
    assert row["started_pipelines"] == {"child": 1}
    assert row["error_history"] == [("TimeoutError", "slow", AT.replace(tzinfo=UTC))]
    assert row["completed_at"] == (AT + timedelta(seconds=2)).replace(tzinfo=UTC)
    assert row["dispatched_at"] is None and row["error_message"] == ""


def test_a_failed_job_keeps_its_error_and_a_cut_traceback() -> None:
    job = _job(
        state="failed",
        error_message="boom",
        error_traceback="x" * 50,
        stats={"error_type": "KeyError", "records_input": True},
    )
    row = dict(zip(schema.JOB_COLUMNS, facts.job_outcome_row(job, "p", 0, 10)))
    assert (row["outcome"], row["error_type"], row["error_message"]) == (
        "failed",
        "KeyError",
        "boom",
    )
    assert row["error_traceback"] == "x" * 10 + "…"
    assert row["records_input"] == 0  # a bool is not a count
    assert row["step_retries"] == {} and row["error_history"] == []
    assert (row["trace_id"], row["trace_kept"], row["error_trace_ids"]) == ("", False, [])


def test_the_trace_of_the_last_run_and_of_each_failed_one_beside_its_error() -> None:
    history = [
        {"type": "TimeoutError", "message": "slow", "trace_id": "t1"},
        {"type": "OSError", "message": "gone"},  # its trace was not kept
    ]
    stats = {"trace_id": "t3", "trace_kept": True, "error_history": history}
    row = dict(zip(schema.JOB_COLUMNS, facts.job_outcome_row(_job(stats=stats), "p", 0, 10)))
    assert (row["trace_id"], row["trace_kept"]) == ("t3", True)
    assert row["error_trace_ids"] == ["t1", ""]
    assert [entry[0] for entry in row["error_history"]] == ["TimeoutError", "OSError"]


def test_a_job_cancelled_before_it_ran_has_zero_counts() -> None:
    job = _job(state="cancelled", stats=None, completed_at=AT)
    row = dict(zip(schema.JOB_COLUMNS, facts.job_outcome_row(job, "p", 0, 10)))
    assert row["outcome"] == "cancelled" and row["records_output"] == 0
    assert facts.job_step_rows(job, "p") == []


def test_one_step_row_per_step() -> None:
    rows = [dict(zip(schema.STEP_COLUMNS, r)) for r in facts.job_step_rows(_job(), "p")]
    assert [(r["step_index"], r["step_name"], r["mode"]) for r in rows] == [
        (0, "a", "sync"),
        (2, "b", "per_record"),
    ]
    assert (rows[0]["records_skipped"], rows[0]["skip_reasons"]) == (2, {"too old": 2})
    assert (rows[0]["concurrency"], rows[1]["concurrency"]) == (None, 16)
    assert rows[1]["duration_ms"] == 0.0


def test_an_execution_row_counts_jobs_by_outcome() -> None:
    execution = {
        "execution_id": "e1",
        "pipeline_name": "p",
        "state": "failed",
        "triggered_by": "api",
        "mode": "local",
        "parent_execution_id": None,
        "depth": 0,
        "no_data": None,
        "total_jobs": 4,
        "records_in": 5,
        "rate_limit": 2.5,
        "runtime_params": {"b": 1, "a": "***"},
        "created_at": AT,
        "started_at": None,
        "completed_at": AT + timedelta(seconds=9),
    }
    counts = {"completed": 2, "failed": 1, facts.SKIPPED: 1}
    row = dict(zip(schema.EXECUTION_COLUMNS, facts.execution_row(execution, counts)))
    assert (row["jobs_completed"], row["jobs_failed"], row["jobs_skipped"]) == (2, 1, 1)
    assert row["jobs_cancelled"] == 0 and row["no_data"] is False
    assert row["params_redacted"] == '{"a": "***", "b": 1}'
    assert (row["rate_limit"], row["record_rate_limit"]) == (2.5, None)
    assert row["parent_execution_id"] == "" and row["started_at"] is None
    without = dict(
        zip(
            schema.EXECUTION_COLUMNS, facts.execution_row({**execution, "runtime_params": None}, {})
        )
    )
    assert without["params_redacted"] == "{}"


def test_a_start_row() -> None:
    start = {
        "execution_id": "c1",
        "parent_execution_id": "e1",
        "parent_job_id": "j1",
        "pipeline_name": "child",
        "status": "started",
        "records": 4,
        "depth": 1,
        "rate_limit": None,
        "error": None,
        "created_at": AT.isoformat(),
        "started_at": AT.isoformat(),
        "updated_at": AT.isoformat(),
    }
    row = dict(zip(schema.START_COLUMNS, facts.pipeline_start_row(start)))
    assert (row["child_execution_id"], row["target"], row["records"]) == ("c1", "child", 4)
    assert row["started_at"] == AT.replace(tzinfo=UTC) and row["error"] == ""


def test_a_finished_row_without_its_time_is_refused() -> None:
    import pytest

    with pytest.raises(ValueError, match="completed_at"):
        facts.job_outcome_row(_job(completed_at=None), "p", 0, 10)
