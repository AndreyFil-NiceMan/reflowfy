"""job_history.py against a real SQLite database: jobs finished per minute and per hour,
failed jobs grouped by error type, and a job payload with its long lists cut short."""

import json
from datetime import datetime, timedelta, timezone
from typing import Any, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.reflow_manager.job_history import (
    error_groups,
    failures_over_time,
    finished_per_minute,
    hourly,
    naive_utc,
    payload_preview,
    timeline,
)
from reflowfy.store.models import Base, Execution, Job

NOW = datetime(2026, 6, 1, 12, 30, 20)


@pytest.fixture
def db(tmp_path) -> Session:
    engine = create_engine(f"sqlite:///{tmp_path}/history.db")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    yield session
    session.close()
    engine.dispose()


def _execution(db: Session, eid: str, pipeline: str = "p") -> None:
    db.add(Execution(execution_id=eid, pipeline_name=pipeline, state="running"))


_n = 0


def _job(db: Session, eid: str, state: str, at: Any, **cols: Any) -> str:
    global _n
    _n += 1
    job_id = cols.pop("job_id", f"j{_n:04d}")
    # The worker writes both in one statement (JobStore._write_job_row).
    cols.setdefault("processed_records", (cols.get("stats") or {}).get("records_output", 0))
    db.add(
        Job(
            job_id=job_id,
            execution_id=eid,
            job_payload={},
            batch_number=1,
            state=state,
            completed_at=at,
            **cols,
        )
    )
    return job_id


def test_naive_utc():
    assert naive_utc(NOW) is NOW
    aware = datetime(2026, 6, 1, 14, 0, tzinfo=timezone(timedelta(hours=2)))
    assert naive_utc(aware) == datetime(2026, 6, 1, 12, 0)
    # Past the calendar's ends once converted: the end itself, not an OverflowError.
    east, west = timezone(timedelta(hours=5)), timezone(timedelta(hours=-5))
    assert naive_utc(datetime(1, 1, 1, tzinfo=east)) == datetime.min
    assert naive_utc(datetime(9999, 12, 31, 23, tzinfo=west)) == datetime.max


def test_finished_per_minute_counts_the_last_minutes_oldest_first(db):
    _execution(db, "e")
    _execution(db, "other")
    _job(db, "e", "completed", NOW - timedelta(seconds=5))  # this minute
    _job(db, "e", "failed", NOW - timedelta(seconds=10))
    _job(db, "e", "deduplicated", NOW - timedelta(minutes=2))
    _job(db, "e", "completed", NOW - timedelta(minutes=40))  # before the window
    _job(db, "e", "running", None)
    _job(db, "e", "cancelled", NOW)  # not finished work
    _job(db, "other", "completed", NOW)
    db.commit()

    minutes = finished_per_minute(db, "e", minutes=5, now=NOW)

    assert minutes == [0, 0, 1, 0, 2]
    assert len(finished_per_minute(db, "e", now=NOW)) == 30
    assert finished_per_minute(db, "nope", minutes=3, now=NOW) == [0, 0, 0]


def test_hourly_sums_jobs_and_records_per_hour(db):
    _execution(db, "e")
    since = datetime(2026, 6, 1, 10, 15)
    _job(db, "e", "completed", datetime(2026, 6, 1, 10, 20), stats={"records_input": 5})
    _job(
        db,
        "e",
        "completed",
        datetime(2026, 6, 1, 12, 1),
        stats={"records_input": 3, "records_output": 2},
    )
    _job(db, "e", "failed", datetime(2026, 6, 1, 12, 2))
    _job(db, "e", "deduplicated", datetime(2026, 6, 1, 11, 59))
    _job(db, "e", "completed", datetime(2026, 6, 1, 9, 0))  # before since
    _job(db, "e", "completed", datetime(2026, 6, 1, 13, 5))  # after now was read
    db.commit()

    hours = hourly(db, since, now=NOW)

    assert [h["hour"] for h in hours] == [
        "2026-06-01T10:00:00",
        "2026-06-01T11:00:00",
        "2026-06-01T12:00:00",
    ]
    assert hours[0] == {
        "hour": "2026-06-01T10:00:00",
        "completed": 1,
        "failed": 0,
        "deduplicated": 0,
        "records_in": 5,
        "records_out": 0,
    }
    assert (hours[1]["deduplicated"], hours[1]["completed"]) == (1, 0)
    assert (hours[2]["completed"], hours[2]["failed"]) == (1, 1)
    assert (hours[2]["records_in"], hours[2]["records_out"]) == (3, 2)
    assert len(hourly(db, NOW - timedelta(hours=1))) >= 2  # default now


@pytest.fixture
def failures(db: Session) -> Session:
    _execution(db, "a1", "alpha")
    _execution(db, "a2", "alpha")
    _execution(db, "b1", "beta")
    t = datetime(2026, 6, 1, 8, 0)
    _job(
        db,
        "a1",
        "failed",
        t + timedelta(hours=2),
        job_id="k2",
        stats={"error_type": "KeyError"},
        error_message="KeyError: 'id'",
    )
    _job(db, "a1", "failed", t + timedelta(hours=1), job_id="k3", stats={"error_type": "KeyError"})
    _job(db, "a2", "failed", None, job_id="k4", stats={"error_type": "KeyError"})
    _job(db, "b1", "failed", None, job_id="k1", stats={"error_type": "KeyError"})
    _job(
        db,
        "b1",
        "failed",
        t + timedelta(hours=3),
        job_id="k5",
        stats={"error_type": "KeyError"},
    )
    _job(
        db,
        "b1",
        "failed",
        t,
        job_id="d1",
        stats={"error_type": "DestinationError"},
        error_message="post to https://u:hunter2@h/x failed",
    )
    _job(db, "a1", "failed", t, job_id="n1")  # before the worker stored a type
    _job(db, "a1", "completed", t, stats={"error_type": "KeyError"})
    db.commit()
    return db


def test_error_groups_across_executions_and_pipelines(failures):
    groups = error_groups(failures)

    assert [(g["error_type"], g["count"]) for g in groups] == [
        ("KeyError", 5),
        (None, 1),  # ties sort by type, an unknown one first
        ("DestinationError", 1),
    ]
    key = groups[0]
    assert key["executions"] == 3 and key["pipelines"] == ["alpha", "beta"]
    assert key["first_failed_at"] == "2026-06-01T09:00:00"
    assert key["last_failed_at"] == "2026-06-01T11:00:00"
    assert (key["sample_job_id"], key["sample_execution_id"]) == ("k1", "b1")
    assert key["sample_error_message"] is None

    (dest,) = [g for g in groups if g["error_type"] == "DestinationError"]
    assert "hunter2" not in dest["sample_error_message"]
    (untyped,) = [g for g in groups if g["error_type"] is None]
    assert untyped["sample_job_id"] == "n1"


def test_error_groups_order_ties_by_type(failures):
    groups = error_groups(failures, execution_id="b1")
    assert [(g["error_type"], g["count"]) for g in groups] == [
        ("KeyError", 2),
        ("DestinationError", 1),
    ]
    assert groups[0]["first_failed_at"] == groups[0]["last_failed_at"] == "2026-06-01T11:00:00"


def test_error_groups_filters(failures):
    assert [g["error_type"] for g in error_groups(failures, pipeline="beta")] == [
        "KeyError",
        "DestinationError",
    ]
    (only,) = error_groups(failures, error_type="DestinationError")
    assert only["pipelines"] == ["beta"]
    since = error_groups(failures, since=datetime(2026, 6, 1, 9, 30))
    assert [(g["error_type"], g["count"]) for g in since] == [("KeyError", 2)]
    assert error_groups(failures, execution_id="nope") == []


def test_error_groups_with_no_failure_time_at_all(db):
    _execution(db, "e")
    _job(db, "e", "failed", None, stats={"error_type": "ValueError"})
    db.commit()
    (group,) = error_groups(db)
    assert group["first_failed_at"] is None and group["last_failed_at"] is None


def test_error_groups_until_a_time_and_over_the_range(failures):
    start, end = datetime(2026, 6, 1, 8, 0), datetime(2026, 6, 1, 11, 0)
    groups = error_groups(failures, since=start, until=end)
    # The failure at 11:00 is the next range's.
    assert {g["error_type"]: g["count"] for g in groups} == {
        "KeyError": 2,
        None: 1,
        "DestinationError": 1,
    }
    assert failures_over_time(failures, start, end, 3) == {
        "KeyError": {1: 1, 2: 1},
        None: {0: 1},
        "DestinationError": {0: 1},
    }
    assert failures_over_time(failures, start, end, 3, pipeline="beta") == {
        "DestinationError": {0: 1}
    }
    assert failures_over_time(failures, start, end, 1, error_type="KeyError") == {
        "KeyError": {0: 2}
    }


def test_timeline_counts_a_range_by_step_by_pipeline_and_the_one_before(db):
    _execution(db, "a", "alpha")
    _execution(db, "b", "beta")
    start, end = datetime(2026, 6, 1, 10, 5), datetime(2026, 6, 1, 10, 25)
    sent = {"records_output": 5}
    _job(db, "a", "completed", start, stats=sent)  # the first moment of the range
    _job(db, "a", "deduplicated", datetime(2026, 6, 1, 10, 12))
    _job(db, "b", "failed", datetime(2026, 6, 1, 10, 13))
    _job(db, "b", "completed", end, stats=sent)  # the first moment after it
    _job(db, "b", "cancelled", datetime(2026, 6, 1, 10, 13))  # not finished work
    _job(db, "a", "failed", datetime(2026, 6, 1, 10, 4))
    _job(db, "a", "completed", datetime(2026, 6, 1, 9, 45), stats=sent)  # just as long before
    _job(db, "a", "completed", datetime(2026, 6, 1, 9, 44), stats=sent)
    db.commit()

    def counts(completed: int, failed: int, deduplicated: int, records_out: int) -> dict:
        return {
            "completed": completed,
            "failed": failed,
            "deduplicated": deduplicated,
            "records_out": records_out,
        }

    assert timeline(db, start, end, 600) == {
        "total": counts(1, 1, 1, 5),
        "before": counts(1, 1, 0, 5),
        "buckets": [
            {"at": "2026-06-01T10:00:00", **counts(1, 0, 0, 5)},
            {"at": "2026-06-01T10:10:00", **counts(0, 1, 1, 0)},
            {"at": "2026-06-01T10:20:00", **counts(0, 0, 0, 0)},
        ],
        "pipelines": [
            {"pipeline": "alpha", **counts(1, 0, 1, 5)},
            {"pipeline": "beta", **counts(0, 1, 0, 0)},
        ],
    }


@pytest.fixture
def stats_read(db: Session) -> List[str]:
    """The path of every value a query reads out of a job's stats JSON, once per row."""
    paths: List[str] = []

    def json_extract(document: Any, path: str) -> Any:
        paths.append(path)
        return json.loads(document).get(path.split('"')[1]) if document else None

    db.connection().connection.create_function("JSON_EXTRACT", 2, json_extract)
    return paths


def _an_hour_of_jobs(db: Session) -> None:
    """Three that sent 5 records of 6, one that failed with 2 sent, and one retried after such
    a failure (its stats cleared, not its count) whose worker was then lost."""
    _execution(db, "e", "alpha")
    at = datetime(2026, 6, 1, 12, 10)
    sent, failed = ({"records_input": 6, "records_output": n} for n in (5, 2))
    for state in ("completed", "completed", "deduplicated"):
        _job(db, "e", state, at, stats=sent)
    _job(db, "e", "failed", at, stats=failed)
    _job(db, "e", "failed", at, processed_records=9)
    db.flush()


def test_a_timeline_parses_no_stats_but_a_failed_jobs(db, stats_read):
    _an_hour_of_jobs(db)

    total = timeline(db, NOW - timedelta(hours=1), NOW, 600)["total"]

    assert total == {"completed": 2, "failed": 2, "deduplicated": 1, "records_out": 17}
    assert set(stats_read) == {'$."records_output"'}
    assert len(stats_read) == 2  # the two failed jobs


def test_hourly_parses_a_jobs_stats_for_what_it_fetched_only(db, stats_read):
    _an_hour_of_jobs(db)

    [hour] = hourly(db, datetime(2026, 6, 1, 12, 0), now=NOW)

    assert (hour["records_in"], hour["records_out"]) == (24, 17)
    assert stats_read.count('$."records_output"') == 2  # the two failed jobs
    assert stats_read.count('$."records_input"') == 5


def test_payload_preview_cuts_long_lists_and_names_them():
    payload = {
        "source": {"config": {"records": [{"id": i} for i in range(25)], "fields": ["a"]}},
        "metadata": {"batches": [[1] * 30]},
    }

    preview = payload_preview(payload)

    assert preview["source"]["config"]["records"] == [{"id": i} for i in range(20)]
    assert preview["source"]["config"]["fields"] == ["a"]
    assert preview["metadata"]["batches"] == [[1] * 20]
    assert preview["_truncated"] == {"source.config.records": 25, "metadata.batches[]": 30}
    assert len(payload["source"]["config"]["records"]) == 25  # the original is untouched


def test_payload_preview_leaves_short_and_non_dict_payloads_as_they_are():
    assert payload_preview({"a": [1, 2]}) == {"a": [1, 2]}
    assert payload_preview(list(range(5)), shown=2) == [0, 1]  # nowhere to name the cut
    assert payload_preview(None) is None
