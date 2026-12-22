from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from reflowfy.store.models import Base, Execution, Job, PipelineStart, ProcessedRecord
from reflowfy.reflow_manager import content_dedup_scheduler
from reflowfy.reflow_manager.content_dedup_scheduler import (
    AnalyticsHold,
    Purged,
    purge_expired_content,
    purge_expired_executions,
)


@pytest.fixture
def session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def test_purge_removes_only_expired(session):
    now = datetime(2026, 6, 30, 12, 0, 0)
    session.add(
        ProcessedRecord(
            record_hash=b"o" * 32,
            job_id="j1",
            created_at=now - timedelta(hours=25),
        )
    )
    session.add(
        ProcessedRecord(
            record_hash=b"f" * 32,
            job_id="j2",
            created_at=now - timedelta(hours=1),
        )
    )
    session.commit()

    deleted = purge_expired_content(session, retention_hours=24, now=now)
    session.commit()

    remaining = {r.record_hash for r in session.query(ProcessedRecord).all()}
    assert deleted == 1
    assert remaining == {b"f" * 32}


def test_purge_executions_removes_old_finished_with_jobs(session):
    now = datetime(2026, 6, 30, 12, 0, 0)
    for eid, done in [
        ("old", now - timedelta(hours=8)),
        ("new", now - timedelta(hours=1)),
        ("running", None),
    ]:
        session.add(
            Execution(
                execution_id=eid,
                pipeline_name="p",
                state="completed",
                created_at=now - timedelta(days=30),
                completed_at=done,
            )
        )
        session.add(Job(job_id=f"j-{eid}", execution_id=eid, job_payload={}, state="completed"))
    session.commit()

    assert purge_expired_executions(session, retention_hours=0, now=now) == Purged(0, 0, 0)
    assert purge_expired_executions(session, retention_hours=7, now=now) == Purged(1, 0, 0)
    session.commit()

    assert {e.execution_id for e in session.query(Execution)} == {"new", "running"}
    assert {j.job_id for j in session.query(Job)} == {"j-new", "j-running"}


def test_purge_deletes_expired_record_claims_in_chunks(session):
    """4M-record runs leave 4M rows: the purge commits every chunk instead of
    deleting them in one transaction, and keeps going until none are left."""
    now = datetime(2026, 6, 30, 12, 0, 0)
    for i in range(23):
        session.add(
            ProcessedRecord(
                record_hash=bytes([i]) * 32, job_id="j", created_at=now - timedelta(hours=30)
            )
        )
    session.add(
        ProcessedRecord(record_hash=b"\xff" * 32, job_id="j", created_at=now - timedelta(hours=1))
    )
    session.commit()

    assert purge_expired_content(session, retention_hours=24, now=now, chunk_size=5) == 23
    assert [r.record_hash for r in session.query(ProcessedRecord)] == [b"\xff" * 32]


def _finished(session, eid, hours_ago, now, job_states=("completed",)):
    session.add(
        Execution(
            execution_id=eid,
            pipeline_name="p",
            state="failed",
            created_at=now - timedelta(days=30),
            completed_at=now - timedelta(hours=hours_ago),
        )
    )
    for i, state in enumerate(job_states):
        session.add(Job(job_id=f"{eid}-{i}", execution_id=eid, job_payload={}, state=state))


class TestFailedRunsAreKeptLonger:
    """FAILED_EXECUTION_RETENTION_HOURS: an execution with a failed job stays (its
    /retry-failed has jobs to requeue) after the ordinary window has passed."""

    NOW = datetime(2026, 12, 20, 12, 0, 0)

    def test_a_run_with_a_failed_job_outlives_the_others_until_its_own_window(self, session):
        _finished(session, "ok-old", 30, self.NOW)
        _finished(session, "failed-recent", 30, self.NOW, ("completed", "failed"))
        _finished(session, "failed-old", 200, self.NOW, ("failed",))
        session.commit()

        purged = purge_expired_executions(
            session, retention_hours=24, now=self.NOW, failed_retention_hours=168
        )

        assert purged == Purged(executions=2, with_failed_jobs=1, pipeline_starts=0)
        assert {e.execution_id for e in session.query(Execution)} == {"failed-recent"}
        assert {j.job_id for j in session.query(Job)} == {"failed-recent-0", "failed-recent-1"}

    def test_its_window_is_never_shorter_than_the_ordinary_one(self, session):
        _finished(session, "failed", 30, self.NOW, ("failed",))
        session.commit()
        # Failed runs at 1 h, the others at 48 h: the failed one is kept 48 h too.
        assert purge_expired_executions(
            session, retention_hours=48, now=self.NOW, failed_retention_hours=1
        ) == Purged(0, 0, 0)

    def test_zero_keeps_failed_runs_forever_and_the_others_go(self, session):
        _finished(session, "ok", 30, self.NOW)
        _finished(session, "failed", 10_000, self.NOW, ("failed",))
        session.commit()
        purged = purge_expired_executions(
            session, retention_hours=24, now=self.NOW, failed_retention_hours=0
        )
        assert purged == Purged(1, 0, 0)
        assert [e.execution_id for e in session.query(Execution)] == ["failed"]

    def test_an_ordinary_window_of_zero_keeps_every_run_failed_or_not(self, session):
        _finished(session, "ok", 10_000, self.NOW)
        _finished(session, "failed", 10_000, self.NOW, ("failed",))
        session.commit()
        assert purge_expired_executions(
            session, retention_hours=0, now=self.NOW, failed_retention_hours=168
        ) == Purged(0, 0, 0)
        assert session.query(Execution).count() == 2


def test_the_start_requests_of_a_purged_run_go_with_it_unless_still_pending(session):
    """pipeline_starts rows were never deleted. A purged parent takes them. A run with a
    pending one waits until the poller settles it: purged with its parent, the row
    would outlive it, and no sweep would ever name that parent again."""
    now = datetime(2026, 12, 20, 12, 0, 0)
    _finished(session, "parent", 30, now)
    _finished(session, "waiting", 30, now)
    _finished(session, "kept", 1, now)
    for child, parent, status in [
        ("c-started", "parent", "started"),
        ("c-failed", "parent", "failed"),
        ("c-pending", "waiting", "pending"),
        ("c-other", "kept", "started"),
    ]:
        session.add(
            PipelineStart(
                execution_id=child,
                parent_execution_id=parent,
                parent_job_id=f"{parent}-0",
                pipeline_name="child",
                params={},
                status=status,
            )
        )
    session.commit()

    purged = purge_expired_executions(session, retention_hours=24, now=now)

    assert purged == Purged(
        executions=1, with_failed_jobs=0, pipeline_starts=2, waiting_for_children=1
    )
    assert {r.execution_id for r in session.query(PipelineStart)} == {"c-pending", "c-other"}
    assert {e.execution_id for e in session.query(Execution)} == {"waiting", "kept"}

    # Once the poller has started it, the next sweep takes the run and the row.
    session.query(PipelineStart).filter_by(execution_id="c-pending").update({"status": "started"})
    session.commit()
    purged = purge_expired_executions(session, retention_hours=24, now=now)
    assert purged == Purged(executions=1, with_failed_jobs=0, pipeline_starts=1)
    assert {r.execution_id for r in session.query(PipelineStart)} == {"c-other"}


def test_expired_runs_are_purged_in_chunks_until_none_is_left(session, monkeypatch):
    monkeypatch.setattr(content_dedup_scheduler, "EXECUTION_PURGE_BATCH_SIZE", 3)
    now = datetime(2026, 12, 20, 12, 0, 0)
    for i in range(7):
        _finished(session, f"old-{i}", 30, now)
    _finished(session, "new", 1, now)
    session.commit()

    assert purge_expired_executions(session, retention_hours=24, now=now) == Purged(7, 0, 0)
    assert [e.execution_id for e in session.query(Execution)] == ["new"]


def _hold_runs(session, now):
    """Four runs finished 30 h ago (window 24 h) and 100 h ago; "u…" not in ClickHouse."""
    for eid, hours in [("u30", 30), ("s30", 30), ("u100", 100), ("s100", 100)]:
        session.add(
            Execution(
                execution_id=eid,
                pipeline_name="p",
                state="completed",
                created_at=now - timedelta(hours=hours + 1),
                completed_at=now - timedelta(hours=hours),
            )
        )
    session.commit()


def test_with_analytics_an_unsynced_run_is_held_for_at_most_max_hold(session):
    now = datetime(2026, 12, 20, 12, 0, 0)
    _hold_runs(session, now)
    hold = AnalyticsHold(Execution.execution_id.like("u%"), max_hours=72)

    purged = purge_expired_executions(session, retention_hours=24, now=now, hold=hold)
    session.commit()

    # u30 waits (6 h into its hold); u100 was held 76 h > 72: deleted all the same
    assert {e.execution_id for e in session.query(Execution)} == {"u30"}
    assert (purged.executions, purged.waiting_for_analytics, purged.history_dropped) == (3, 1, 1)


def test_a_hold_of_zero_hours_keeps_nothing_and_counts_what_went_unsynced(session):
    now = datetime(2026, 12, 20, 12, 0, 0)
    _hold_runs(session, now)
    hold = AnalyticsHold(Execution.execution_id.like("u%"), max_hours=0)

    purged = purge_expired_executions(session, retention_hours=24, now=now, hold=hold)

    assert (purged.executions, purged.waiting_for_analytics, purged.history_dropped) == (4, 0, 2)


def test_the_hold_counts_from_the_failed_window_for_a_run_with_failed_jobs(session):
    now = datetime(2026, 12, 20, 12, 0, 0)
    session.add(
        Execution(
            execution_id="uf",
            pipeline_name="p",
            state="failed",
            created_at=now - timedelta(hours=200),
            completed_at=now - timedelta(hours=190),
        )
    )
    session.add(Job(job_id="jf", execution_id="uf", job_payload={}, state="failed"))
    session.commit()
    hold = AnalyticsHold(Execution.execution_id == "uf", max_hours=72)

    # 190 h: past the 168 h failed window, 22 h into the hold
    purged = purge_expired_executions(session, retention_hours=24, now=now, hold=hold)
    assert (purged.executions, purged.waiting_for_analytics) == (0, 1)
    later = purge_expired_executions(
        session, retention_hours=24, now=now + timedelta(hours=60), hold=hold
    )
    assert (later.executions, later.with_failed_jobs, later.history_dropped) == (1, 1, 1)


def test_purge_batches_jobs_even_for_one_large_execution(session, monkeypatch):
    monkeypatch.setattr(content_dedup_scheduler, "EXECUTION_PURGE_BATCH_SIZE", 1)
    monkeypatch.setattr(content_dedup_scheduler, "JOB_PURGE_BATCH_SIZE", 2)
    now = datetime(2026, 6, 30, 12, 0, 0)
    for execution_id in ("old", "also-old"):
        session.add(
            Execution(
                execution_id=execution_id,
                pipeline_name="p",
                state="completed",
                completed_at=now - timedelta(hours=30),
            )
        )
    for i in range(5):
        session.add(Job(job_id=f"j{i}", execution_id="old", job_payload={}, state="completed"))
    session.commit()

    batches = []

    @event.listens_for(session, "after_commit")
    def record_batch(_session):
        batches.append(None)

    assert purge_expired_executions(session, retention_hours=24, now=now).executions == 2
    assert len(batches) >= 4
    assert session.query(Job).count() == 0
    assert session.query(Execution).count() == 0


def test_a_failed_run_is_counted_as_one_though_its_failed_job_goes_first(session, monkeypatch):
    """Its jobs take several transactions, and after the first it has no failed job left."""
    monkeypatch.setattr(content_dedup_scheduler, "JOB_PURGE_BATCH_SIZE", 1)
    now = datetime(2026, 12, 20, 12, 0, 0)
    _finished(session, "failed-old", 200, now, ("failed", "completed", "completed"))
    session.commit()

    purged = purge_expired_executions(
        session, retention_hours=24, now=now, failed_retention_hours=168
    )

    assert purged == Purged(executions=1, with_failed_jobs=1, pipeline_starts=0)
    assert session.query(Job).count() == 0
