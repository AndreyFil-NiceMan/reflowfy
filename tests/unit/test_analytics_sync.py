"""The manager's history sync (``reflow_manager.analytics_sync``) on SQLite and a fake
ClickHouse: watermarks, late commits, a batch resent after a crash, the lease, failures
and what the rest of the manager asks it."""

import logging
import threading
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any, Callable, Iterator, List, Optional, cast

import pytest
from sqlalchemy import create_engine, select, update
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from analytics_support import FakeClickHouse, Server, settings
from reflowfy.reflow_manager import periodic
from reflowfy.analytics import schema
from reflowfy.analytics.one_shard import CONNECTIONS, CONNECTIONS_TO_CLEAR, Look
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.observability import metrics
from reflowfy.reflow_manager import analytics_sync
from reflowfy.reflow_manager.analytics_sync import (
    EXECUTIONS,
    JOBS,
    LEASE,
    STARTS,
    AnalyticsSync,
    SchemaNotReady,
)
from reflowfy.store.models import AnalyticsSyncState, Base, Execution, Job, PipelineStart

NOW = datetime(2026, 12, 20, 8, 0, 0)


@pytest.fixture
def factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)


@pytest.fixture
def db(factory: sessionmaker[Session]) -> Iterator[Session]:
    session = factory()
    yield session
    session.close()


@pytest.fixture
def clickhouse() -> FakeClickHouse:
    client = FakeClickHouse()
    schema.init(client, settings())
    return client


def make_sync(
    factory: Callable[[], Session],
    clickhouse: FakeClickHouse,
    owner: str = "m1",
    **overrides: Any,
) -> AnalyticsSync:
    return AnalyticsSync(
        settings(**overrides),
        client_factory=lambda _: clickhouse,
        session_factory=factory,
        owner=owner,
    )


def add_execution(
    db: Session, execution_id: str = "e1", state: str = "completed", seconds: int = 10, **kw: Any
) -> Execution:
    execution = Execution(
        execution_id=execution_id,
        pipeline_name="p",
        state=state,
        created_at=NOW,
        completed_at=NOW + timedelta(seconds=seconds) if state != "running" else None,
        total_jobs=1,
        triggered_by="api",
        runtime_params={"x": 1, "password": "s3"},
        **kw,
    )
    db.add(execution)
    db.commit()
    return execution


def add_job(
    db: Session,
    job_id: str,
    execution_id: str = "e1",
    state: str = "completed",
    seconds: Optional[float] = 1,
    **stats: Any,
) -> Job:
    job = Job(
        job_id=job_id,
        execution_id=execution_id,
        job_payload={"metadata": {}, "records": ["secret record"]},
        state=state,
        batch_number=1,
        created_at=NOW,
        completed_at=NOW + timedelta(seconds=seconds) if seconds is not None else None,
        error_message="postgresql://u:pw@h/db down" if state == "failed" else None,
        stats={
            "records_input": 2,
            "records_output": 2,
            "steps": [{"name": "s", "mode": "sync", "records_in": 2, "records_out": 2}],
            **stats,
        },
    )
    db.add(job)
    db.commit()
    return job


def mark(db: Session, stream: str) -> Any:
    return analytics_sync.watermarks(db)[stream]


class TestCopy:
    def test_one_tick_copies_every_stream_redacted(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j1")
        add_job(db, "j2", state="failed", seconds=2, error_type="KeyError")
        add_job(db, "j3", seconds=3, skip_reason="empty")
        add_job(db, "j4", state="running", seconds=None)
        db.add(
            PipelineStart(
                execution_id="c1",
                parent_execution_id="e1",
                parent_job_id="j1",
                pipeline_name="child",
                params={},
                records=[{"a": 1}, {"a": 2}],
                created_at=NOW,
                updated_at=NOW + timedelta(seconds=4),
            )
        )
        db.commit()
        before = {
            stream: metrics.analytics_rows_synced_total.labels(stream=stream)._value.get()
            for stream in (EXECUTIONS, JOBS, STARTS, "job_steps")
        }
        make_sync(factory, clickhouse).tick()

        assert clickhouse.ids("job_outcomes", "job_id") == ["j1", "j2", "j3"]
        assert len(clickhouse.rows["job_steps"]) == 3
        synced = {
            stream: metrics.analytics_rows_synced_total.labels(stream=stream)._value.get()
            for stream in (EXECUTIONS, JOBS, STARTS, "job_steps")
        }
        assert synced == {
            name: before[name] + rows
            for name, rows in ((EXECUTIONS, 1), (JOBS, 3), (STARTS, 1), ("job_steps", 3))
        }
        outcomes = {r["job_id"]: r for r in clickhouse.rows["job_outcomes"]}
        assert outcomes["j3"]["outcome"] == "skipped"
        assert outcomes["j2"]["error_message"] == "postgresql://u:***@h/db down"
        [execution] = clickhouse.rows["executions"]
        assert (execution["jobs_completed"], execution["jobs_failed"]) == (1, 1)
        assert execution["jobs_skipped"] == 1
        assert '"password": "***"' in execution["params_redacted"]
        [start] = clickhouse.rows["pipeline_starts"]
        assert (start["records"], start["status"]) == (2, "pending")
        assert "secret record" not in repr(clickhouse.rows)
        assert mark(db, JOBS) == (NOW + timedelta(seconds=3), "j3")
        assert mark(db, EXECUTIONS) == (NOW + timedelta(seconds=10), "e1")
        assert mark(db, STARTS) == (NOW + timedelta(seconds=4), "c1")
        # The key table goes last, each table with a token of its own
        assert clickhouse.tokens.index(
            next(t for t in clickhouse.tokens if t.endswith(":job_steps"))
        ) < clickhouse.tokens.index(
            next(t for t in clickhouse.tokens if t.endswith(":job_outcomes"))
        )

    def test_an_open_execution_waits_for_its_end(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db, state="running")
        make_sync(factory, clickhouse).tick()
        assert "executions" not in clickhouse.rows and mark(db, EXECUTIONS) is None

    def test_a_second_tick_sends_nothing_new(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j1")
        sync = make_sync(factory, clickhouse)
        sync.tick()
        sent = len(clickhouse.tokens)
        sync.tick()
        assert len(clickhouse.tokens) == sent
        assert metrics.analytics_sync_lag_seconds.labels(stream=JOBS)._value.get() == 0

    def test_a_backlog_drains_in_full_batches_in_one_tick(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        for i in range(5):
            add_job(db, f"j{i}", seconds=i)
        make_sync(factory, clickhouse, sync_batch=2).tick()
        assert clickhouse.ids("job_outcomes", "job_id") == [f"j{i}" for i in range(5)]
        assert len([t for t in clickhouse.tokens if t.endswith(":job_outcomes")]) == 3

    def test_logs_what_it_copied(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        add_execution(db)
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        make_sync(factory, clickhouse).tick()
        synced = [r for r in caplog.records if getattr(r, "event", "") == "analytics_synced"]
        assert [(r.stream, r.rows) for r in synced] == [(EXECUTIONS, 1)]


class TestValuesThatDoNotFit:
    def test_they_are_changed_and_counted_and_the_copy_goes_on(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        add_execution(db)
        step = {"name": "s", "mode": "per_record", "concurrency": 100_000}
        add_job(db, "j1", steps=[step], skip_reason="Bob\ud83d")
        caplog.set_level(logging.WARNING, logger=analytics_sync.__name__)
        make_sync(factory, clickhouse).tick()
        assert clickhouse.rows["job_steps"][0]["concurrency"] == 65_535
        assert clickhouse.rows["job_outcomes"][0]["skip_reason"] == "Bob?"
        assert clickhouse.rows["executions"][0]["jobs_skipped"] == 1
        logged = [
            (r.table, r.columns, r.values_changed)
            for r in caplog.records
            if getattr(r, "event", "") == "analytics_values_changed"
        ]
        assert logged == [
            ("job_steps", "concurrency x1", 1),
            ("job_outcomes", "skip_reason x1", 1),
        ]
        assert "Bob" not in caplog.text

    def test_a_job_counts_as_skipped_by_its_own_reason_only(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j1", skip_reason=None)
        add_job(db, "j2", skip_reason="")
        add_job(db, "j3", record_skip_reasons={'"skip_reason": "x"': 1, "skip_reason": 2})
        add_job(db, "j4", skip_reason="empty")
        add_job(db, "j5").stats = None
        db.commit()
        make_sync(factory, clickhouse).tick()
        [run] = clickhouse.rows["executions"]
        assert (run["jobs_completed"], run["jobs_skipped"]) == (4, 1)
        assert [r["outcome"] for r in clickhouse.rows["job_outcomes"]].count("skipped") == 1


class TestARunThatEndedBeforeItsJobs:
    def test_its_row_is_sent_again_with_the_jobs_that_finished_after_it(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        """Cancelled with jobs in hand: they finish after the run's row was copied."""
        run = add_execution(db, state="cancelled", seconds=10)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        add_job(db, "j1", seconds=60)
        add_job(db, "j2", seconds=61)
        run.records_out = 4
        db.commit()
        before = metrics.analytics_rows_synced_total.labels(stream=EXECUTIONS)._value.get()
        sync.tick()
        first, last = clickhouse.rows["executions"]  # the two jobs send it once
        assert (first["jobs_completed"], last["jobs_completed"]) == (0, 2)
        assert last["records_out"] == 4
        # The same key: the table keeps the newest
        assert first["completed_at"] == last["completed_at"]
        assert mark(db, EXECUTIONS) == (NOW + timedelta(seconds=10), "e1")
        after = metrics.analytics_rows_synced_total.labels(stream=EXECUTIONS)._value.get()
        assert after == before + 1
        sync.tick()
        assert len(clickhouse.rows["executions"]) == 2

    def test_a_run_whose_jobs_ended_long_before_it_is_sent_once(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_job(db, "j1", seconds=1)
        add_execution(db, state="failed", seconds=100)
        make_sync(factory, clickhouse).tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]


class TestLateRows:
    def test_many_late_rows_go_in_batches_in_one_tick(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        """A cancel stamps every waiting job at once and commits them behind the
        watermark: 150 000 rows went in one insert."""
        add_execution(db)
        add_job(db, "last", seconds=20)
        sync = make_sync(factory, clickhouse, sync_batch=2)
        sync.tick()
        sent = len(clickhouse.tokens)
        for i in range(4):
            add_job(db, f"late{i}", seconds=5)
        add_job(db, "new", seconds=21)
        sync.tick()
        jobs = [t for t in clickhouse.tokens[sent:] if t.endswith(":job_outcomes")]
        assert len(jobs) == 3
        assert clickhouse.ids("job_outcomes", "job_id") == sorted(
            ["last", "new", *(f"late{i}" for i in range(4))]
        )
        assert mark(db, JOBS) == (NOW + timedelta(seconds=21), "new")

    def test_late_rows_clickhouse_does_not_show_do_not_keep_the_tick(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        add_execution(db)
        add_job(db, "last", seconds=20)
        sync = make_sync(factory, clickhouse, sync_batch=1)
        sync.tick()
        sent = len(clickhouse.tokens)
        for i in range(3):
            add_job(db, f"late{i}", seconds=5)
        monkeypatch.setattr(sync, "_present", lambda *_: set())
        sync.tick()
        jobs = [t for t in clickhouse.tokens[sent:] if t.endswith(":job_outcomes")]
        assert len(jobs) == 4  # each of the overlap once ("last" too), then the tick ends

    def test_a_row_committed_behind_the_watermark_is_sent_once(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j2", seconds=5)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        # A transaction that committed after j2 was copied, stamped before it
        add_job(db, "j1", seconds=4)
        sync.tick()
        assert clickhouse.ids("job_outcomes", "job_id") == ["j1", "j2"]
        assert mark(db, JOBS) == (NOW + timedelta(seconds=5), "j2")
        sync.tick()
        assert clickhouse.ids("job_outcomes", "job_id") == ["j1", "j2"]

    def test_a_hook_that_fails_after_the_copy_sends_its_run_again(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        run = add_execution(db)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        run.hook_error = "on_execution_complete raised RuntimeError"
        run.hooks_finished_at = NOW + timedelta(seconds=14)
        db.commit()
        other = add_execution(db, "e2", seconds=12)  # ended while the hook ran
        assert other.hooks_finished_at is None
        for _ in range(3):
            sync.tick()

        rows = [r for r in clickhouse.rows["executions"] if r["execution_id"] == "e1"]
        assert [r["hook_error"] for r in rows] == ["", run.hook_error]
        assert clickhouse.ids("executions", "execution_id") == ["e1", "e1", "e2"]
        assert mark(db, EXECUTIONS) == (NOW + timedelta(seconds=14), "e1")
        assert not db.query(Execution).filter(analytics_sync.unsynced_execution(db)).count()

    def test_the_rows_already_copied_are_not_read_again(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        """Every round looks at the whole overlap: by its keys, not by loading (redacting,
        building) each row only to drop it, which took a third of a busy manager's CPU."""
        add_execution(db)
        for i in range(5):
            add_job(db, f"j{i}", seconds=i)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        built: List[str] = []
        real = analytics_sync.facts.job_outcome_row

        def counting(job: Any, *args: Any) -> Any:
            built.append(job["job_id"])
            return real(job, *args)

        monkeypatch.setattr(analytics_sync.facts, "job_outcome_row", counting)
        sync.tick()
        assert built == []
        add_job(db, "late", seconds=1)
        sync.tick()
        assert built == ["late"]

    def test_without_an_overlap_late_rows_are_not_looked_for(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j2", seconds=5)
        sync = make_sync(factory, clickhouse, sync_overlap_seconds=0)
        sync.tick()
        add_job(db, "j1", seconds=4)
        sync.tick()
        assert clickhouse.ids("job_outcomes", "job_id") == ["j2"]

    def test_a_row_older_than_the_overlap_is_left(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j2", seconds=100)
        sync = make_sync(factory, clickhouse, sync_overlap_seconds=30)
        sync.tick()
        add_job(db, "j1", seconds=5)
        sync.tick()
        assert clickhouse.ids("job_outcomes", "job_id") == ["j2"]


class TestResend:
    def test_a_batch_left_unconfirmed_is_resent_with_its_token(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        add_execution(db)
        add_job(db, "j1")
        clickhouse.fail_after_insert = TimeoutError("read timed out")
        sync = make_sync(factory, clickhouse)
        sync.tick()  # stored, but the answer was lost
        state = db.execute(
            select(AnalyticsSyncState).where(AnalyticsSyncState.stream == EXECUTIONS)
        ).scalar_one()
        db.refresh(state)
        assert state.pending_ids == ["e1"] and mark(db, EXECUTIONS) is None
        token = state.pending_token
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        sync.tick()
        assert clickhouse.tokens.count(f"{token}:executions") == 2
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        assert clickhouse.ids("job_outcomes", "job_id") == ["j1"]
        db.refresh(state)
        assert state.pending_ids is None and mark(db, EXECUTIONS) is not None
        assert any(getattr(r, "event", "") == "analytics_batch_resent" for r in caplog.records)

    def test_the_same_batch_makes_the_same_token(
        self, factory: Any, clickhouse: FakeClickHouse
    ) -> None:
        tokens: List[str] = []
        for _ in range(2):
            client = FakeClickHouse()
            schema.init(client, settings())
            session_factory = sessionmaker(
                bind=create_engine(
                    "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
                )
            )
            Base.metadata.create_all(session_factory.kw["bind"])
            with session_factory() as session:
                add_execution(session)
            make_sync(session_factory, client).tick()
            tokens.append(client.tokens[0])
        assert tokens[0] == tokens[1] and tokens[0].startswith("executions:")


class TestLease:
    def test_one_manager_copies_the_other_stands_by(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        add_execution(db)
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        first, second = make_sync(factory, clickhouse), make_sync(factory, clickhouse, "m2")
        first.tick()
        sent = len(clickhouse.tokens)
        add_execution(db, "e2", seconds=20)
        second.tick()
        assert len(clickhouse.tokens) == sent
        leases = [
            r.holding for r in caplog.records if getattr(r, "event", "") == "analytics_sync_lease"
        ]
        assert leases == [True, False]

    def test_a_stale_lease_is_taken_over(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        make_sync(factory, clickhouse).tick()
        db.execute(
            update(AnalyticsSyncState)
            .where(AnalyticsSyncState.stream == LEASE)
            .values(heartbeat_at=NOW - timedelta(days=1))
        )
        db.commit()
        add_execution(db)
        make_sync(factory, clickhouse, "m2").tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]

    def test_a_lease_lost_mid_drain_stops_the_drain(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        add_execution(db)
        for i in range(5):
            add_job(db, f"j{i}", seconds=i)
        sync = make_sync(factory, clickhouse, sync_batch=2)
        sync_once = sync._sync_once

        def then_taken_over(session: Session, stream: Any) -> bool:
            more = sync_once(session, stream)
            if stream is sync._streams[JOBS]:  # another manager took the stale lease
                session.execute(
                    update(AnalyticsSyncState)
                    .where(AnalyticsSyncState.stream == LEASE)
                    .values(owner="m2", heartbeat_at=analytics_sync.utc_now())
                )
                session.commit()
            return more

        monkeypatch.setattr(sync, "_sync_once", then_taken_over)
        sync.tick()
        assert clickhouse.ids("job_outcomes", "job_id") == ["j0", "j1"]  # one batch, no more
        # The new holder reports the lag; this manager's gauge says nothing.
        assert metrics.analytics_sync_lag_seconds.collect()[0].samples == []

    def _take_over(self, factory: Any) -> None:
        with factory() as session:
            session.execute(
                update(AnalyticsSyncState)
                .where(AnalyticsSyncState.stream == LEASE)
                .values(owner="m2", heartbeat_at=analytics_sync.utc_now())
            )
            session.commit()

    def test_a_manager_that_lost_the_lease_sends_nothing_of_the_next_stream(
        self,
        factory: Any,
        db: Session,
        clickhouse: FakeClickHouse,
        monkeypatch: Any,
        caplog: Any,
    ) -> None:
        add_execution(db)
        add_job(db, "j1")
        insert = clickhouse.insert

        def slow(table: str, *args: Any) -> None:
            insert(table, *args)
            self._take_over(factory)  # the insert outlasted the lease

        monkeypatch.setattr(clickhouse, "insert", slow)
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        make_sync(factory, clickhouse).tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        assert "job_outcomes" not in clickhouse.rows  # m2's to copy
        leases = [
            r.holding for r in caplog.records if getattr(r, "event", "") == "analytics_sync_lease"
        ]
        assert leases == [True, False]
        assert not [r for r in caplog.records if getattr(r, "event", "") == "analytics_sync_failed"]

    def test_a_batch_the_next_holder_confirmed_does_not_clear_its_own(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        add_execution(db)
        insert = clickhouse.insert

        def slow(table: str, *args: Any) -> None:
            insert(table, *args)
            self._take_over(factory)
            with factory() as session:  # m2 resent this batch and is sending the next
                session.execute(
                    update(AnalyticsSyncState)
                    .where(AnalyticsSyncState.stream == EXECUTIONS)
                    .values(pending_ids=["e2"], pending_to_ts=NOW, pending_token="m2s")
                )
                session.commit()

        monkeypatch.setattr(clickhouse, "insert", slow)
        make_sync(factory, clickhouse).tick()
        state = db.execute(
            select(AnalyticsSyncState).where(AnalyticsSyncState.stream == EXECUTIONS)
        ).scalar_one()
        assert (state.pending_token, state.pending_ids, state.watermark_ts) == ("m2s", ["e2"], None)

    def test_a_lease_left_on_this_host_is_freed_at_the_first_tick(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        # The process a container restart killed held it (same hostname, fresh heartbeat).
        make_sync(factory, clickhouse, "pod-1:old").tick()
        add_execution(db)
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        make_sync(factory, clickhouse, "pod-1:new").tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        assert any(getattr(r, "event", "") == "analytics_lease_freed" for r in caplog.records)

    def test_a_lease_of_another_host_is_left_and_freed_only_once(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        make_sync(factory, clickhouse, "pod-2:live").tick()
        add_execution(db)
        mine = make_sync(factory, clickhouse, "pod-1:new")
        mine.tick()
        assert "executions" not in clickhouse.rows  # pod-2 holds it: standing by
        db.execute(
            update(AnalyticsSyncState)
            .where(AnalyticsSyncState.stream == LEASE)
            .values(owner="pod-1:later")  # another live process here, after startup
        )
        db.commit()
        mine.tick()
        assert "executions" not in clickhouse.rows

    def test_a_released_lease_is_free_at_once(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        first = make_sync(factory, clickhouse)
        first.tick()
        first.release()
        add_execution(db)
        make_sync(factory, clickhouse, "m2").tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]

    def test_state_rows_are_made_once(self, db: Session) -> None:
        analytics_sync.ensure_state_rows(db)
        analytics_sync.ensure_state_rows(db)
        streams = db.execute(select(AnalyticsSyncState.stream)).scalars().all()
        assert sorted(streams) == sorted([LEASE, EXECUTIONS, JOBS, STARTS])


class TestFailures:
    def test_a_failed_insert_backs_off_and_logs_once_a_minute(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        add_execution(db)
        clickhouse.fail_inserts = ConnectionError("refused: row value 42")
        sync = make_sync(factory, clickhouse)
        errors = metrics.analytics_sync_errors_total.labels(stream=EXECUTIONS)
        before = errors._value.get()
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        assert sync.interval_seconds == 10
        sync.tick()
        sync.tick()
        assert sync.interval_seconds == 10.0  # second failure: 5 * 2
        for _ in range(6):
            sync.tick()
        assert sync.interval_seconds == 60.0
        assert errors._value.get() - before == 8
        failed = [r for r in caplog.records if getattr(r, "event", "") == "analytics_sync_failed"]
        assert len(failed) == 1 and "row value" not in failed[0].getMessage()
        assert failed[0].error_type == "ConnectionError"
        assert clickhouse.closed >= 1
        clickhouse.fail_inserts = None
        sync.tick()
        assert sync.interval_seconds == 10 and clickhouse.ids("executions", "execution_id") == [
            "e1"
        ]

    def test_the_last_failure_is_kept_for_the_status_and_cleared_by_a_good_tick(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        clickhouse.fail_inserts = ConnectionError("refused: row value SECRETVALUE")
        sync = make_sync(factory, clickhouse)
        sync.tick()
        status = analytics_sync.sync_status(db, sync.settings)
        assert (status["last_error_type"], status["last_error_stream"]) == (
            "ConnectionError",
            EXECUTIONS,
        )
        assert status["last_error_at"] is not None and status["sync_owner"] == "m1"
        assert "SECRETVALUE" not in str(status)
        clickhouse.fail_inserts = None
        sync.tick()
        db.expire_all()
        status = analytics_sync.sync_status(db, sync.settings)
        assert (status["last_error_type"], status["last_error_at"]) == (None, None)
        executions = status["streams"][0]
        assert executions["stream"] == EXECUTIONS and executions["lag_seconds"] == 0
        assert executions["synced_until"] == "2026-12-20T08:00:10+00:00"
        assert executions["last_copied_at"] is not None and executions["pending_rows"] == 0

    def test_a_manager_that_lost_the_lease_does_not_clear_the_holders_failure(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        clickhouse.fail_inserts = ConnectionError("refused")
        holder = make_sync(factory, clickhouse, owner="m2")
        holder.tick()
        assert analytics_sync.sync_status(db, holder.settings)["sync_owner"] == "m2"
        make_sync(factory, clickhouse, owner="m1")._clear_error(db)
        db.expire_all()
        assert analytics_sync.sync_status(db, holder.settings)["last_error_type"] == (
            "ConnectionError"
        )

    def test_a_failure_postgres_cannot_keep_is_logged_not_raised(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        sync = make_sync(factory, clickhouse)

        class Broken:
            def execute(self, *args: Any, **kwargs: Any) -> Any:
                raise ConnectionError("postgres gone")

            def rollback(self) -> None:
                pass

        caplog.set_level(logging.DEBUG, logger=analytics_sync.__name__)
        sync._record_error(cast(Session, Broken()), EXECUTIONS, RuntimeError("x"))
        (record,) = [
            r for r in caplog.records if getattr(r, "event", "") == "analytics_error_not_recorded"
        ]
        assert record.error_type == "ConnectionError"

    def test_the_status_counts_the_batch_being_sent_and_each_streams_lag(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j1")
        analytics_sync.ensure_state_rows(db)
        db.execute(
            update(AnalyticsSyncState)
            .where(AnalyticsSyncState.stream == JOBS)
            .values(pending_ids=["j1", "j2"])
        )
        db.commit()
        status = analytics_sync.sync_status(db, settings(retention_days=7, max_range_days=2))
        by_stream = {s["stream"]: s for s in status["streams"]}
        assert by_stream[JOBS]["pending_rows"] == 2 and by_stream[JOBS]["lag_seconds"] > 0
        assert by_stream[STARTS]["lag_seconds"] == 0 and by_stream[STARTS]["synced_until"] is None
        assert (status["retention_days"], status["max_range_days"]) == (7, 2)
        assert (status["sync_owner"], status["last_error_type"]) == (None, None)

    def test_a_schema_not_ready_is_named_and_nothing_sent(
        self, factory: Any, db: Session, caplog: Any
    ) -> None:
        add_execution(db)
        empty = FakeClickHouse()
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        sync = make_sync(factory, empty)
        sync.tick()
        assert empty.tokens == []
        [failed] = [r for r in caplog.records if getattr(r, "event", "") == "analytics_sync_failed"]
        assert failed.stream == analytics_sync.SCHEMA
        assert "reflowfy analytics init" in failed.getMessage()
        assert "executions" in failed.getMessage()
        schema.init(empty, settings())
        sync.tick()
        assert empty.ids("executions", "execution_id") == ["e1"]

    def test_a_failure_in_the_first_minute_of_a_machine_is_logged_once(
        self, factory: Any, monkeypatch: Any, caplog: Any
    ) -> None:
        now = [3.0]  # seconds since boot
        monkeypatch.setattr(analytics_sync.time, "monotonic", lambda: now[0])
        caplog.set_level(logging.WARNING, logger=analytics_sync.__name__)
        sync = make_sync(factory, FakeClickHouse())
        for now[0], logged in ((3.0, 1), (50.0, 1), (64.0, 2)):
            sync.tick()
            events = [getattr(r, "event", "") for r in caplog.records]
            assert events.count("analytics_sync_failed") == logged

    def test_a_failed_stream_has_the_schema_checked_again(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        sync = make_sync(factory, clickhouse)
        checks: List[int] = []
        check = sync._check_schema
        monkeypatch.setattr(sync, "_check_schema", lambda: (checks.append(1), check())[1])
        sync.tick()
        sync.tick()
        assert len(checks) == 1  # once while it works
        add_execution(db)
        clickhouse.fail_inserts = OSError("table gone")
        sync.tick()
        clickhouse.fail_inserts = None
        del clickhouse.tables["executions"]  # the table was dropped: named, not retried
        with pytest.raises(SchemaNotReady, match="executions"):
            check()
        sync.tick()
        assert len(checks) == 2
        assert clickhouse.ids("executions", "execution_id") == []

    def test_the_lag_keeps_growing_while_nothing_is_copied(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        monkeypatch.setattr(analytics_sync, "database_now", lambda _: NOW + timedelta(hours=1))

        def lag(stream: str) -> float:
            return metrics.analytics_sync_lag_seconds.labels(stream=stream)._value.get()

        add_execution(db)
        add_job(db, "j1")
        sync = make_sync(factory, clickhouse)
        sync.tick()
        assert (lag(EXECUTIONS), lag(JOBS), lag(STARTS)) == (0, 0, 0)

        add_execution(db, "e2", seconds=20)
        add_job(db, "j2", execution_id="e2", seconds=30)
        clickhouse.fail_inserts = ConnectionError("down")
        sync.tick()
        # The failing stream and the one the tick never reached both say how far behind.
        assert (lag(EXECUTIONS), lag(JOBS), lag(STARTS)) == (3580, 3570, 0)

        clickhouse.fail_inserts = None
        del clickhouse.tables["job_outcomes"]  # the schema check now stops every tick
        sync.tick()
        assert (lag(EXECUTIONS), lag(JOBS)) == (3580, 3570)
        monkeypatch.setattr(analytics_sync, "database_now", lambda _: NOW + timedelta(hours=2))
        sync.tick()
        assert (lag(EXECUTIONS), lag(JOBS)) == (7180, 7170)

    def test_a_manager_standing_by_reports_no_lag(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        metrics.analytics_sync_lag_seconds.labels(stream=JOBS).set(99)  # from when it copied
        make_sync(factory, clickhouse, "m2").tick()  # takes the lease
        make_sync(factory, clickhouse).tick()  # stands by
        assert metrics.analytics_sync_lag_seconds.collect()[0].samples == []

    def test_a_table_without_its_dedup_window_stops_the_sync(
        self, factory: Any, clickhouse: FakeClickHouse
    ) -> None:
        clickhouse.versions.discard(2)
        with pytest.raises(SchemaNotReady, match="version 2 not applied.*analytics init"):
            make_sync(factory, clickhouse)._check_schema()
        clickhouse.versions.add(2)
        engine, full = clickhouse.tables["job_steps"]
        clickhouse.tables["job_steps"] = (engine, full.replace("non_replicated", "x"))
        with pytest.raises(SchemaNotReady, match="job_steps \\(no dedup window\\)"):
            make_sync(factory, clickhouse)._check_schema()

    def test_a_client_that_cannot_connect_is_retried(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        attempts: List[int] = []

        def connect(_: AnalyticsSettings) -> FakeClickHouse:
            attempts.append(1)
            if len(attempts) == 1:
                raise OSError("no route")
            return clickhouse

        sync = AnalyticsSync(settings(), client_factory=connect, session_factory=factory, owner="m")
        sync.tick()
        sync.tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]


class TestASplitAddress:
    def test_nothing_is_copied_and_the_log_and_the_status_say_why(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        add_execution(db)
        clickhouse.servers = [Server("a"), Server("b")]
        sync = make_sync(factory, clickhouse)
        errors = metrics.analytics_sync_errors_total.labels(stream="split")
        before = errors._value.get()
        caplog.set_level(logging.WARNING, logger=analytics_sync.__name__)
        sync.tick()
        assert clickhouse.ids("executions", "execution_id") == []
        assert mark(db, EXECUTIONS) is None  # Postgres keeps the run: the purge waits for it
        [line] = [r for r in caplog.records if getattr(r, "event", "") == "analytics_sync_failed"]
        assert "do not hold the same rows (host-a, host-b)" in line.getMessage()
        assert line.error_type == "HistorySplit"
        status = analytics_sync.sync_status(db, sync.settings)
        assert (status["last_error_type"], status["last_error_stream"]) == ("HistorySplit", "split")
        assert errors._value.get() - before == 1

        clickhouse.servers = [Server("a")]  # the address was mended
        sync.tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        assert analytics_sync.sync_status(db, sync.settings)["last_error_type"] is None

    def test_a_split_that_comes_later_is_found_while_it_copies(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        now = [1000.0]
        monkeypatch.setattr(analytics_sync.time, "monotonic", lambda: now[0])
        add_execution(db)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        looked = clickhouse.connections
        clickhouse.servers = [Server("a"), Server("b")]
        now[0] += analytics_sync.SPLIT_LOOK_SECONDS - 1
        add_execution(db, "e2", seconds=20)
        sync.tick()
        assert clickhouse.connections == looked  # not for every batch
        now[0] += 1
        sync.tick()
        assert clickhouse.connections == looked  # nor with nothing to send: it may sleep
        add_execution(db, "e3", seconds=30)
        sync.tick()
        assert clickhouse.connections > looked
        assert clickhouse.ids("executions", "execution_id") == ["e1", "e2"]
        status = analytics_sync.sync_status(db, sync.settings)
        assert status["last_error_type"] == "HistorySplit"
        assert status["last_error_stream"] == "split"
        assert analytics_sync.address_split(db)

    def test_a_known_split_is_over_only_when_a_longer_look_finds_none(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        asked: List[int] = []
        answers = [Look(2, ["a", "b"]), Look(0, [], "TimeoutError"), Look(64, [])]

        def look(_client: Any, _settings: Any, connections: int) -> Look:
            asked.append(connections)
            return answers[len(asked) - 1]

        monkeypatch.setattr(analytics_sync.one_shard, "look", look)
        add_execution(db)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        sync.tick()  # it could not look: still split
        assert clickhouse.ids("executions", "execution_id") == []
        sync.tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        assert asked == [CONNECTIONS, CONNECTIONS_TO_CLEAR, CONNECTIONS_TO_CLEAR]

    def test_only_half_an_hour_of_looks_that_cannot_finish_ends_a_refusal(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any, caplog: Any
    ) -> None:
        now = [1000.0]
        monkeypatch.setattr(analytics_sync.time, "monotonic", lambda: now[0])
        answers = [Look(2, ["a", "b"])]
        monkeypatch.setattr(
            analytics_sync.one_shard,
            "look",
            lambda *_: answers.pop() if answers else Look(0, [], "DatabaseError"),
        )
        caplog.set_level(logging.WARNING, logger=analytics_sync.__name__)
        add_execution(db)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        now[0] += 7200  # the split was seen long ago: what counts is how long looks have failed
        for _ in range(50):  # each run that ends wakes the sync, past its back-off
            sync.tick()
        assert clickhouse.ids("executions", "execution_id") == []
        said = caplog.records[-1].getMessage()
        assert "(a, b)" in said and "look since could not finish (DatabaseError)" in said

        now[0] += analytics_sync.UNFINISHED_LOOK_SECONDS - 1
        sync.client_factory = lambda _: (_ for _ in ()).throw(OSError("down"))
        sync.tick()  # an outage is no look: the half hour starts again after it
        sync.client_factory = lambda _: clickhouse
        now[0] += 1
        sync.tick()
        now[0] += analytics_sync.UNFINISHED_LOOK_SECONDS - 1
        sync.tick()
        assert clickhouse.ids("executions", "execution_id") == []
        now[0] += 1
        sync.tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        last = caplog.records[-1]
        assert last.event == "analytics_split_unchecked" and "copying again" in last.getMessage()

    def test_a_look_that_could_not_finish_stops_nothing(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any, caplog: Any
    ) -> None:
        monkeypatch.setattr(
            analytics_sync.one_shard, "look", lambda *_: Look(0, [], "DatabaseError")
        )
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        add_execution(db)
        make_sync(factory, clickhouse).tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]
        [line] = [
            r for r in caplog.records if getattr(r, "event", "") == "analytics_split_unchecked"
        ]
        assert line.error_type == "DatabaseError"


class TestTheRestOfTheManager:
    def test_unsynced_execution_follows_every_stream(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        def unsynced() -> List[str]:
            return list(
                db.execute(
                    select(Execution.execution_id).where(analytics_sync.unsynced_execution(db))
                ).scalars()
            )

        add_execution(db)
        add_job(db, "j1")
        assert unsynced() == ["e1"]
        sync = make_sync(factory, clickhouse)
        sync.tick()
        assert unsynced() == []
        db.add(
            PipelineStart(
                execution_id="c1",
                parent_execution_id="e1",
                parent_job_id="j1",
                pipeline_name="child",
                params={},
                created_at=NOW,
                updated_at=NOW + timedelta(seconds=50),
            )
        )
        db.commit()
        assert unsynced() == ["e1"]
        sync.tick()
        add_job(db, "j9", seconds=60)
        assert unsynced() == ["e1"]

    def test_failed_jobs_waiting(
        self,
        factory: Any,
        db: Session,
        clickhouse: FakeClickHouse,
        monkeypatch: Any,
        caplog: Any,
    ) -> None:
        add_execution(db)
        add_job(db, "j1", state="failed")
        cfg = settings()
        assert analytics_sync.unsynced_failed_jobs(db, "e1", clickhouse, cfg) == 1
        sync = make_sync(factory, clickhouse)
        sync.tick()
        assert analytics_sync.unsynced_failed_jobs(db, "e1", clickhouse, cfg) == 0
        # Within the overlap: ClickHouse is asked; unreachable counts it
        assert analytics_sync.unsynced_failed_jobs(db, "e1", None, cfg) == 1
        # Connected, but the query fails (a timeout, a dropped table): it cannot tell
        # either, so it counts the job rather than raising (a 500, even with force)
        clickhouse.fail_queries = TimeoutError("timed out")
        with caplog.at_level(logging.WARNING, logger=analytics_sync.__name__):
            assert analytics_sync.unsynced_failed_jobs(db, "e1", clickhouse, cfg) == 1
        [logged] = [r for r in caplog.records if getattr(r, "event", "") == "analytics_unreachable"]
        assert logged.error_type == "TimeoutError"
        clickhouse.fail_queries = None
        add_job(db, "j2", state="failed", seconds=5)
        assert analytics_sync.unsynced_failed_jobs(db, "e1", clickhouse, cfg) == 1

        assert analytics_sync.failed_jobs_waiting(db, "e1") == 0  # analytics off
        monkeypatch.setitem(periodic._running, AnalyticsSync, sync)
        # The sync's thread is not running here: nothing catches up, the job waits
        assert analytics_sync.failed_jobs_waiting(db, "e1") == 1
        assert analytics_sync.failed_jobs_waiting(db, "e1", error_contains="nothing") == 0
        assert analytics_sync.failed_jobs_waiting(db, "e1", error_type="nothing") == 0
        sync.tick()
        assert analytics_sync.failed_jobs_waiting(db, "e1") == 0

        def unreachable(_: AnalyticsSettings) -> FakeClickHouse:
            raise OSError("down")

        add_job(db, "j3", state="failed", seconds=6)
        sync.client_factory = unreachable
        # j3 is past the watermark; j1 and j2 are within the overlap, where only
        # ClickHouse could tell: each counts
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger=analytics_sync.__name__):
            assert analytics_sync.failed_jobs_waiting(db, "e1") == 3
        [down] = [r for r in caplog.records if getattr(r, "event", "") == "analytics_unreachable"]
        assert down.error_type == "OSError"

    def test_the_retry_check_answers_within_the_apis_timeout(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        from reflowfy.analytics.client import connection_kwargs
        from reflowfy.contracts.requests import SHORT_FORWARD_TIMEOUT_SECONDS

        assert analytics_sync.RETRY_CHECK_SECONDS < SHORT_FORWARD_TIMEOUT_SECONDS
        add_execution(db)
        add_job(db, "j1", state="failed")
        sync = make_sync(factory, clickhouse)  # a lease of 60 s: requests of up to 30
        built: List[AnalyticsSettings] = []
        sync.client_factory = lambda cfg: (built.append(cfg), clickhouse)[1]
        waits: List[float] = []

        def catch_up(timeout: float) -> bool:
            waits.append(timeout)
            return False  # a sync with a backlog: no tick finished in time

        monkeypatch.setattr(sync, "catch_up", catch_up)
        monkeypatch.setitem(periodic._running, AnalyticsSync, sync)
        assert analytics_sync.failed_jobs_waiting(db, "e1") == 1  # a 409, in time
        [cfg] = built
        kwargs = connection_kwargs(replace(cfg, url="http://ch:8123"))
        assert kwargs["send_receive_timeout"] == analytics_sync.RETRY_REQUEST_SECONDS
        assert kwargs["connect_timeout"] == analytics_sync.RETRY_REQUEST_SECONDS
        [wait] = waits
        budget = analytics_sync.RETRY_CHECK_SECONDS - analytics_sync.RETRY_REQUEST_SECONDS
        assert 0 < wait <= budget

        # The first check used the budget up: no catch-up, the job still waits
        monkeypatch.setattr(analytics_sync, "RETRY_CHECK_SECONDS", 1.0)
        assert analytics_sync.failed_jobs_waiting(db, "e1") == 1
        assert len(waits) == 1

    def test_a_retry_has_the_running_sync_copy_its_jobs_first(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        add_execution(db)
        add_job(db, "j1", state="failed")
        sync = make_sync(factory, clickhouse)
        monkeypatch.setitem(periodic._running, AnalyticsSync, sync)
        monkeypatch.setattr(type(sync), "interval_seconds", property(lambda self: 3600.0))
        sync.start()
        try:
            assert sync.catch_up(5)  # the first tick, on start, copied j1
            db.rollback()
            # j2 ends after it: waiting, until the retry's own catch_up copies it
            add_job(db, "j2", state="failed", seconds=5)
            assert analytics_sync.unsynced_failed_jobs(db, "e1", clickhouse, sync.settings) == 1
            assert analytics_sync.failed_jobs_waiting(db, "e1") == 0
        finally:
            sync.stop()
        assert sorted(set(clickhouse.ids("job_outcomes", "job_id"))) == ["j1", "j2"]

    def test_catch_up_waits_for_a_tick_that_started_after_it_asked(
        self, factory: Any, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        sync = make_sync(factory, clickhouse)
        assert sync.catch_up(5) is False  # not running: nobody would tick
        release = threading.Event()
        ticks: List[int] = []

        def slow_tick() -> None:
            ticks.append(1)
            release.wait(5)

        monkeypatch.setattr(sync, "_tick", slow_tick)
        monkeypatch.setattr(type(sync), "interval_seconds", property(lambda self: 3600.0))
        sync.start()
        try:
            assert sync.catch_up(0.2) is False  # the tick it asked for has not finished
            release.set()
            assert sync.catch_up(5) is True
            assert len(ticks) >= 2
        finally:
            release.set()
            sync.stop()

    def test_nudge_wakes_the_sync(
        self, factory: Any, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        sync = make_sync(factory, clickhouse)
        woken: List[bool] = []
        monkeypatch.setattr(sync, "wake", lambda: woken.append(True))
        sync.nudge(None, "e1", "completed")
        assert woken == [True]

    def test_off_there_is_nothing_to_start(self, caplog: Any, monkeypatch: Any) -> None:
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        monkeypatch.delenv("ANALYTICS_ENABLED", raising=False)
        assert analytics_sync.sync_from_env() is None
        assert any(getattr(r, "event", "") == "analytics_disabled" for r in caplog.records)

    def test_on_it_listens_for_ends_and_stops_cleanly(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse, monkeypatch: Any
    ) -> None:
        from reflowfy.reflow_manager import execution

        monkeypatch.setattr(analytics_sync, "SessionLocal", factory)
        monkeypatch.setattr(analytics_sync, "connect", lambda s: clickhouse)
        monkeypatch.setattr(AnalyticsSync, "_run_loop", lambda self: None)
        monkeypatch.setattr(AnalyticsSettings, "from_env", lambda: settings())
        sync = analytics_sync.sync_from_env()
        assert sync is not None
        periodic.launch(sync)
        try:
            assert periodic.running(AnalyticsSync) is sync
            assert sync.nudge in execution._terminal_listeners
            sync.tick()  # holds the lease now
        finally:
            periodic.stop_all()
        assert periodic.running(AnalyticsSync) is None
        assert sync.nudge not in execution._terminal_listeners
        # Stopping released the lease: the next manager copies at once, not a lease later
        add_execution(db)
        make_sync(factory, clickhouse, "m2").tick()
        assert clickhouse.ids("executions", "execution_id") == ["e1"]


class TestEdges:
    def test_a_finished_row_without_its_time_is_refused(self) -> None:
        with pytest.raises(ValueError, match="no completion time"):
            analytics_sync._required(None)

    def test_state_rows_another_manager_added_first_are_kept(self, db: Session) -> None:
        analytics_sync.ensure_state_rows(db)

        class Racing:
            """The rows were not there when read; another manager added them since."""

            def __init__(self, real: Session) -> None:
                self.real = real
                self.first = True

            def execute(self, *args: Any, **kwargs: Any) -> Any:
                if self.first:
                    self.first = False
                    return type("R", (), {"scalars": lambda self: []})()
                return self.real.execute(*args, **kwargs)

            def __getattr__(self, name: str) -> Any:
                return getattr(self.real, name)

        analytics_sync.ensure_state_rows(cast(Session, Racing(db)))
        streams = db.execute(select(AnalyticsSyncState.stream)).scalars().all()
        assert sorted(streams) == sorted([LEASE, EXECUTIONS, JOBS, STARTS])

    def test_says_how_it_runs_when_it_starts(
        self, factory: Any, clickhouse: FakeClickHouse, caplog: Any
    ) -> None:
        caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
        make_sync(factory, clickhouse, sync_batch=7)._log_started()
        [started] = [r for r in caplog.records if getattr(r, "event", "") == "analytics_sync_start"]
        assert (started.batch, started.interval_s) == (7, 10)

    def test_rows_purged_behind_the_watermark_are_not_looked_up(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        sync = make_sync(factory, clickhouse)
        sync.tick()
        db.query(Execution).delete()
        db.commit()
        sent = len(clickhouse.tokens)
        sync.tick()
        assert len(clickhouse.tokens) == sent

    def test_a_job_that_ran_no_step_sends_no_step_rows(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        job = add_job(db, "j1", state="cancelled")
        job.stats = None
        db.commit()
        make_sync(factory, clickhouse).tick()
        assert clickhouse.ids("job_outcomes", "job_id") == ["j1"]
        assert "job_steps" not in clickhouse.rows

    def test_a_failure_older_than_the_overlap_is_known_synced(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        add_execution(db)
        add_job(db, "j1", state="failed", seconds=1)
        add_job(db, "j2", seconds=100)
        make_sync(factory, clickhouse).tick()
        clickhouse.fail_queries = AssertionError("ClickHouse must not be asked")
        assert analytics_sync.unsynced_failed_jobs(db, "e1", clickhouse, settings()) == 0


class TestRecordCounts:
    def test_a_start_without_a_list_of_records_counts_zero(
        self, factory: Any, db: Session, clickhouse: FakeClickHouse
    ) -> None:
        for child, records, count in [
            ("c-list", [{"a": 1}, {"a": 2}, {"a": 3}], None),
            ("c-planned", None, 5),  # its jobs are saved: only the count is left
            ("c-none", None, None),
        ]:
            db.add(
                PipelineStart(
                    execution_id=child,
                    parent_execution_id="e1",
                    parent_job_id="j1",
                    pipeline_name="child",
                    params={},
                    records=records,  # None is stored as the JSON null
                    records_count=count,
                    created_at=NOW,
                    updated_at=NOW,
                )
            )
        db.commit()
        make_sync(factory, clickhouse).tick()
        counts = {r["child_execution_id"]: r["records"] for r in clickhouse.rows["pipeline_starts"]}
        assert counts == {"c-list": 3, "c-planned": 5, "c-none": 0}

    def test_on_postgres_a_scalar_is_not_measured(self) -> None:
        from sqlalchemy.dialects import postgresql

        from reflowfy.store.json_sql import json_list_length

        sql = str(
            select(json_list_length(PipelineStart.records)).compile(dialect=postgresql.dialect())
        )
        assert (
            "CASE WHEN json_typeof(pipeline_starts.records) = 'array' "
            "THEN json_array_length(pipeline_starts.records) END"
        ) in sql
