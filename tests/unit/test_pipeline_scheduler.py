"""Unit tests for PipelineScheduler."""

import logging
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from reflowfy.core.abstract_pipeline import ScheduledRun
from reflowfy.reflow_manager.pipeline_scheduler import PipelineScheduler
from reflowfy.store.models import Base, PipelineSchedule

# ---------------------------------------------------------------------------
# _compute_next_run
# ---------------------------------------------------------------------------


def test_compute_next_run_every_5_minutes():
    after = datetime(2026, 4, 19, 12, 0, 0)
    result = PipelineScheduler._compute_next_run("*/5 * * * *", after)
    assert result == datetime(2026, 4, 19, 12, 5, 0)


def test_compute_next_run_daily_midnight():
    after = datetime(2026, 4, 19, 12, 0, 0)
    result = PipelineScheduler._compute_next_run("0 0 * * *", after)
    assert result == datetime(2026, 4, 20, 0, 0, 0)


def test_compute_next_run_returns_datetime():
    result = PipelineScheduler._compute_next_run(
        "*/1 * * * *", datetime.now(timezone.utc).replace(tzinfo=None)
    )
    assert isinstance(result, datetime)


# ---------------------------------------------------------------------------
# sync_schedules_from_registry
# ---------------------------------------------------------------------------


def _make_pipeline_mock(name: str, schedules: list[ScheduledRun]) -> MagicMock:
    p = MagicMock()
    p.name = name
    p.schedules = schedules
    return p


def _synced(sessions, pipeline) -> list:
    with patch("reflowfy.core.registry.pipeline_registry") as reg, sessions() as db:
        reg.list_all.return_value = [pipeline]
        PipelineScheduler(lambda: None).sync_schedules_from_registry(db)
        db.commit()
        return db.query(PipelineSchedule).order_by(PipelineSchedule.schedule_name).all()


@pytest.fixture
def sessions():
    engine = create_engine(
        "sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False}
    )
    Base.metadata.create_all(engine)
    return sessionmaker(engine, expire_on_commit=False)


def test_sync_inserts_new_schedule(sessions):
    pipeline = _make_pipeline_mock(
        "my_pipeline", [ScheduledRun(name="default", cron="*/5 * * * *", params={"env": "prod"})]
    )

    (added,) = _synced(sessions, pipeline)

    assert (added.pipeline_name, added.schedule_name) == ("my_pipeline", "default")
    assert added.cron_expression == "*/5 * * * *"
    assert added.runtime_params == {"env": "prod"}
    assert (added.enabled, added.paused) == ("true", False)
    assert added.next_run_at is not None


def test_sync_inserts_one_row_per_named_schedule(sessions):
    pipeline = _make_pipeline_mock(
        "my_pipeline",
        [
            ScheduledRun(name="morning", cron="0 9 * * *", params={"mode": "fast"}),
            ScheduledRun(name="evening", cron="0 17 * * *", params={"mode": "full"}),
        ],
    )

    evening, morning = _synced(sessions, pipeline)

    assert (morning.cron_expression, morning.runtime_params) == ("0 9 * * *", {"mode": "fast"})
    assert (evening.cron_expression, evening.runtime_params) == ("0 17 * * *", {"mode": "full"})


def test_a_schedule_another_manager_adds_meanwhile_is_left_to_it(sessions, monkeypatch, caplog):
    """Both managers find it missing: the second insert failed the whole sync."""
    from reflowfy.reflow_manager import pipeline_scheduler as module

    pipeline = _make_pipeline_mock("p", [ScheduledRun(name="s", cron="0 9 * * *", params={})])
    insert = module.insert_missing

    def raced(db, model, values, *key):
        assert insert(db, model, values, *key)  # the other manager's
        return insert(db, model, values, *key)

    monkeypatch.setattr(module, "insert_missing", raced)
    with caplog.at_level("INFO"):
        assert len(_synced(sessions, pipeline)) == 1
    assert not [r for r in caplog.records if getattr(r, "event", "") == "schedule_registered"]


def test_sync_preserves_existing_next_run():
    scheduler = PipelineScheduler(lambda: None)
    db = MagicMock()

    future = datetime(2099, 1, 1, 0, 0, 0)
    existing = PipelineSchedule(
        pipeline_name="my_pipeline",
        schedule_name="default",
        cron_expression="*/5 * * * *",
        runtime_params={},
        next_run_at=future,
        enabled="true",
    )
    db.query.return_value.filter.return_value.first.return_value = existing
    db.query.return_value.filter.return_value.all.return_value = [existing]

    pipeline = _make_pipeline_mock(
        "my_pipeline", [ScheduledRun(name="default", cron="*/5 * * * *")]
    )

    with patch("reflowfy.core.registry.pipeline_registry") as reg:
        reg.list_all.return_value = [pipeline]
        scheduler.sync_schedules_from_registry(db)

    # next_run_at must not change when cron expression is the same
    assert existing.next_run_at == future
    db.add.assert_not_called()


def _paused_row(paused_at: datetime | None) -> PipelineSchedule:
    return PipelineSchedule(
        pipeline_name="my_pipeline",
        schedule_name="default",
        cron_expression="0 * * * *",
        runtime_params={},
        next_run_at=datetime(2099, 1, 1),
        enabled="true",
        paused=True,
        paused_at=paused_at,
        paused_reason="db migration",
    )


@pytest.mark.parametrize("paused_at", [datetime(2026, 12, 1, 9, 30), None])
def test_sync_keeps_a_paused_schedule_paused_and_says_so(paused_at, caplog, monkeypatch):
    """The sync owns `enabled` (declared in code), never `paused` (set by the API): a
    restart, even one that changes the cron expression, must not undo a pause."""
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)  # for caplog
    caplog.set_level(logging.INFO, logger="reflowfy.reflow_manager.pipeline_scheduler")
    scheduler = PipelineScheduler(lambda: None)
    db = MagicMock()
    existing = _paused_row(paused_at)
    db.query.return_value.filter.return_value.first.return_value = existing
    db.query.return_value.filter.return_value.all.return_value = [existing]
    pipeline = _make_pipeline_mock(
        "my_pipeline", [ScheduledRun(name="default", cron="*/5 * * * *")]
    )

    with patch("reflowfy.core.registry.pipeline_registry") as reg:
        reg.list_all.return_value = [pipeline]
        scheduler.sync_schedules_from_registry(db)

    assert existing.paused is True
    assert (existing.paused_at, existing.paused_reason) == (paused_at, "db migration")
    assert existing.cron_expression == "*/5 * * * *"  # the rest of the sync still ran
    (record,) = [r for r in caplog.records if getattr(r, "event", None) == "schedule_still_paused"]
    assert getattr(record, "paused_reason") == "db migration"
    assert (paused_at.isoformat() if paused_at else "since ?") in record.getMessage()


def test_sync_updates_changed_cron_expression():
    scheduler = PipelineScheduler(lambda: None)
    db = MagicMock()

    existing = PipelineSchedule(
        pipeline_name="my_pipeline",
        schedule_name="default",
        cron_expression="0 * * * *",  # old: hourly
        runtime_params={},
        next_run_at=datetime(2099, 1, 1),
        enabled="true",
    )
    db.query.return_value.filter.return_value.first.return_value = existing
    db.query.return_value.filter.return_value.all.return_value = [existing]

    pipeline = _make_pipeline_mock(
        "my_pipeline", [ScheduledRun(name="default", cron="*/5 * * * *")]  # new: every 5 min
    )

    with patch("reflowfy.core.registry.pipeline_registry") as reg:
        reg.list_all.return_value = [pipeline]
        scheduler.sync_schedules_from_registry(db)

    assert existing.cron_expression == "*/5 * * * *"
    # next_run_at recalculated — should not be the old far-future value
    assert existing.next_run_at != datetime(2099, 1, 1)


def test_sync_updates_changed_params_without_touching_next_run():
    scheduler = PipelineScheduler(lambda: None)
    db = MagicMock()

    future = datetime(2099, 1, 1, 0, 0, 0)
    existing = PipelineSchedule(
        pipeline_name="my_pipeline",
        schedule_name="default",
        cron_expression="*/5 * * * *",
        runtime_params={"mode": "fast"},
        next_run_at=future,
        enabled="true",
    )
    db.query.return_value.filter.return_value.first.return_value = existing
    db.query.return_value.filter.return_value.all.return_value = [existing]

    pipeline = _make_pipeline_mock(
        "my_pipeline",
        [ScheduledRun(name="default", cron="*/5 * * * *", params={"mode": "full"})],
    )

    with patch("reflowfy.core.registry.pipeline_registry") as reg:
        reg.list_all.return_value = [pipeline]
        scheduler.sync_schedules_from_registry(db)

    assert existing.runtime_params == {"mode": "full"}
    # cron unchanged → next_run_at preserved
    assert existing.next_run_at == future


def test_sync_disables_unscheduled_pipeline():
    scheduler = PipelineScheduler(lambda: None)
    db = MagicMock()

    orphan_row = PipelineSchedule(
        pipeline_name="old_pipeline",
        schedule_name="default",
        cron_expression="*/5 * * * *",
        runtime_params={},
        next_run_at=datetime(2099, 1, 1),
        enabled="true",
    )
    # No matching pipeline in registry
    db.query.return_value.filter.return_value.all.return_value = [orphan_row]

    with patch("reflowfy.core.registry.pipeline_registry") as reg:
        reg.list_all.return_value = []  # no scheduled pipelines
        scheduler.sync_schedules_from_registry(db)

    assert orphan_row.enabled == "false"


def test_sync_disables_removed_named_schedule_but_keeps_the_other():
    scheduler = PipelineScheduler(lambda: None)
    db = MagicMock()

    morning_row = PipelineSchedule(
        pipeline_name="my_pipeline",
        schedule_name="morning",
        cron_expression="0 9 * * *",
        runtime_params={},
        next_run_at=datetime(2099, 1, 1),
        enabled="true",
    )
    evening_row = PipelineSchedule(
        pipeline_name="my_pipeline",
        schedule_name="evening",
        cron_expression="0 17 * * *",
        runtime_params={},
        next_run_at=datetime(2099, 1, 1),
        enabled="true",
    )
    db.query.return_value.filter.return_value.first.return_value = morning_row
    db.query.return_value.filter.return_value.all.return_value = [morning_row, evening_row]

    # Pipeline now only declares "morning" — "evening" was removed from code
    pipeline = _make_pipeline_mock("my_pipeline", [ScheduledRun(name="morning", cron="0 9 * * *")])

    with patch("reflowfy.core.registry.pipeline_registry") as reg:
        reg.list_all.return_value = [pipeline]
        scheduler.sync_schedules_from_registry(db)

    assert morning_row.enabled == "true"
    assert evening_row.enabled == "false"
