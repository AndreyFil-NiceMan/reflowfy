"""Unit tests for PipelineScheduler."""

import logging
from datetime import datetime, timedelta, timezone
from typing import List, Optional
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from reflowfy.core.abstract_pipeline import ScheduledRun
from reflowfy.reflow_manager import pipeline_scheduler as module
from reflowfy.reflow_manager.pipeline_scheduler import PipelineScheduler, next_run_after
from reflowfy.store.models import Base, PipelineSchedule

# ---------------------------------------------------------------------------
# next_run_after: UTC in and out, the cron on the zone's clock
# ---------------------------------------------------------------------------

FORWARD, BACK = datetime(2026, 3, 26, 12), datetime(2026, 10, 24, 12)  # noon before each night


def _runs(cron: str, zone: Optional[str], after: datetime, count: int) -> List[str]:
    """The next ``count`` runs, as the zone's clock shows them."""
    shown: List[str] = []
    for _ in range(count):
        after = next_run_after(cron, zone, after)
        assert after.tzinfo is None
        there = after.replace(tzinfo=timezone.utc).astimezone(ZoneInfo(zone or "UTC"))
        shown.append(f"{there:%d %H:%M%z}")
    return shown


@pytest.mark.parametrize(
    ("cron", "after", "runs"),
    [
        ("0 6 * * *", FORWARD, ["27 06:00+0300", "28 06:00+0300"]),
        ("0 6 * * *", BACK, ["25 06:00+0200", "26 06:00+0200"]),
        ("30 2 * * *", FORWARD, ["27 03:00+0300", "28 02:30+0300"]),
        ("30 2 * * *", BACK, ["25 02:30+0200", "26 02:30+0200"]),
        ("30 1 * * *", FORWARD, ["27 01:30+0200", "28 01:30+0300"]),
        ("30 1 * * *", BACK, ["25 01:30+0300", "26 01:30+0200"]),
        ("0 1,2 * * *", BACK, ["25 01:00+0300", "25 02:00+0200", "26 01:00+0200"]),
        ("@daily", BACK, ["25 00:00+0300", "26 00:00+0200"]),
    ],
)
def test_a_named_hour_runs_once_a_day_on_the_zones_clock(cron, after, runs):
    assert _runs(cron, "Asia/Jerusalem", after, len(runs)) == runs


def test_every_hour_goes_on_in_real_time():
    for night, twice in ((FORWARD, 0), (BACK, 2)):
        runs = _runs("*/30 * * * *", "Asia/Jerusalem", night, 48)
        assert len(set(runs)) == 48
        assert len([run for run in runs if " 01:" in run]) == 2 + twice
        after, times = night, []
        for _ in range(48):
            after = next_run_after("*/30 * * * *", "Asia/Jerusalem", after)
            times.append(after)
        assert {b - a for a, b in zip(times, times[1:])} == {timedelta(minutes=30)}


@pytest.mark.parametrize("cron", ["@hourly", "@HOURLY"])
def test_a_cron_written_as_one_word_goes_through_the_night_too(cron):
    assert _runs(cron, "Asia/Jerusalem", BACK, 40) == _runs("0 * * * *", "Asia/Jerusalem", BACK, 40)
    # Azores: midnight itself comes twice there.
    after = datetime(2026, 10, 24, 12)
    assert _runs("@daily", "Atlantic/Azores", after, 2) == ["25 00:00+0000", "26 00:00-0100"]


def test_a_row_without_a_zone_is_in_utc():
    after = datetime(2026, 4, 19, 12)
    assert next_run_after("*/5 * * * *", None, after) == datetime(2026, 4, 19, 12, 5)
    assert next_run_after("0 0 * * *", "UTC", after) == datetime(2026, 4, 20)


# ---------------------------------------------------------------------------
# sync_schedules_from_registry
# ---------------------------------------------------------------------------


def _make_pipeline_mock(
    name: str, schedules: list[ScheduledRun], timezone: str = "UTC"
) -> MagicMock:
    p = MagicMock()
    p.name = name
    p.schedules = schedules
    p.timezone = timezone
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


NOW = datetime(2026, 12, 27, 5)  # 07:00 in Israel


@pytest.mark.parametrize(
    ("cron", "stored", "next_run_at"),
    [
        # 06:00 in UTC is still to come today: it stays, and tomorrow it is on the new clock.
        ("0 6 * * *", datetime(2026, 12, 27, 6), datetime(2026, 12, 27, 6)),
        # 09:00 in Israel is sooner than 09:00 in UTC.
        ("0 9 * * *", datetime(2026, 12, 27, 9), datetime(2026, 12, 27, 7)),
        # Due while the manager was down for the upgrade.
        ("0 4 * * *", datetime(2026, 12, 27, 4), datetime(2026, 12, 27, 4)),
    ],
)
def test_a_schedule_of_an_older_version_moves_to_the_pipelines_clock(
    sessions, monkeypatch, caplog, cron, stored, next_run_at
):
    monkeypatch.setattr(module, "database_now", lambda db: NOW)
    with sessions() as db:
        db.add(
            PipelineSchedule(
                pipeline_name="p",
                schedule_name="daily",
                cron_expression=cron,
                runtime_params={},
                next_run_at=stored,
            )
        )
        db.commit()
        assert db.query(PipelineSchedule).one().to_dict()["timezone"] == "UTC"
    runs = [ScheduledRun(name="daily", cron=cron)]

    (in_utc,) = _synced(sessions, _make_pipeline_mock("p", runs))
    assert in_utc.next_run_at == stored
    with caplog.at_level("INFO"):
        (moved,) = _synced(sessions, _make_pipeline_mock("p", runs, "Asia/Jerusalem"))
        assert (moved.timezone, moved.next_run_at) == ("Asia/Jerusalem", next_run_at)
        (again,) = _synced(sessions, _make_pipeline_mock("p", runs, "Asia/Jerusalem"))
    assert again.next_run_at == next_run_at
    logged = [r for r in caplog.records if getattr(r, "event", "") == "schedule_updated"]
    assert [(r.cron, r.timezone) for r in logged] == [(cron, "Asia/Jerusalem")]


def test_a_new_cron_and_a_new_schedule_count_from_now_on_the_pipelines_clock(sessions, monkeypatch):
    monkeypatch.setattr(module, "database_now", lambda db: NOW)
    first = _make_pipeline_mock("p", [ScheduledRun(name="s", cron="0 9 * * *")], "Asia/Jerusalem")
    (row,) = _synced(sessions, first)
    assert (row.timezone, row.next_run_at) == ("Asia/Jerusalem", datetime(2026, 12, 27, 7))
    (row,) = _synced(
        sessions,
        _make_pipeline_mock("p", [ScheduledRun(name="s", cron="0 6 * * *")], "America/New_York"),
    )
    assert (row.timezone, row.next_run_at) == ("America/New_York", datetime(2026, 12, 27, 11))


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
