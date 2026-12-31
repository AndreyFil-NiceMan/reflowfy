"""Unit tests for AbstractPipeline schedules attribute."""

from datetime import date
from unittest.mock import MagicMock

import pytest

from reflowfy.core.abstract_pipeline import AbstractPipeline, ScheduledRun, _validate_schedules
from reflowfy.core.registry import pipeline_registry


class _ScheduledPipeline(AbstractPipeline):
    name = "test_scheduled_pipeline_unit"
    schedules = [ScheduledRun(name="default", cron="*/5 * * * *")]

    def define_source(self, runtime_params):
        return MagicMock()

    def define_destination(self, records, runtime_params):
        return MagicMock()

    def define_transformations(self, records, runtime_params):
        return []


class _MultiScheduledPipeline(AbstractPipeline):
    name = "test_multi_scheduled_pipeline_unit"
    schedules = [
        ScheduledRun(name="morning", cron="0 9 * * *", params={"mode": "fast"}),
        ScheduledRun(name="evening", cron="0 17 * * *", params={"mode": "full"}),
    ]

    def define_source(self, runtime_params):
        return MagicMock()

    def define_destination(self, records, runtime_params):
        return MagicMock()

    def define_transformations(self, records, runtime_params):
        return []


class _UnscheduledPipeline(AbstractPipeline):
    name = "test_unscheduled_pipeline_unit"

    def define_source(self, runtime_params):
        return MagicMock()

    def define_destination(self, records, runtime_params):
        return MagicMock()

    def define_transformations(self, records, runtime_params):
        return []


def test_schedules_empty_by_default():
    p = pipeline_registry.get("test_unscheduled_pipeline_unit")
    assert p.schedules == []
    assert p.is_scheduled is False


def test_is_scheduled_true_when_schedules_set():
    p = pipeline_registry.get("test_scheduled_pipeline_unit")
    assert p.schedules == [ScheduledRun(name="default", cron="*/5 * * * *")]
    assert p.is_scheduled is True


def test_multiple_named_schedules_with_distinct_params():
    p = pipeline_registry.get("test_multi_scheduled_pipeline_unit")
    assert p.is_scheduled is True
    by_name = {r.name: r for r in p.schedules}
    assert by_name["morning"].cron == "0 9 * * *"
    assert by_name["morning"].params == {"mode": "fast"}
    assert by_name["evening"].cron == "0 17 * * *"
    assert by_name["evening"].params == {"mode": "full"}


def test_invalid_cron_raises_at_class_definition():
    # The metaclass validates each schedule's cron at class-definition time,
    # so the ValueError fires before instantiation ever happens.
    with pytest.raises(ValueError, match="invalid cron"):

        class _BadCronPipeline(AbstractPipeline):
            name = "bad_cron_pipeline_unit"
            schedules = [ScheduledRun(name="default", cron="not-a-valid-cron")]

            def define_source(self, runtime_params):
                return MagicMock()

            def define_destination(self, records, runtime_params):
                return MagicMock()

            def define_transformations(self, records, runtime_params):
                return []


@pytest.mark.parametrize("cron, fields", [("0 0 1 * * *", 6), ("0 0 *", 3)])
def test_a_cron_without_five_fields_is_refused(cron, fields):
    # croniter takes "0 0 1 * * *" (6 fields, seconds last): it fired every second.
    with pytest.raises(ValueError, match=f"invalid cron.*this one has {fields} fields"):

        class _SixFieldPipeline(AbstractPipeline):
            name = "six_field_cron_pipeline_unit"
            schedules = [ScheduledRun(name="default", cron=cron)]

            def define_source(self, runtime_params):
                return MagicMock()

            def define_destination(self, records, runtime_params):
                return MagicMock()

            def define_transformations(self, records, runtime_params):
                return []


def test_a_cron_that_never_fires_is_refused():
    # February 31st is valid syntax; it passed here and failed the manager's scheduler
    # at startup (CroniterBadDateError), so no schedule of the project was synced.
    with pytest.raises(ValueError, match="cron '0 0 31 2 \\*' never fires"):

        class _NeverPipeline(AbstractPipeline):
            name = "never_cron_pipeline_unit"
            schedules = [ScheduledRun(name="default", cron="0 0 31 2 *")]

            def define_source(self, runtime_params):
                return MagicMock()

            def define_destination(self, records, runtime_params):
                return MagicMock()

            def define_transformations(self, records, runtime_params):
                return []


def test_a_cron_alias_is_accepted():
    class _AliasPipeline(AbstractPipeline):
        name = "alias_cron_pipeline_unit"
        schedules = [ScheduledRun(name="default", cron="@daily")]

        def define_source(self, runtime_params):
            return MagicMock()

        def define_destination(self, records, runtime_params):
            return MagicMock()

        def define_transformations(self, records, runtime_params):
            return []

    try:
        assert pipeline_registry.get("alias_cron_pipeline_unit") is not None
    finally:
        pipeline_registry.unregister("alias_cron_pipeline_unit")


def test_duplicate_schedule_name_raises_at_class_definition():
    with pytest.raises(ValueError, match="duplicate schedule name"):

        class _DuplicateNamePipeline(AbstractPipeline):
            name = "duplicate_schedule_name_pipeline_unit"
            schedules = [
                ScheduledRun(name="daily", cron="0 0 * * *"),
                ScheduledRun(name="daily", cron="0 12 * * *"),
            ]

            def define_source(self, runtime_params):
                return MagicMock()

            def define_destination(self, records, runtime_params):
                return MagicMock()

            def define_transformations(self, records, runtime_params):
                return []


def test_schedules_in_to_dict():
    p = pipeline_registry.get("test_scheduled_pipeline_unit")
    d = p.to_dict()
    assert "schedules" in d
    assert "is_scheduled" in d
    assert d["schedules"] == [
        {"name": "default", "cron": "*/5 * * * *", "timezone": "Asia/Jerusalem", "params": {}}
    ]
    assert d["is_scheduled"] is True


class _SecretScheduledPipeline(AbstractPipeline):
    name = "test_secret_scheduled_pipeline_unit"
    schedules = [
        ScheduledRun(
            name="nightly",
            cron="0 3 * * *",
            params={"api_token": "SEKRET1", "dsn": "postgresql://u:SEKRET1@db/x", "scope": "full"},
        )
    ]

    def define_source(self, runtime_params):
        return MagicMock()

    def define_destination(self, records, runtime_params):
        return MagicMock()

    def define_transformations(self, records, runtime_params):
        return []


def test_schedule_params_are_masked_in_to_dict_but_run_as_declared():
    # GET /pipelines/{name} showed them in clear while /schedules masked them.
    p = pipeline_registry.get("test_secret_scheduled_pipeline_unit")
    (shown,) = p.to_dict()["schedules"]
    assert "SEKRET1" not in str(shown)
    assert shown["params"]["scope"] == "full" and "u:***@db" in shown["params"]["dsn"]
    assert p.schedules[0].params["api_token"] == "SEKRET1"  # the scheduler's copy


def test_schedules_empty_in_to_dict_for_unscheduled():
    p = pipeline_registry.get("test_unscheduled_pipeline_unit")
    d = p.to_dict()
    assert d["schedules"] == []
    assert d["is_scheduled"] is False


@pytest.mark.parametrize(
    ("run", "reason"),
    [
        (ScheduledRun("d", "0 9 * * *", {"since": date(2026, 1, 1)}), "not JSON"),
        (ScheduledRun("d", "0 9 * * *", {"ratio": float("nan")}), "not JSON"),
        (ScheduledRun("a\x00b", "0 9 * * *"), "control character"),
        (ScheduledRun("n" * 256, "0 9 * * *"), "at most 255 fit"),
    ],
)
def test_a_schedule_the_database_cannot_hold_is_refused(run, reason):
    """One of them stopped every pipeline's schedules when the manager started."""
    with pytest.raises(ValueError, match=reason):
        _validate_schedules([run], "p")


@pytest.mark.parametrize("name", ["בוקר", "a\u00a0b", "👨\u200d👧", "daily/eu #1"])
def test_a_schedules_name_is_free_text(name):
    _validate_schedules([ScheduledRun(name, "0 9 * * *")], "p")
