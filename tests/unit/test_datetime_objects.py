"""``since: datetime`` in a params type: a moment on the pipeline's clock, counted in real time."""

import copy
import json
import pickle
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, cast
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, text
from typing_extensions import Annotated, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    Param,
    PipelineParameter,
    RuntimeParams,
    ScheduledRun,
    console_destination,
    job,
    mock_source,
    pipeline_registry,
    sql_source,
    transformation,
)
from reflowfy.core import authoring_checks, pipeline_discovery
from reflowfy.core.abstract_pipeline import params_from_typeddict
from reflowfy.core.authoring_checks import misspelled_names
from reflowfy.core.moments import ParamMoment, param_moment, with_objects, without_objects
from reflowfy.core.pipeline_starts import check_target
from reflowfy.core.serialization import to_json_safe
from reflowfy.execution.job_runner import run_job_records
from reflowfy.factories.source_factory import SourceFactory, SourceRoundTripError
from reflowfy.reflow_manager.start import InvalidParametersError, check_runnable
from reflowfy.sources.static import StaticSource
from reflowfy.testing import make_params, record_fixture, run_pipeline
from reflowfy.testing.fixtures import replay

JERUSALEM = ZoneInfo("Asia/Jerusalem")
HOUR = timedelta(hours=1)
SENT, THERE = "2026-12-27T15:30:00Z", "2026-12-27T17:30:00+02:00"


class SinceParams(RuntimeParams, total=False):
    since: Required[Annotated[datetime, Param("Updated from here")]]
    until: datetime


SEEN: List[Any] = []


class Hooks(AbstractPipeline[SinceParams]):
    abstract = True

    def validate_parameters(self, runtime_params: SinceParams) -> List[str]:
        SEEN.append(runtime_params.get("since"))
        return super().validate_parameters(runtime_params)

    def define_source(self, runtime_params: SinceParams) -> Any:
        SEEN.append(runtime_params["since"])
        return mock_source([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: SinceParams) -> List[Any]:
        SEEN.append(runtime_params["since"])
        return []

    def define_destination(self, records: Any, runtime_params: SinceParams) -> Any:
        SEEN.append(runtime_params["since"])
        return console_destination()


def pipeline(name: str, **hooks: Any) -> AbstractPipeline[Any]:
    type("Moments", (Hooks,), {"name": name, **hooks})
    return pipeline_registry.get(name)


@pytest.fixture(autouse=True)
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    for held in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, held, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    SEEN.clear()


def moment(sent: str, zone: ZoneInfo = JERUSALEM) -> ParamMoment:
    return param_moment(zone, sent)


def _plan(name: str, sent: Any) -> None:
    pipeline_registry.get(name).resolve({"since": sent})


def _toolkit(name: str, sent: Any) -> None:
    run_pipeline(name, params={"since": sent}, send=False)


def _toolkit_with_an_object(name: str, sent: Any) -> None:
    given = datetime.fromisoformat(sent.replace("Z", "+00:00"))
    run_pipeline(name, params={"since": given}, send=False)


def _fixture(name: str, sent: Any) -> None:
    fixture = record_fixture(name, params={"since": sent})
    SEEN.clear()
    replay(fixture)


def _worker(name: str, sent: Any) -> None:
    message = json.loads(json.dumps({"since": sent, "batch_number": 1}))
    run_job_records(StaticSource([{"id": 1}]), pipeline_registry.get(name), message)


class TestEveryWayIn:
    @pytest.mark.parametrize("run", [_plan, _toolkit, _toolkit_with_an_object, _fixture, _worker])
    @pytest.mark.parametrize(
        ("sent", "there"),
        [
            (SENT, THERE),
            ("2026-07-01T12:00:00Z", "2026-07-01T15:00:00+03:00"),
            ("2026-10-24T22:30:00Z", "2026-10-25T01:30:00+03:00"),
            ("2026-10-24T23:30:00Z", "2026-10-25T01:30:00+02:00"),
        ],
    )
    def test_every_hook_gets_it_on_the_pipelines_clock(
        self, run: Any, sent: str, there: str
    ) -> None:
        pipeline("since_ways")
        run("since_ways", sent)
        assert {(str(m), cast(ZoneInfo, m.tzinfo).key) for m in SEEN} == {(there, "Asia/Jerusalem")}

    def test_two_pipelines_of_one_params_type_have_their_own_zones(self) -> None:
        israel, utc = pipeline("since_israel"), pipeline("since_utc", timezone="UTC")
        assert str(make_params("since_israel", since=THERE)["since"]) == THERE
        assert str(make_params("since_utc", since=THERE)["since"]) == SENT
        for made, zone in ((israel, "Asia/Jerusalem"), (utc, "UTC")):
            shown = cast(List[Dict[str, Any]], made.to_dict()["parameters"])[0]
            assert (shown["type"], shown["format"]) == ("string", "date-time")
            assert shown["timezone"] == zone

    def test_one_handed_to_another_pipeline_is_text(self) -> None:
        pipeline("since_child")
        for given in (moment(SENT), datetime(2026, 12, 27, 17, 30, tzinfo=JERUSALEM)):
            sent = check_target("since_child", records=None, params={"since": given})
            assert sent == {"since": THERE}
        with pytest.raises(ValueError, match="got a datetime without one"):
            check_target("since_child", records=None, params={"since": datetime(2026, 12, 27)})

    def test_one_put_in_a_job_is_on_the_pipelines_clock_there(self) -> None:
        def jobs(self: Any, params: Any) -> Any:
            yield job([{"id": 1}], since=datetime(2026, 12, 27, 15, 30, tzinfo=timezone.utc))

        pipeline("since_jobs", define_jobs=jobs)
        SEEN.clear()
        ran = run_pipeline("since_jobs", params={"since": "2026-01-01T00:00:00Z"})
        assert ran.error is None and str(SEEN[-1]) == THERE
        assert str(ran.jobs[0].params["since"]) == THERE

    @pytest.mark.parametrize(
        ("wrong", "said"),
        [
            (lambda since: {"since": since.replace(tzinfo=None)}, "got a datetime without one"),
            (lambda since: {"day": since}, "got a datetime object: use .date()"),
            (lambda since: {"since": since.date()}, "got a day"),
        ],
    )
    def test_a_wrong_one_computed_from_it_is_refused_while_the_jobs_are_planned(
        self, wrong: Any, said: str
    ) -> None:
        class DayAndMoment(RuntimeParams, total=False):
            since: Required[datetime]
            day: date

        class WrongJobs(AbstractPipeline[DayAndMoment]):
            name = "since_wrong_jobs"

            def define_jobs(self, runtime_params: DayAndMoment) -> Any:
                yield job([{"id": 1}], **wrong(runtime_params["since"]))

            def define_transformations(self, records: Any, runtime_params: Any) -> List[Any]:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        ran = run_pipeline("since_wrong_jobs", params={"since": SENT})
        assert ran.jobs == [] and said in str(ran.error)

    def test_a_fixture_holds_one_the_code_made(self) -> None:
        in_utc = datetime(2026, 12, 27, 15, 30, tzinfo=timezone.utc)

        @transformation("since_an_hour_more")
        def an_hour_more(records: List[Any], runtime_params: Any) -> List[Any]:
            runtime_params["since"] = in_utc + HOUR
            return records

        def jobs(self: Any, params: Any) -> Any:
            yield job([{"id": 1}], since=in_utc)

        pipeline(
            "since_recorded",
            define_jobs=jobs,
            define_transformations=lambda self, records, runtime_params: [an_hour_more],
        )
        fixture = record_fixture(
            "since_recorded",
            params={"since": "2026-01-01T00:00:00Z"},
            freeze_steps=["since_an_hour_more"],
        )
        assert fixture.job_params == [{"since": THERE}]
        SEEN.clear()
        assert replay(fixture).error is None
        assert str(SEEN[-1]) == "2026-12-27T18:30:00+02:00"

    def test_a_parked_job_holds_its_text(self) -> None:
        made = pipeline("since_parked")
        given = {"since": moment(SENT), "until": datetime(2026, 12, 28, tzinfo=timezone.utc)}
        saved = without_objects(made, given)
        assert saved == {"since": THERE, "until": "2026-12-28T02:00:00+02:00"}
        assert with_objects(made, saved) == given
        for wrong in (datetime(2026, 12, 27), date(2026, 12, 27), THERE):
            with pytest.raises(ValueError, match="'since' is declared a datetime and holds"):
                without_objects(made, {"since": wrong})

    def test_text_without_a_zone_fails_the_job_and_names_it(self) -> None:
        pipeline("since_old_job")
        with pytest.raises(ValueError, match="'since' must be a date and time with a zone"):
            _worker("since_old_job", "2026-12-27 17:30:00")


class TestCountingWithIt:
    def test_an_hour_is_an_hour_on_the_nights_the_clock_changes(self) -> None:
        spring = moment("2026-03-27T00:00:00Z")
        assert str(spring) == "2026-03-27T03:00:00+03:00"
        assert str(spring - HOUR) == "2026-03-27T01:00:00+02:00"
        first, second = moment("2026-10-24T22:45:00Z"), moment("2026-10-24T23:15:00Z")
        assert (str(first)[11:], str(second)[11:]) == ("01:45:00+03:00", "01:15:00+02:00")
        assert first < second and second > first and first <= second and second >= first
        assert second - first == timedelta(minutes=30) and first != second
        assert min(second, first) is first
        assert str(moment("2026-10-24T10:00:00Z") + timedelta(days=1))[11:16] == "12:00"
        assert str(timedelta(days=1) + moment(SENT))[:16] == "2026-12-28T17:30"

    @pytest.mark.parametrize("start", ["2026-03-26T10:00:00Z", "2026-10-24T10:00:00Z"])
    def test_windows_leave_no_gap_and_no_overlap(self, start: str) -> None:
        a = moment(start)
        b = a + 48 * HOUR
        assert a + (b - a) == b and b - (b - a) == a

        running, windows = a, []
        while running < b:
            windows.append((running, min(running + HOUR, b)))
            running = windows[-1][1]
        by_index = [(a + HOUR * i, a + HOUR * i + HOUR) for i in range((b - a) // HOUR)]
        assert windows == by_index and len(windows) == 48
        assert all(end - begin == HOUR for begin, end in windows)
        part = (b - a) / 7
        assert abs(a + part * 7 - b) < timedelta(milliseconds=1)

    @pytest.mark.parametrize(
        "zone",
        ["America/New_York", "Australia/Lord_Howe", "Europe/London", "Asia/Jerusalem", "UTC"],
    )
    def test_another_zone_is_what_python_says(self, zone: str) -> None:
        there, at = ZoneInfo(zone), datetime(2026, 1, 1, tzinfo=timezone.utc)
        for _ in range(365 * 48):
            at += timedelta(minutes=30)
            made = param_moment(JERUSALEM, at).astimezone(there)
            assert made.isoformat() == at.astimezone(there).isoformat()

    def test_it_is_a_datetime_beside_any_other(self) -> None:
        since = moment(SENT)
        plain = datetime(2026, 12, 27, 15, 30, tzinfo=timezone.utc)
        assert since == plain and plain == since and hash(since) == hash(plain)
        assert plain + HOUR - since == HOUR and plain + HOUR > since
        for made in (since.replace(hour=0), since.astimezone(timezone.utc), copy.deepcopy(since)):
            assert type(made) is ParamMoment
        assert pickle.loads(pickle.dumps(since)) == since
        naive = since.replace(tzinfo=None)
        assert since != naive and str(naive + HOUR) == "2026-12-27T18:30:00"
        assert since != "2026" and str(since.astimezone(timezone.utc))[-6:] == "+00:00"
        for wrong in (lambda: since < naive, lambda: since - naive, lambda: cast(Any, since) + 1):
            with pytest.raises(TypeError):
                wrong()
        for other in (lambda: since < cast(Any, 1), lambda: since > cast(Any, 1)):
            with pytest.raises(TypeError):
                other()
        for other in (lambda: since <= cast(Any, 1), lambda: since >= cast(Any, 1)):
            with pytest.raises(TypeError):
                other()
        for other in (lambda: cast(Any, since) - 1, lambda: cast(Any, 1) - since):
            with pytest.raises(TypeError):
                other()

    def test_the_first_and_the_last_datetime_are_beside_it_too(self) -> None:
        since, new_york = moment(SENT), ZoneInfo("America/New_York")
        first = datetime.min.replace(tzinfo=since.tzinfo)
        last = datetime.max.replace(tzinfo=new_york)
        assert max(first, since, last) is last and min(last, since, first) is first
        assert since != first and since - first > HOUR and len({since, first, last}) == 3

    def test_its_text(self) -> None:
        since = moment(SENT)
        assert f"{since}" == str(since) == to_json_safe(since) == THERE
        assert f"{since:%d/%m/%Y %H:%M}" == "27/12/2026 17:30"
        assert str(moment(SENT, ZoneInfo("UTC"))) == SENT
        assert str(moment("2026-12-27T15:30:00.123456789Z")) == "2026-12-27T17:30:00.123456+02:00"
        assert str(moment("2026-12-27T15:30:00.5Z")) == "2026-12-27T17:30:00.500000+02:00"


class TestSources:
    def test_a_query_is_bound_its_text(self) -> None:
        query = "SELECT 1 WHERE a > {{ since }} AND b > :also AND c > :mine"
        mine = datetime(2026, 1, 1, tzinfo=timezone.utc)
        since = moment(SENT)
        source = cast(Any, sql_source("sqlite://", query, params={"also": since, "mine": mine}))
        bound = source.resolve_parameters({"since": since})["params"]
        assert bound.pop("mine") is mine
        assert list(bound.values()) == [THERE, THERE]

    def test_a_query_of_the_authors_own_is_bound_it(self) -> None:
        with create_engine("sqlite://").connect() as db:
            bound = db.execute(text("SELECT :since"), {"since": moment(SENT)}).scalar()
        assert bound == "2026-12-27 17:30:00+02:00"

    def test_a_datetime_of_the_authors_own_in_a_config_says_what_to_write(self) -> None:
        source = mock_source([{"at": datetime(2026, 12, 27, tzinfo=timezone.utc)}])
        with pytest.raises(SourceRoundTripError, match=r"with \.isoformat\(\)"):
            SourceFactory.serialize(source)

    def test_a_step_that_writes_it_in_a_record_writes_its_text(self) -> None:
        @transformation("since_in_record")
        def noted(records: List[Any], runtime_params: Any) -> List[Any]:
            return [{"since": str(runtime_params["since"])} for _ in records]

        pipeline("since_record", define_transformations=lambda self, records, params: [noted])
        assert run_pipeline("since_record", params={"since": SENT}).sent == [{"since": THERE}]


class TestADeclaration:
    @pytest.mark.parametrize(
        ("annotation", "told"),
        [
            (
                Annotated[datetime, Param(format="datetime")],
                "D.since is a datetime already: leave out format=; to write it another way: "
                'f"{since:%d/%m/%Y}"',
            ),
            (
                Annotated[datetime, Param(text_format="%d/%m/%Y")],
                "D.since is a datetime already: leave out format=; to write it another way: "
                'f"{since:%d/%m/%Y}"',
            ),
            (
                Annotated[datetime, Param(timezone="UTC")],
                "D.since: the zone of a datetime is set once, on the pipeline: " 'timezone = "UTC"',
            ),
            (
                Annotated[datetime, Param(default=datetime(2026, 1, 1))],
                'D.since: write the default as text, as "2026-01-01T00:00:00Z"',
            ),
            (
                Annotated[datetime, Param(default="2026-01-01 00:00:00")],
                "D.since has a default that fails: Parameter 'since' must be a date and time with "
                "a zone, as 2026-12-27T15:30:00Z, got '2026-01-01 00:00:00'",
            ),
        ],
    )
    def test_a_wrong_one_says_what_to_write(self, annotation: Any, told: str) -> None:
        declared: Any = TypedDict("D", {"since": annotation}, total=False)
        with pytest.raises(ValueError) as refused:
            params_from_typeddict(declared)
        assert str(refused.value) == told

    def test_by_hand_it_is_text(self) -> None:
        by_hand = PipelineParameter("since", param_type=datetime)
        assert by_hand.problem("Parameter 'since'") == (
            "Parameter 'since': a datetime is declared in the params type, since: datetime; "
            'here use str with format="datetime"'
        )

    def test_a_default_is_text_and_reaches_the_hooks_as_a_moment(self) -> None:
        class Defaults(RuntimeParams, total=False):
            since: Annotated[Optional[datetime], Param(default=SENT)]

        made = [Defaults]
        pipeline("since_default", _params_type=made[0])
        assert str(make_params("since_default")["since"]) == THERE

    def test_a_default_is_checked_in_the_pipelines_zone(self) -> None:
        class NoEnd(RuntimeParams, total=False):
            until: Annotated[datetime, Param(default="9999-12-31T23:59:59Z")]

        made = [NoEnd]
        pipeline("since_no_end", _params_type=made[0], timezone="UTC")
        assert make_params("since_no_end")["until"].year == 9999
        pipeline("since_no_end_there", _params_type=made[0])
        told = str(pipeline_registry.failures()["since_no_end_there"])
        assert "cannot be written in Asia/Jerusalem time" in told

    @pytest.mark.parametrize(
        ("sent", "told"),
        [
            ("2026-12-27 17:30:00", "with a zone, as 2026-12-27T15:30:00Z, got '2026-12-27 17"),
            (datetime(2026, 12, 27), "got a datetime without one: datetime(..., tzinfo=ZoneInfo("),
            (date(2026, 12, 27), "got a day"),
            ("9999-12-31T23:59:59Z", "cannot be written in Asia/Jerusalem time"),
            (datetime(1, 1, 1, tzinfo=timezone(14 * HOUR)), "cannot be written in Asia/Jerusalem"),
            (datetime(1900, 1, 1, tzinfo=timezone.utc), "cannot be written in Asia/Jerusalem"),
        ],
    )
    def test_a_wrong_moment_starts_no_run(self, sent: Any, told: str) -> None:
        pipeline("since_wrong")
        with pytest.raises(InvalidParametersError) as refused:
            check_runnable("since_wrong", {"since": sent})
        assert told in str(refused.value)

    def test_a_wrong_zone_of_the_pipeline_does_not_register(self) -> None:
        type("Wrong", (Hooks,), {"name": "since_zone", "timezone": "Israel Time"})
        assert str(pipeline_registry.failures()["since_zone"]) == (
            'ValueError: since_zone: timezone is a zone\'s name, as "Asia/Jerusalem" or "UTC", '
            "got 'Israel Time'"
        )

    def test_a_wrong_zone_of_a_pipeline_with_a_schedule_does_not_register(self) -> None:
        daily = [ScheduledRun(name="daily", cron="0 6 * * *")]
        wrong = {"_params_type": None, "schedules": daily, "timezone": "Jerusalem"}
        type("Wrong", (Hooks,), {"name": "scheduled_zone", **wrong})
        assert "timezone is a zone's name" in pipeline_registry.failures()["scheduled_zone"]

    def test_a_schedule_says_its_zone(self) -> None:
        daily = [ScheduledRun(name="daily", cron="0 6 * * *")]
        for zone, named in ({}, "Asia/Jerusalem"), ({"timezone": "UTC"}, "UTC"):
            made = pipeline("scheduled_" + named[:4], schedules=daily, **zone)
            (shown,) = cast(List[Dict[str, Any]], made.to_dict()["schedules"])
            assert (shown["cron"], shown["timezone"]) == ("0 6 * * *", named)

    def test_a_timezone_of_the_authors_own_is_not_looked_at(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # This file names it, which counts as the author reading it.
        monkeypatch.setattr(authoring_checks, "_reads", lambda cls, name: False)

        class NoMoment(RuntimeParams, total=False):
            day: date

        own = {"_params_type": NoMoment, "timezone": 5, "time_zone": "x"}
        made = pipeline("since_own", **own)
        assert misspelled_names(type(made)) == {}
        assert misspelled_names(type(pipeline("since_typo", time_zone="x"))) == {
            "time_zone": "timezone"
        }
