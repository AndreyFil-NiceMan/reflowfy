"""``day: date`` in a params type: every hook gets a ``date``, everything else its text."""

import copy
import json
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Protocol, Union, cast

import pytest
from sqlalchemy import create_engine, text
from typer.testing import CliRunner
from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PipelineParameter,
    RuntimeParams,
    console_destination,
    job,
    mock_source,
    pipeline_registry,
    sql_source,
    transformation,
)
from reflowfy.cli.commands import test as test_mod
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.core import pipeline_discovery
from reflowfy.core.abstract_pipeline import params_from_typeddict
from reflowfy.core.moments import ParamDate, as_text, with_objects, without_objects
from reflowfy.core.pipeline_starts import check_target
from reflowfy.core.serialization import to_json_safe
from reflowfy.execution.job_runner import run_job_records, run_job_records_async
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.reflow_manager.start import InvalidParametersError, check_runnable
from reflowfy.sources.static import StaticSource
from reflowfy.testing import make_params, record_fixture, run_pipeline
from reflowfy.testing.fixtures import replay

SENT = "2026-12-27"
DAY = date(2026, 12, 27)


class DayParams(RuntimeParams, total=False):
    day: Required[Annotated[date, Param("The day to send")]]
    until: date


SEEN: Dict[str, Any] = {}


class Hooks(AbstractPipeline[DayParams]):
    """Keeps what each hook got."""

    abstract = True

    def validate_parameters(self, runtime_params: DayParams) -> List[str]:
        SEEN["check"] = runtime_params.get("day")
        return super().validate_parameters(runtime_params)

    def define_source(self, runtime_params: DayParams) -> Any:
        SEEN["source"] = runtime_params["day"]
        return mock_source([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: DayParams) -> List[Any]:
        SEEN["steps"] = runtime_params["day"]
        return []

    def define_destination(self, records: Any, runtime_params: DayParams) -> Any:
        SEEN["destination"] = runtime_params["day"]
        return console_destination()


def pipeline(name: str, **hooks: Any) -> AbstractPipeline[Any]:
    type("Days", (Hooks,), {"name": name, **hooks})
    return pipeline_registry.get(name)


@pytest.fixture(autouse=True)
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only this test's pipelines and problems, and nothing loaded from disk."""
    for held in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, held, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", lambda *a, **k: 0)
    monkeypatch.setattr(test_mod, "setup_logging", lambda *a, **k: None, raising=False)
    monkeypatch.setattr(console, "_width", 250)
    SEEN.clear()


def _plan(name: str) -> None:
    pipeline_registry.get(name).resolve({"day": SENT})


def _toolkit(name: str) -> None:
    run_pipeline(name, params={"day": SENT}, send=False)


def _toolkit_with_an_object(name: str) -> None:
    run_pipeline(name, params={"day": DAY}, send=False)


def _fixture(name: str) -> None:
    fixture = record_fixture(name, params={"day": SENT})
    assert fixture.params == {"day": SENT}
    SEEN.clear()
    replay(fixture)


def _terminal(name: str) -> None:
    result = CliRunner().invoke(app, ["test", name, "--no-input", "--dry-run", "-p", f"day={SENT}"])
    assert result.exit_code == 0, result.output


def _worker(name: str) -> None:
    message = json.loads(json.dumps({"day": SENT, "batch_number": 1}))
    run_job_records(StaticSource([{"id": 1}]), pipeline_registry.get(name), message)


class TestEveryWayIn:
    @pytest.mark.parametrize(
        "run", [_plan, _toolkit, _toolkit_with_an_object, _fixture, _terminal, _worker]
    )
    def test_every_hook_gets_the_date(self, run: Callable[[str], None]) -> None:
        pipeline("day_ways")
        run("day_ways")
        assert SEEN and set(SEEN.values()) == {DAY}, SEEN

    def test_a_date_a_frozen_step_wrote_is_one_for_the_hooks_after_it(self) -> None:
        @transformation("day_before")
        def day_before(records: List[Any], runtime_params: Any) -> List[Any]:
            runtime_params["day"] -= timedelta(days=1)
            return records

        pipeline("day_frozen", define_transformations=lambda self, records, params: [day_before])
        fixture = record_fixture("day_frozen", params={"day": SENT}, freeze_steps=["day_before"])
        SEEN.clear()
        assert replay(fixture).error is None
        assert SEEN["destination"] == date(2026, 12, 26)

    def test_a_default_is_text_and_reaches_the_hooks_as_a_date(self) -> None:
        class Defaults(RuntimeParams, total=False):
            day: Annotated[NotRequired[Optional[date]], Param(default=SENT)]

        made = pipeline("day_default", define_parameters=lambda s: params_from_typeddict(Defaults))
        assert make_params("day_default")["day"] == DAY
        assert make_params("day_default", day=None)["day"] is None
        # What the API, the console and the terminal read is what `str` with format= says.
        by_text = PipelineParameter("day", default=SENT, format="date").to_dict()
        assert made.to_dict()["parameters"] == [by_text]

    def test_a_date_given_to_another_pipeline_is_text(self) -> None:
        pipeline("day_child")
        for given in (DAY, ParamDate(2026, 12, 27), SENT):
            assert check_target("day_child", records=None, params={"day": given}) == {"day": SENT}
        assert check_runnable("day_child", {"day": SENT}).name == "day_child"


class TestTheValue:
    def test_what_is_computed_from_it_is_one_too(self) -> None:
        day = make_params(pipeline("day_value"), day=SENT)["day"]
        for made in (day - timedelta(days=1), day.replace(day=26), copy.deepcopy(day)):
            assert type(made) is ParamDate
        assert f"{day}" == str(day) == SENT and f"{day:%d/%m/%Y}" == "27/12/2026"
        assert (day == DAY, day - DAY) == (True, timedelta(0))
        assert to_json_safe({"day": day}) == {"day": SENT}

    def test_a_saved_job_holds_its_text(self) -> None:
        made = pipeline("day_saved")
        given = {"day": ParamDate(2026, 12, 27), "until": None, "n": 1}
        saved = without_objects(made, given)
        assert saved == {"day": SENT, "until": None, "n": 1}
        assert with_objects(made, saved) == given
        with pytest.raises(ValueError, match="'day' is declared a date and holds datetime"):
            without_objects(made, {"day": datetime(2026, 12, 27)})

    def test_it_is_written_as_text_wherever_it_is(self) -> None:
        day = ParamDate(2026, 12, 27)
        assert as_text({"a": [day, (1, day)], "b": {"c": day}, "d": 1}) == {
            "a": [SENT, (1, SENT)],
            "b": {"c": SENT},
            "d": 1,
        }
        # What holds none, or a date of the author's own, is not copied.
        for same in ([{"a": 1}], (DAY,), {"a": [DAY]}):
            assert as_text(same) is same


class OwnSource(BaseSource):
    """A source of the author's that keeps its arguments its own way."""

    def __init__(self, since: Any, body: Any) -> None:
        super().__init__({"since": since, "body": body})
        self.since = since

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        return [{"since": self.since, "is": type(self.since).__name__, "body": self.config["body"]}]

    def health_check(self) -> bool:
        return True


class TestSources:
    def test_a_source_gets_its_text_in_a_test_on_a_worker_and_in_a_step(self) -> None:
        def built(params: Any) -> BaseSource:
            return OwnSource(params["day"], body={"from": [params["day"]]})

        @transformation("day_lookup")
        def lookup(records: List[Any], runtime_params: Any) -> List[Any]:
            return [*records, *built(runtime_params).fetch(runtime_params)]

        made = pipeline(
            "day_own_source",
            define_source=lambda self, params: built(params),
            define_transformations=lambda self, records, params: [lookup],
        )
        body = {"from": [SENT]}
        main = {"since": SENT, "is": "str", "body": body}
        # In a step nothing rebuilds it: what it keeps beside its config is the date it was given.
        in_step = {"since": DAY, "is": "ParamDate", "body": body}
        assert run_pipeline("day_own_source", params={"day": SENT}).sent == [main, in_step]

        source = built(made.resolve({"day": SENT}).params)
        wire = json.loads(json.dumps(SourceFactory.serialize(source)))
        rebuilt = SourceFactory.from_descriptor(wire)
        assert run_job_records(rebuilt, made, {"day": SENT})[1] == [main, in_step]

    def test_an_own_source_is_tested_as_a_worker_rebuilds_it(self, mock_source: Any) -> None:
        class ReadsText(OwnSource):
            def __init__(self, since: Any, body: Any, last: Any) -> None:
                super().__init__(since, body)
                self.config["last"] = str(last)
                self.last = last
                self.since = date.fromisoformat(since) if isinstance(since, str) else since
                self.held = SimpleNamespace(body=body)

            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
                return [
                    {
                        "year": self.since.year,
                        "last": type(self.last).__name__,
                        "body": json.dumps(self.held.body),
                    }
                ]

        @transformation("day_looked_up")
        def looked_up(records: List[Any], runtime_params: Any) -> List[Any]:
            return [{**r, "found": OwnSource(1, 2).fetch(runtime_params)} for r in records]

        def jobs(self: Any, params: Any) -> Any:
            for _ in range(40):
                yield ReadsText(params["day"], {"from": params["day"]}, params["day"])

        pipeline(
            "day_reads_text",
            define_jobs=jobs,
            define_transformations=lambda self, records, params: [looked_up],
        )
        # Each lookup answered by the test: none is taken for a job's source that was rebuilt.
        mock_source(OwnSource, records=[{"stub": True}])
        rows = run_pipeline("day_reads_text", params={"day": SENT}).sent
        row = {
            "year": 2026,
            "last": "str",
            "body": json.dumps({"from": SENT}),
            "found": [{"data": {"stub": True}}],
        }
        assert rows == [row] * 40

    def test_a_sources_own_constructor_gets_the_date(self) -> None:
        class HasRegion(Protocol):
            region: str

        class ReadsTheDay(BaseSource, HasRegion):
            def __init__(self, day: date) -> None:
                super().__init__({"year": day.year, "days": [day]})

            def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
                return [self.config]

            def health_check(self) -> bool:
                return True

        source = ReadsTheDay(ParamDate(2026, 12, 27))
        assert source.fetch({}) == [{"year": 2026, "days": [SENT]}]

    def test_a_query_of_the_authors_own_is_bound_it(self) -> None:
        with create_engine("sqlite://").connect() as db:
            bound = db.execute(text("SELECT :day"), {"day": ParamDate(2026, 12, 27)}).scalar()
        assert bound == SENT

    def test_a_query_is_bound_its_text(self, tmp_path: Any) -> None:
        url = f"sqlite:///{tmp_path}/days.db"
        with create_engine(url).begin() as db:
            db.execute(text("CREATE TABLE orders (id INTEGER, day TEXT)"))
            db.execute(text("INSERT INTO orders VALUES (1, '2026-12-26'), (2, '2026-12-27')"))

        def source(self: Any, params: Any) -> Any:
            query = "SELECT id FROM orders WHERE day >= {{ day }} AND day >= :also"
            return sql_source(url, query, params={"also": params["day"]}, id_column="id")

        pipeline("day_sql", define_source=source)
        assert run_pipeline("day_sql", params={"day": SENT}).sent == [{"data": {"id": 2}}]

    def test_a_date_of_the_authors_own_is_bound_as_it_is(self) -> None:
        query = "SELECT 1 WHERE d >= {{ mine }} AND d >= {{ day }} AND d >= :also"
        source = cast(Any, sql_source("sqlite://", query, params={"also": DAY}))
        resolved = source.resolve_parameters({"mine": DAY, "day": ParamDate(2026, 12, 27)})
        bound = resolved["params"]
        assert bound.pop("also") is DAY
        assert sorted(map(repr, bound.values())) == sorted([repr(DAY), repr(SENT)])

    def test_a_planned_record_holds_its_text(self) -> None:
        def jobs(self: Any, params: Any) -> Any:
            yield [{"day": params["day"]}]

        planned = pipeline("day_records", define_jobs=jobs).resolve({"day": SENT})
        (rows,) = planned.jobs
        config = SourceFactory.serialize(StaticSource(rows))["config"]
        assert config == {"records": [{"day": SENT}]}


class TestAJob:
    def test_a_job_param_is_a_date_too(self) -> None:
        def jobs(self: Any, params: Any) -> Any:
            return [job([{"id": 1}], day=date(2026, 1, 2))]

        pipeline("day_job", define_jobs=jobs)
        assert run_pipeline("day_job", params={"day": SENT}).ok
        assert SEEN["destination"] == date(2026, 1, 2)

    def test_a_wrong_one_stops_the_planning(self) -> None:
        def jobs(self: Any, params: Any) -> Any:
            return [job([{"id": 1}], day=datetime(2026, 1, 2, 3))]

        pipeline("day_job_wrong", define_jobs=jobs)
        result = run_pipeline("day_job_wrong", params={"day": SENT})
        assert str(result.error).endswith("got a datetime object: use .date()")
        assert result.jobs == []

    async def test_text_that_is_no_day_fails_the_job_and_names_it(self) -> None:
        made = pipeline("day_old_job")
        with pytest.raises(
            ValueError, match="'day' must be a date as YYYY-MM-DD, got '27/12/2026'"
        ):
            await run_job_records_async(StaticSource([{"id": 1}]), made, {"day": "27/12/2026"})


class TestADeclaration:
    @pytest.mark.parametrize(
        ("annotation", "told"),
        [
            (Annotated[date, Param(format="date")], "D.day is a date already: leave out format="),
            (
                Annotated[date, Param(timezone="Asia/Jerusalem")],
                "D.day is a day: leave out timezone= and text_format=",
            ),
            (
                Annotated[date, Param(default=DAY)],
                'D.day: write the default as text, as "2026-12-27"',
            ),
            (
                Annotated[date, Param(default="today")],
                "D.day has a default that fails: Parameter 'day' must be a date as YYYY-MM-DD, "
                "got 'today'",
            ),
            (
                Annotated[date, Param(text_format="%d/%m")],
                "D.day is a day: leave out timezone= and text_format=",
            ),
            (
                List[date],
                "D.day is annotated List[datetime.date]: its dates reach the hooks as text. "
                "Take a list of str and read them in the pipeline.",
            ),
            (Union[date, int], None),
        ],
    )
    def test_a_wrong_one_says_what_to_write(self, annotation: Any, told: Optional[str]) -> None:
        declared: Any = TypedDict("D", {"day": annotation}, total=False)
        with pytest.raises((ValueError, TypeError)) as refused:
            params_from_typeddict(declared)
        assert str(refused.value) == told or (
            told is None and "list, dict, date or datetime" in str(refused.value)
        )

    def test_by_hand_it_is_text(self) -> None:
        by_hand = PipelineParameter("day", param_type=date)
        pipeline("day_by_hand", define_parameters=lambda self: [by_hand])
        with pytest.raises(InvalidParametersError) as refused:
            check_runnable("day_by_hand", {"day": SENT})
        assert str(refused.value).endswith(
            "Parameter 'day': a date is declared in the params type, day: date; "
            'here use str with format="date"'
        )

    @pytest.mark.parametrize("sent", ["2026-02-30", "27/12/2026", 5, datetime(2026, 12, 27)])
    def test_a_wrong_day_starts_no_run(self, sent: Any) -> None:
        pipeline("day_wrong")
        with pytest.raises(InvalidParametersError, match="'day' must be a date as YYYY-MM-DD"):
            check_runnable("day_wrong", {"day": sent})
