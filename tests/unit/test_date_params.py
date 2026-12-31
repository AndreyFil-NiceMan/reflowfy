"""``Param(format="date" | "datetime")``: a text parameter that is a day or a moment."""

import json
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Literal, Optional, cast

import pytest
from fastapi import FastAPI
from typer.testing import CliRunner
from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    Param,
    PipelineParameter,
    RuntimeParams,
    console_destination,
    mock_source,
    pipeline_registry,
)
from reflowfy.api.routes import create_pipeline_routes
from reflowfy.cli.commands import test as test_mod
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.core import pipeline_discovery
from reflowfy.core.abstract_pipeline import params_from_typeddict

DAY = PipelineParameter("from_day", format="date")
MOMENT = PipelineParameter("since", format="datetime")
A_DAY = "Parameter 'from_day' must be a date as YYYY-MM-DD, got "
A_MOMENT = "Parameter 'since' must be a date and time with a zone, as 2026-12-27T15:30:00Z, got "


@pytest.fixture(autouse=True)
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only this test's pipelines and problems, and nothing loaded from disk."""
    for held in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, held, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", lambda *a, **k: 0)
    monkeypatch.setattr(console, "_width", 250)


class DateParams(RuntimeParams, total=False):
    from_day: Required[Annotated[str, Param("First day", format="date")]]
    since: Annotated[NotRequired[Optional[str]], Param("Updated from", format="datetime")]


class Hooks(AbstractPipeline[Any]):
    abstract = True

    def define_source(self, runtime_params: Any) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> List[Any]:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


def by_hand(name: str, *parameters: PipelineParameter) -> AbstractPipeline[Any]:
    type("ByHand", (Hooks,), {"name": name, "define_parameters": lambda self: list(parameters)})
    return pipeline_registry.get(name)


class TestAValue:
    @pytest.mark.parametrize("value", ["2026-12-27", "2028-02-29", "0001-01-01"])
    def test_a_day_is_taken(self, value: str) -> None:
        assert DAY.validate(value) is None

    @pytest.mark.parametrize(
        "value",
        [
            "2026-12-27T15:30:00Z",
            "2026-12-27T15:30:00+02:00",
            "2026-12-27T15:30:00.000Z",
            datetime(2026, 12, 27, 15, 30, 0, 123456, tzinfo=timezone.utc).isoformat(),
        ],
    )
    def test_a_moment_is_taken(self, value: str) -> None:
        assert MOMENT.validate(value) is None

    @pytest.mark.parametrize(
        "value",
        [
            "",
            "27/12/2026",
            "2026-02-30",
            "20261227",
            "2026-1-5",
            "2026-W52-7",
            "2026-12-27T10:00",
            "2026-12-27\n",
            "٢٠٢٦-12-27",
        ],
    )
    def test_anything_else_is_no_day(self, value: str) -> None:
        assert DAY.validate(value) == A_DAY + repr(value)

    @pytest.mark.parametrize(
        "value",
        [
            "",
            "2026-12-27",
            "2026-12-27 15:30:00",
            "2026-12-27T15:30Z",
            "2026-12-27T15:30:00",
            "2026-12-27T24:00:00Z",
            "2026-02-30T15:30:00Z",
            "2026-12-27T15:30:00+0200",
            "2026-12-27T15:30:00+15:00",
            "now-1d",
        ],
    )
    def test_anything_else_is_no_moment(self, value: str) -> None:
        assert MOMENT.validate(value) == A_MOMENT + repr(value)

    def test_a_date_object_is_told_what_to_do(self) -> None:
        assert DAY.validate(date.today()) == A_DAY + "a date object: use .isoformat()"
        assert MOMENT.validate(datetime.now()) == A_MOMENT + "a datetime object: use .isoformat()"
        assert DAY.validate(5) == A_DAY + "int"

    def test_left_out_is_as_for_every_parameter(self) -> None:
        assert DAY.validate(None) is None
        required = PipelineParameter("from_day", required=True, format="date")
        assert required.validate(None) == "Missing required parameter: from_day"

    def test_a_credentials_value_is_not_quoted(self) -> None:
        wrong = PipelineParameter("api_token", format="date").validate("s3cret")
        assert wrong is not None and "'***'" in wrong and "s3cret" not in wrong


def declared(annotation: Any) -> List[PipelineParameter]:
    params_type: Any = TypedDict("DayParams", {"from_day": annotation}, total=False)
    return params_from_typeddict(params_type)


class TestADeclaration:
    @pytest.mark.parametrize(
        ("annotation", "told"),
        [
            (
                Annotated[str, Param(format=cast(Any, "day"))],
                'DayParams.from_day: format= is "datetime", "date" or left out, got \'day\'',
            ),
            (
                Annotated[int, Param(format="date")],
                'DayParams.from_day: format="date" is for a str parameter',
            ),
            (
                Annotated[Literal["2026-12-27"], Param(format="date")],
                'DayParams.from_day: format="date" is for a str parameter',
            ),
            (
                Annotated[Any, Param(internal=True, format="date")],
                "DayParams.from_day: format= is for a parameter a caller gives, "
                "not for an internal key",
            ),
            (
                Annotated[str, Param(format="date", default="today")],
                f"DayParams.from_day has a default that fails: {A_DAY}'today'",
            ),
        ],
    )
    def test_a_wrong_one_in_a_params_type_is_refused(self, annotation: Any, told: str) -> None:
        with pytest.raises(ValueError) as refused:
            declared(annotation)
        assert str(refused.value) == told

    @pytest.mark.parametrize(
        ("parameter", "told"),
        [
            (
                PipelineParameter("d", format=cast(Any, date)),
                'format= is "datetime", "date" or left out, got <class \'datetime.date\'>',
            ),
            (
                PipelineParameter("d", format=cast(Any, ["date"])),
                'format= is "datetime", "date" or left out, got [\'date\']',
            ),
            (
                PipelineParameter("d", param_type=int, format="date"),
                'format="date" is for a str parameter',
            ),
        ],
    )
    def test_a_wrong_hand_written_one_stops_only_its_own_runs(
        self, parameter: PipelineParameter, told: str
    ) -> None:
        wrong = by_hand("dates_wrong", parameter)
        fine = by_hand("dates_fine", PipelineParameter("d", format="date"))

        # Refused with the parameter given or left out, and listed for `reflowfy validate`.
        for given in ({}, {"d": "2026-12-27"}):
            assert wrong.validate_parameters(given) == [f"Parameter 'd': {told}"]
        assert pipeline_discovery.project_problems() == [
            f"pipeline 'dates_wrong' parameter 'd': {told}"
        ]
        # The pipeline list and the API's document are made, with the other pipeline whole.
        assert "format" not in wrong.to_dict()["parameters"][0]
        api = FastAPI()
        for pipeline in (wrong, fine):
            create_pipeline_routes(api, pipeline, None)
        json.dumps(api.openapi())
        assert fine.validate_parameters({"d": "2026-12-27"}) == []

    def test_a_hand_written_default_is_checked_too(self) -> None:
        by_hand("dates_default", PipelineParameter("from_day", format="date", default="today"))
        assert pipeline_discovery.project_problems() == [
            "pipeline 'dates_default' parameter 'from_day' has a default that fails: "
            f"{A_DAY}'today'"
        ]

    def test_without_a_format_nothing_is_said(self) -> None:
        # As before: a hand-written default is not checked until a run.
        made = by_hand("dates_none", PipelineParameter("n", param_type=int, default="x"))
        assert pipeline_discovery.project_problems() == []
        assert made.validate_parameters({"n": 1}) == []


def test_the_api_says_the_format() -> None:
    pipeline = by_hand("dates_api", *params_from_typeddict(DateParams))
    assert {p["name"]: (p["type"], p["format"]) for p in pipeline.to_dict()["parameters"]} == {
        "from_day": ("string", "date"),
        "since": ("string", "date-time"),
    }
    api = FastAPI()
    create_pipeline_routes(api, pipeline, None)
    route = api.openapi()["paths"]["/pipelines/dates_api/run"]["post"]
    schemas: Dict[str, Any] = {p["name"]: p["schema"] for p in route["parameters"]}
    assert schemas["from_day"]["format"] == "date" and schemas["since"]["format"] == "date-time"
    assert "format" not in schemas["mode"]


class TestInATerminal:
    @pytest.fixture(autouse=True)
    def quiet_logging(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(test_mod, "setup_logging", lambda *a, **k: None, raising=False)

    def run(self, *args: str, typed: Optional[str] = None) -> Any:
        by_hand("dates_cli", *params_from_typeddict(DateParams))
        return CliRunner().invoke(app, ["test", "dates_cli", "--dry-run", *args], input=typed)

    def test_it_shows_the_format_and_asks_again(self) -> None:
        result = self.run(typed="2026-02-30\n2026-12-27\n\n")
        assert result.exit_code == 0, result.output
        assert "date YYYY-MM-DD, required" in result.output
        assert "date and time, as 2026-12-27T15:30:00Z" in result.output
        assert f"{A_DAY}'2026-02-30' — try again" in result.output

    def test_a_pipeline_whose_runs_are_all_refused_is_not_tested(self) -> None:
        # It passed here, and every run of it was then refused.
        by_hand("dates_cli_wrong", PipelineParameter("d", format="date", default="today"))
        result = CliRunner().invoke(app, ["test", "dates_cli_wrong", "--no-input", "--dry-run"])
        assert result.exit_code == 1, result.output
        assert "Parameter 'd' has a default that fails" in result.output

    @pytest.mark.parametrize("value", ["yesterday", ""])
    def test_a_wrong_or_empty_flag_is_refused(self, value: str) -> None:
        # Empty text is let through for an optional text parameter; it is no moment.
        result = self.run("--no-input", "-p", "from_day=2026-12-27", "-p", f"since={value}")
        assert result.exit_code == 2, result.output
        assert f"--param since: {A_MOMENT}{value!r}" in result.output

    def test_an_empty_optional_text_is_still_let_through(self) -> None:
        by_hand("dates_cli_text", PipelineParameter("note"))
        result = CliRunner().invoke(app, ["test", "dates_cli_text", "--dry-run", "-p", "note="])
        assert result.exit_code == 0, result.output

    def since(self, *args: str, typed: Optional[str] = None, zone: Optional[str] = None) -> Any:
        given = {} if zone is None else {"timezone": zone}
        params = TypedDict("Since", {"since": datetime}, total=False)
        by_hand("dates_since", *params_from_typeddict(params, **given))
        return CliRunner().invoke(app, ["test", "dates_since", "--dry-run", *args], input=typed)

    @pytest.mark.parametrize(
        "zone, typed, taken",
        [
            (None, "2026-12-27 17:30:00", "2026-12-27T17:30:00+02:00"),
            (None, "2026-07-01T17:30", "2026-07-01T17:30:00+03:00"),
            ("America/New_York", "2026-12-27 17:30", "2026-12-27T17:30:00-05:00"),
            ("UTC", "2026-12-27 17:30", "2026-12-27T17:30:00+00:00"),
            (None, "2026-12-27T15:30:00Z", "2026-12-27T15:30:00Z"),
            (None, "2026-10-25 01:30 +02:00", "2026-10-25T01:30:00+02:00"),
            (None, "2026-12-27 15:30:00Z", "2026-12-27T15:30:00Z"),
        ],
    )
    def test_a_time_without_a_zone_is_on_the_pipelines_clock(
        self, zone: Optional[str], typed: str, taken: str
    ) -> None:
        flag = self.since("-p", f"since={typed}", zone=zone)
        asked = self.since(typed=f"{typed}\n", zone=zone)
        for result in (flag, asked):
            assert result.exit_code == 0, result.output
            assert f"Params: {{'since': '{taken}'}}" in result.output
        assert (
            f"date and time in {zone or 'Asia/Jerusalem'}, as 2026-12-27 17:30:00" in asked.output
        )

    @pytest.mark.parametrize(
        "typed, told",
        [
            (
                "2026-10-25 01:30",
                "write 2026-10-25T01:30:00+03:00 or 2026-10-25T01:30:00+02:00",
            ),  # twice
            (
                "2026-03-27 02:30",
                "write 2026-03-27T02:30:00+02:00 or 2026-03-27T02:30:00+03:00",
            ),  # never
            ("2026-02-30 10:00", "in Asia/Jerusalem, as 2026-12-27 17:30:00, got '2026-02-30"),
            ("2026-12-27", "in Asia/Jerusalem, as 2026-12-27 17:30:00, got '2026-12-27'"),
        ],
    )
    def test_a_time_that_is_no_one_moment_there_is_refused(self, typed: str, told: str) -> None:
        result = self.since("--no-input", "-p", f"since={typed}")
        assert result.exit_code == 2, result.output
        assert told in result.output
