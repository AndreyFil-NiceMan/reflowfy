"""``Param(format=)`` in a scaffolded project: `reflowfy validate` lists wrong declarations,
and `reflowfy test` refuses a wrong day."""

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

HOOKS = """
from datetime import date, datetime

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline, Param, PipelineParameter, RuntimeParams, console_destination, mock_source
)


class Hooks(AbstractPipeline):
    abstract = True

    def define_source(self, runtime_params):
        return mock_source([{"id": 1}])

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
"""

FINE = HOOKS + """

class Fine(Hooks):
    name = "cli_dates_fine"

    def define_parameters(self):
        return [
            PipelineParameter("from_day", required=True, format="date"),
            PipelineParameter("since", format="datetime"),
        ]
"""

WRONG = HOOKS + """

class ByHand(Hooks):
    name = "cli_dates_by_hand"

    def define_parameters(self):
        return [
            PipelineParameter("a", format=date),
            PipelineParameter("b", param_type=int, format="date"),
            PipelineParameter("c", format="date", default=date(2026, 12, 27)),
            PipelineParameter("d", format="date", default=5),
            PipelineParameter("e", format="datetime", timezone="Israel Time"),
            PipelineParameter("f", format="date", timezone="UTC"),
            PipelineParameter("g", format="datetime", text_format="%H:%M"),
            PipelineParameter("h", format="datetime", timezone="UTC", text_format="HH:mm"),
            PipelineParameter("i", format="datetime", timezone="Asia/Tokyo", text_format="%HZ"),
        ]


class TypeParams(RuntimeParams, total=False):
    day: Annotated[NotRequired[str], Param(format="day")]


class ByType(AbstractPipeline[TypeParams]):
    name = "cli_dates_by_type"
    define_source = Hooks.define_source
    define_transformations = Hooks.define_transformations
    define_destination = Hooks.define_destination


class InternalParams(RuntimeParams, total=False):
    day: Annotated[str, Param(internal=True, format="date")]


class Internal(AbstractPipeline[InternalParams]):
    name = "cli_dates_internal"
    define_source = Hooks.define_source
    define_transformations = Hooks.define_transformations
    define_destination = Hooks.define_destination
"""


def test_validate_lists_every_wrong_declaration(project: Project) -> None:
    project.write_pipeline("cli_dates_fine", FINE)
    project.write_pipeline("cli_dates_wrong", WRONG)

    result = project.cli("validate", env=live_env())

    assert result.code == 1, str(result)
    out = " ".join(result.text.split())
    must = "must be a date as YYYY-MM-DD, got"
    by_hand = "pipeline 'cli_dates_by_hand' parameter"
    for told in (
        f"{by_hand} 'a': format= is \"datetime\", \"date\" or left out, got <class 'datetime.date'>",
        f"{by_hand} 'b': format=\"date\" is for a str parameter",
        f"{by_hand} 'c' has a default that fails: Parameter 'c' {must} a date object",
        f"{by_hand} 'd' has a default that fails: Parameter 'd' {must} int",
        f'{by_hand} \'e\': timezone= is a zone\'s name, as "Asia/Jerusalem" or "UTC", got',
        f"{by_hand} 'f': timezone= and text_format= are for format=\"datetime\"",
        f"{by_hand} 'g': text_format= needs timezone=, the zone it is written in",
        f"{by_hand} 'h': text_format= is written with %Y %m %d %H %M %S %f %z, as",
        f"{by_hand} 'i': text_format= ends in a fixed 'Z', which is wrong for Asia/Tokyo;",
        'TypeParams.day: format= is "datetime", "date" or left out, got \'day\'',
        "InternalParams.day: format= is for a parameter a caller gives, not for an internal key",
    ):
        assert told in out, f"{told}\n{result}"
    assert "✓ cli_dates_fine" in out

    tested = project.cli("test", "cli_dates_by_hand", "--no-input", env=live_env())
    assert tested.code == 1, str(tested)
    assert "Parameter 'b': format=\"date\" is for a str parameter" in " ".join(tested.text.split())


def test_a_wrong_day_stops_the_test_run(project: Project) -> None:
    project.write_pipeline("cli_dates_fine", FINE)
    given = ("test", "cli_dates_fine", "--no-input", "-p", "from_day=2026-12-27", "-p")

    fine = project.cli(*given, "since=2026-12-27T15:30:00Z", env=live_env())
    assert fine.code == 0, str(fine)
    empty = project.cli(*given, "since=", env=live_env())
    assert empty.code == 2, str(empty)
    assert "must be a date and time with a zone" in " ".join(empty.text.split())

    # Asked for, the day is asked again; the end of the input leaves the moment out.
    asked = project.cli(
        "test", "cli_dates_fine", input="2026-02-30\n2026-12-27\n\n", env=live_env()
    )
    assert asked.code == 0, str(asked)
    assert "date YYYY-MM-DD, required" in asked.text
    assert "got '2026-02-30'" in " ".join(asked.text.split())
