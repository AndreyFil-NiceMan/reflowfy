"""``Param(format=)`` in a scaffolded project: `reflowfy validate` lists wrong declarations,
and `reflowfy test` refuses a wrong day."""

import json

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

HOOKS = """
from datetime import date, datetime

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline, Param, PipelineParameter, RuntimeParams, ScheduledRun, console_destination,
    mock_source,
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


WRONG_OBJECTS = HOOKS + """

class ByHandObject(Hooks):
    name = "cli_dates_object"

    def define_parameters(self):
        return [PipelineParameter("since", param_type=datetime)]


def declared(name, annotation, **attributes):
    params = type("P", (RuntimeParams,), {"__annotations__": {"when": annotation}}, total=False)
    hooks = {"name": name, "_params_type": params, **attributes}
    type(name, (Hooks,), hooks)


declared("cli_dates_format", Annotated[datetime, Param(format="datetime")])
declared("cli_dates_zone", Annotated[datetime, Param(timezone="UTC")])
declared("cli_dates_default", Annotated[datetime, Param(default=datetime(2026, 1, 1))])
declared("cli_dates_day", Annotated[date, Param(timezone="UTC")])
declared("cli_dates_no_zone", datetime, timezone="Israel Time")
NIGHTLY = [ScheduledRun(name="nightly", cron="0 6 * * *", params={})]
declared("cli_cron_no_zone", str, timezone="Jerusalem", schedules=NIGHTLY)
"""


def test_validate_lists_every_wrong_object(project: Project) -> None:
    project.write_pipeline("cli_dates_objects", WRONG_OBJECTS)

    result = project.cli("validate", env=live_env())

    assert result.code == 1, str(result)
    out = " ".join(result.text.split())
    for told in (
        "'since': a datetime is declared in the params type, since: datetime; here use str with",
        "P.when is a datetime already: leave out format=; to write it another way:",
        'P.when: the zone of a datetime is set once, on the pipeline: timezone = "UTC"',
        'P.when: write the default as text, as "2026-01-01T00:00:00Z"',
        "P.when is a day: leave out timezone= and text_format=",
        'cli_dates_no_zone: timezone is a zone\'s name, as "Asia/Jerusalem" or "UTC", got',
        'cli_cron_no_zone: timezone is a zone\'s name, as "Asia/Jerusalem" or "UTC", got',
    ):
        assert told in out, f"{told}\n{result}"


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


WRITTEN = HOOKS + """
from reflowfy import start_pipeline, transformation

SHOP = {"timezone": "Asia/Jerusalem", "text_format": "%Y-%m-%d %H:%M"}


@transformation(per_record=True)
def add_clock(record, runtime_params):
    return {"got": runtime_params["since"], "kind": type(runtime_params["since"]).__name__}


@transformation(per_record=True)
def start_child(record, runtime_params):
    start_pipeline("cli_dates_child", params={"since": "2026-12-27T15:30:00Z"})
    return record


class Child(Hooks):
    name = "cli_dates_child"

    def define_parameters(self):
        return [PipelineParameter("since", required=True, format="datetime", **SHOP)]

    def define_transformations(self, records, runtime_params):
        return [add_clock]


class Parent(Child):
    name = "cli_dates_parent"

    def define_transformations(self, records, runtime_params):
        return [start_child, add_clock]
"""

OWN_TEST = """
from reflowfy.testing import make_params, run_pipeline

SINCE = {"since": "2026-12-27T15:30:00Z"}


def test_the_hooks_get_shop_time():
    (job,) = run_pipeline("cli_dates_child", params=SINCE, send=False).jobs
    assert job.records == [{"got": "2026-12-27 17:30", "kind": "str"}]
    assert make_params("cli_dates_child", **SINCE)["since"] == "2026-12-27 17:30"
"""


def test_a_moment_is_written_the_authors_way_in_every_kind_of_test(project: Project) -> None:
    project.write_pipeline("cli_dates_written", WRITTEN)
    given = ("test", "--no-input", "-p", "since=2026-12-27T15:30:00Z")

    # The child's run is one too.
    ran = project.cli(*given, "cli_dates_parent", env=live_env())
    assert ran.code == 0, str(ran)
    assert " ".join(ran.text.split()).count("2026-12-27 17:30") >= 2, str(ran)

    saved = project.cli(*given, "cli_dates_child", "--save-fixture", "f.json", env=live_env())
    assert saved.code == 0, str(saved)
    fixture = json.loads((project.path / "f.json").read_text())
    assert fixture["params"] == {"since": "2026-12-27T15:30:00Z"}
    replayed = project.cli("test", "cli_dates_child", "--fixture", "f.json", env=live_env())
    assert replayed.code == 0, str(replayed)

    project.write("tests/test_shop_time.py", OWN_TEST)
    own = project.pytest("tests/test_shop_time.py")
    assert own.code == 0, str(own)


ON_THE_CLOCK = HOOKS + """
from reflowfy import transformation


class SinceParams(RuntimeParams, total=False):
    since: Required[datetime]


@transformation(per_record=True)
def add_since(record, runtime_params):
    return {"got": str(runtime_params["since"])}


class Since(AbstractPipeline[SinceParams]):
    name = "cli_dates_since"
    define_source = Hooks.define_source
    define_destination = Hooks.define_destination

    def define_transformations(self, records, runtime_params):
        return [add_since]
"""


def test_a_time_is_typed_on_the_pipelines_clock(project: Project) -> None:
    project.write_pipeline("cli_dates_since", ON_THE_CLOCK)
    given = ("test", "cli_dates_since")

    flag = project.cli(*given, "-p", "since=2026-12-27 17:30:00", env=live_env())
    # Asked: asked again for a day alone, for no such day and for a time the clock shows twice.
    typed = "2026-12-27\n2026-02-30 10:00\n2026-10-25 01:30\n2026-10-25 01:30 +02:00\n"
    asked = project.cli(*given, input=typed, env=live_env())

    assert flag.code == 0 and "2026-12-27T17:30:00+02:00" in flag.text, str(flag)
    assert asked.code == 0 and "2026-10-25T01:30:00+02:00" in asked.text, str(asked)
    out = " ".join(asked.text.split())
    assert "date and time in Asia/Jerusalem, as 2026-12-27 17:30:00, required" in out
    assert "write 2026-10-25T01:30:00+03:00 or 2026-10-25T01:30:00+02:00" in out
