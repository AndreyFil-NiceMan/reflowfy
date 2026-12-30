"""``Param(format="datetime", timezone=, text_format=)``: the hooks get a moment written the way
the author's database or API writes it, and nobody else's text is taken for one."""

from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from typer.testing import CliRunner
from typing_extensions import Annotated, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    Param,
    PipelineParameter,
    RuntimeParams,
    console_destination,
    mock_source,
    pipeline_registry,
)
from reflowfy.cli.commands import test as test_mod
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.core import pipeline_discovery
from reflowfy.core.abstract_pipeline import params_from_typeddict
from reflowfy.core.literal import LiteralStr
from reflowfy.core.pipeline_starts import PipelineStartError, check_target
from reflowfy.reflow_manager import lifecycle
from reflowfy.reflow_manager.start import InvalidParametersError, check_runnable
from reflowfy.store.models import Base, Execution
from reflowfy.testing import make_params, record_fixture, run_pipeline
from reflowfy.testing.fixtures import replay

SENT = "2026-12-27T15:30:00Z"
ISRAEL = "Asia/Jerusalem"
SHOP = "%Y-%m-%d %H:%M:%S"
THERE = "2026-12-27 17:30:00"


def moment(text_format: Any = SHOP, zone: Any = ISRAEL, **options: Any) -> PipelineParameter:
    return PipelineParameter(
        "since", format="datetime", timezone=zone, text_format=text_format, **options
    )


@pytest.fixture(autouse=True)
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only this test's pipelines and problems, and nothing loaded from disk."""
    for held in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, held, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", lambda *a, **k: 0)
    monkeypatch.setattr(test_mod, "setup_logging", lambda *a, **k: None, raising=False)
    monkeypatch.setattr(console, "_width", 250)


class TestTheText:
    @pytest.mark.parametrize(
        ("text_format", "sent", "got"),
        [
            (SHOP, SENT, THERE),
            (SHOP, "2026-07-01T14:30:00Z", "2026-07-01 17:30:00"),
            (SHOP, "2026-12-27T21:00:00+05:30", THERE),
            (SHOP, "2026-03-27T00:00:00Z", "2026-03-27 03:00:00"),  # summer time starts
            ("%d/%m/%Y", "2026-12-27T22:30:00Z", "28/12/2026"),
            ("%Y%m%d%H%M%S", SENT, "20261227173000"),
            ("%Y-%m-%dT%H:%M:%S%z", SENT, "2026-12-27T17:30:00+0200"),
            ("%H:%M:%S.%f", SENT, "17:30:00.000000"),
            ("%H:%M:%S.%f", "2026-12-27T15:30:00.1Z", "17:30:00.100000"),
            ("%H:%M:%S.%f", "2026-12-27T15:30:00.123456789Z", "17:30:00.123456"),
            ("100%% at %H, %%z", SENT, "100% at 17, %z"),
            # Always four digits, and no offset in seconds where none is written.
            ("%Y", "0001-01-02T00:00:00Z", "0001"),
            (SHOP, "1900-01-01T00:00:00Z", "1900-01-01 02:20:40"),
        ],
    )
    def test_the_hooks_get_it_written_that_way(self, text_format: str, sent: str, got: str) -> None:
        parameter = moment(text_format)
        assert parameter.validate(sent) is None
        written = parameter.for_hooks(sent)
        assert written == got
        # Some ways to run a pipeline come through twice.
        assert parameter.for_hooks(written) == got and parameter.validate(written) is None

    def test_utc_can_end_in_a_z(self) -> None:
        assert moment("%Y-%m-%dT%H:%MZ", "UTC").for_hooks(SENT) == "2026-12-27T15:30Z"
        assert moment("%H:%M+00:00", "UTC").for_hooks(SENT) == "15:30+00:00"

    def test_a_number_at_the_end_is_no_zone(self) -> None:
        assert moment("%d-%m-2026").for_hooks(SENT) == "27-12-2026"
        assert moment("%Y-%m-%d-%H-%M-00").for_hooks(SENT) == "2026-12-27-17-30-00"

    @pytest.mark.parametrize("text", [THERE, "27/12/2026", "2026-12-27T17:30:00"])
    def test_a_callers_own_text_in_that_way_is_refused(self, text: str) -> None:
        assert moment().for_hooks(text) == text
        refused = moment().validate(text)
        assert refused is not None and "must be a date and time with a zone" in refused

    @pytest.mark.parametrize(
        ("text_format", "sent"),
        [(SHOP, "9999-12-31T23:59:59Z"), ("%H:%M%z", "1900-01-01T00:00:00Z")],
    )
    def test_one_that_cannot_be_written_there_is_refused(self, text_format: str, sent: str) -> None:
        told = f"Parameter 'since' cannot be written in Asia/Jerusalem time, got '{sent}'"
        assert moment(text_format).validate(sent) == told


CODES = 'text_format= is written with %Y %m %d %H %M %S %f %z, as "%Y-%m-%d %H:%M:%S", got '
FIXED = "text_format= ends in a fixed {!r}, which is wrong for {}; "
FIXED += 'write %z, or timezone="UTC" for a Z'


class TestADeclaration:
    @pytest.mark.parametrize(
        ("options", "told"),
        [
            *(
                ({"text_format": wrong}, CODES + repr(wrong))
                for wrong in ("yyyy-MM-dd", "%B", "", "%Y %", "100%%", "%-d", 5)
            ),
            ({"text_format": "%H:%MZ"}, FIXED.format("Z", ISRAEL)),
            *(
                ({"text_format": f"%H:%M{before}{offset}"}, FIXED.format(offset, ISRAEL))
                for before in ("", ":%S", " ", ":00.000")
                for offset in ("+02:00", "-05:00", "+0200", "-0500", "+02")
            ),
            ({"text_format": "%H:%M+0200", "zone": "UTC"}, FIXED.format("+0200", "UTC")),
            ({"zone": None}, "text_format= needs timezone=, the zone it is written in"),
        ],
    )
    def test_a_wrong_one_says_what_to_write(self, options: Dict[str, Any], told: str) -> None:
        wrong = moment(**options)
        marker = Param(format="datetime", timezone=wrong.timezone, text_format=wrong.text_format)
        with pytest.raises(ValueError) as refused:
            params_from_typeddict(shop_params(Annotated[str, marker]))
        assert str(refused.value) == f"ShopParams.since: {told}"
        # By hand: only its own runs, and nothing raises.
        listed = by_hand("text_wrong", wrong)
        assert pipeline_discovery.project_problems() == [
            f"pipeline 'text_wrong' parameter 'since': {told}"
        ]
        assert "text_format" not in listed.to_dict()["parameters"][0]
        with pytest.raises(InvalidParametersError, match="text_format="):
            check_runnable("text_wrong", {"since": SENT})

    def test_it_is_for_a_moment_a_caller_gives(self) -> None:
        for marker, told in (
            (Param(format="date", text_format=SHOP), "timezone= and text_format= are for"),
            (Param(text_format=SHOP), "timezone= and text_format= are for"),
            (Param(internal=True, text_format=SHOP), "text_format= is for a parameter a caller"),
        ):
            with pytest.raises(ValueError, match=told):
                params_from_typeddict(shop_params(Annotated[str, marker]))

    def test_a_way_to_write_it_given_as_format_is_sent_to_text_format(self) -> None:
        for wrong, end in ((SHOP, "; for the way it is written: text_format="), ("day", "")):
            for zone in (None, ISRAEL):
                options: Dict[str, Any] = {"format": wrong, "timezone": zone}
                parameter = PipelineParameter("since", **options)
                told = f'since: format= is "datetime", "date" or left out, got {wrong!r}{end}'
                assert parameter.problem("since") == told


def shop_params(annotation: Any) -> Any:
    declared: Any = TypedDict("ShopParams", {"since": annotation}, total=False)
    return declared


SEEN: Dict[str, Any] = {}


class Hooks(AbstractPipeline[Any]):
    """Keeps what each hook got."""

    abstract = True

    def define_source(self, runtime_params: Any) -> Any:
        SEEN["source"] = runtime_params.get("since")
        return mock_source([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> List[Any]:
        SEEN["steps"] = runtime_params.get("since")
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        SEEN["destination"] = runtime_params.get("since")
        return console_destination()


def by_hand(name: str, *parameters: PipelineParameter) -> AbstractPipeline[Any]:
    type("ByHand", (Hooks,), {"name": name, "define_parameters": lambda self: list(parameters)})
    return pipeline_registry.get(name)


def _plan(name: str) -> None:
    SEEN["plan"] = pipeline_registry.get(name).resolve({"since": SENT}).params["since"]


def _toolkit(name: str) -> None:
    run_pipeline(name, params={"since": SENT}, send=False)


def _params_for_a_test(name: str) -> None:
    SEEN["made"] = make_params(name, since=SENT)["since"]


def _fixture(name: str) -> None:
    fixture = record_fixture(name, params={"since": SENT})
    assert fixture.params == {"since": SENT}
    SEEN.clear()
    replay(fixture)


def _terminal(name: str) -> None:
    result = CliRunner().invoke(
        app, ["test", name, "--no-input", "--dry-run", "-p", f"since={SENT}"]
    )
    assert result.exit_code == 0, result.output


class TestEveryWayIn:
    @pytest.mark.parametrize("run", [_plan, _toolkit, _params_for_a_test, _fixture, _terminal])
    def test_every_hook_gets_plain_text(self, run: Callable[[str], None]) -> None:
        by_hand("text_ways", moment(required=True))
        SEEN.clear()
        run("text_ways")
        assert SEEN and {(type(seen), seen) for seen in SEEN.values()} == {(str, THERE)}

    def test_a_default_is_written_that_way_too(self) -> None:
        pipeline = by_hand("text_default", moment(default=SENT))
        assert make_params("text_default")["since"] == THERE
        assert type(pipeline.describe_params()["since"]) is str
        assert record_fixture("text_default").params == {"since": SENT}
        shown = pipeline.to_dict()["parameters"][0]
        assert (shown["default"], shown["timezone"], shown["text_format"]) == (SENT, ISRAEL, SHOP)

    def test_text_that_looks_like_a_template_is_none(self) -> None:
        pipeline = by_hand("text_braces", moment("{{ %H }}"))
        written = pipeline.resolve({"since": SENT}).params["since"]
        assert written == "{{ 17 }}" and type(written) is LiteralStr

    @pytest.mark.parametrize(
        "child",
        [
            moment(),
            moment(zone="UTC"),
            moment("%d/%m/%Y"),
            PipelineParameter("since", format="datetime"),
        ],
    )
    def test_what_a_step_got_is_not_taken_by_another_pipeline(self, child: Any) -> None:
        got = by_hand("text_parent", moment()).resolve({"since": SENT}).params
        by_hand("text_child", child)
        with pytest.raises(PipelineStartError, match="must be a date and time with a zone"):
            check_target("text_child", records=None, params=got)

    def test_nor_is_what_an_end_of_run_hook_got(self, tmp_path: Path) -> None:
        class Ends(Hooks):
            name = "text_ends"

            def define_parameters(self) -> List[PipelineParameter]:
                return [moment()]

            def on_execution_complete(self, summary: Any, runtime_params: Any) -> None:
                SEEN["end"] = runtime_params["since"]
                lifecycle.run_pipeline("text_child", {"since": runtime_params["since"]})

        by_hand("text_child", moment(zone="America/New_York"))
        engine = create_engine(f"sqlite:///{tmp_path}/runs.db")
        Base.metadata.create_all(engine)
        now = datetime(2026, 12, 27)
        with Session(engine) as db:
            row = Execution(execution_id="e", pipeline_name="text_ends", created_at=now)
            row.state, row.completed_at, row.runtime_params = "completed", now, {"since": SENT}
            db.add(row)
            db.commit()
            assert lifecycle.fire_execution_hooks(engine, "e") is True
            db.refresh(row)
            assert (type(SEEN["end"]), SEEN["end"]) == (str, THERE)
            assert "must be a date and time with a zone" in str(row.hook_error)
        engine.dispose()

    def test_a_params_type_declares_it(self) -> None:
        class SinceParams(RuntimeParams, total=False):
            since: Required[
                Annotated[str, Param(format="datetime", timezone=ISRAEL, text_format=SHOP)]
            ]

        (parameter,) = params_from_typeddict(SinceParams)
        assert parameter.text_format == SHOP and parameter.for_hooks(SENT) == THERE
