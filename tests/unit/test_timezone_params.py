"""``Param(format="datetime", timezone=)``: the hooks get a moment on the pipeline's own clock."""

from typing import Any, Callable, Dict, List, Optional, cast

import pytest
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
from reflowfy.core.pipeline_starts import check_target
from reflowfy.reflow_manager.start import InvalidParametersError, check_runnable
from reflowfy.testing import make_params, record_fixture, run_pipeline
from reflowfy.testing.fixtures import replay

SENT = "2026-12-27T15:30:00Z"
THERE = "2026-12-27T17:30:00+02:00"
ISRAEL = "Asia/Jerusalem"


def moment(zone: Any = ISRAEL, **options: Any) -> PipelineParameter:
    return PipelineParameter("since", format="datetime", timezone=zone, **options)


@pytest.fixture(autouse=True)
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only this test's pipelines and problems, and nothing loaded from disk."""
    for held in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, held, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", lambda *a, **k: 0)
    monkeypatch.setattr(test_mod, "setup_logging", lambda *a, **k: None, raising=False)
    monkeypatch.setattr(console, "_width", 250)


class TestTheMoment:
    @pytest.mark.parametrize(
        ("zone", "sent", "got"),
        [
            (ISRAEL, SENT, THERE),
            (ISRAEL, "2026-07-01T14:30:00Z", "2026-07-01T17:30:00+03:00"),
            (ISRAEL, "2026-12-27T21:00:00+05:30", THERE),
            # Summer time starts (02:00 is 03:00) and ends (01:30 comes twice).
            (ISRAEL, "2026-03-26T23:59:59Z", "2026-03-27T01:59:59+02:00"),
            (ISRAEL, "2026-03-27T00:00:00Z", "2026-03-27T03:00:00+03:00"),
            (ISRAEL, "2026-10-24T22:30:00Z", "2026-10-25T01:30:00+03:00"),
            (ISRAEL, "2026-10-24T23:30:00Z", "2026-10-25T01:30:00+02:00"),
            (ISRAEL, "2026-12-27T15:30:00.1Z", "2026-12-27T17:30:00.1+02:00"),
            (ISRAEL, "2026-12-27T15:30:00.123456789Z", "2026-12-27T17:30:00.123456789+02:00"),
            ("America/St_Johns", SENT, "2026-12-27T12:00:00-03:30"),
            ("UTC", THERE, SENT),
            ("UTC", "0001-01-01T00:00:00Z", "0001-01-01T00:00:00Z"),
            ("Europe/London", SENT, "2026-12-27T15:30:00+00:00"),
            (None, SENT, SENT),
            (None, THERE, THERE),
        ],
    )
    def test_the_hooks_get_it_in_the_zone(self, zone: Optional[str], sent: str, got: str) -> None:
        parameter = moment(zone)
        assert parameter.validate(sent) is None
        assert parameter.for_hooks(sent) == got
        # Some ways to run a pipeline come through twice.
        assert parameter.for_hooks(got) == got and parameter.validate(got) is None

    @pytest.mark.parametrize(
        "sent",
        [
            "9999-12-31T23:59:59Z",  # the year 10000 there
            "0001-01-01T00:00:00+05:00",  # the year 0 in UTC
            "1900-01-01T00:00:00Z",  # +02:20:40 there
        ],
    )
    def test_one_that_cannot_be_written_there_is_refused(self, sent: str) -> None:
        told = f"Parameter 'since' cannot be written in Asia/Jerusalem time, got '{sent}'"
        assert moment().validate(sent) == told
        assert moment().for_hooks(sent) == sent
        assert moment(None).validate(sent) is None

    def test_a_wrong_value_is_left_for_the_check(self) -> None:
        for wrong in ("2026-12-27 17:30:00", 5, None):
            assert moment().for_hooks(wrong) == wrong
        refused = moment().validate("2026-12-27 17:30:00")
        assert refused is not None and "must be a date and time with a zone" in refused


NOT_A_ZONE = 'timezone= is a zone\'s name, as "Asia/Jerusalem" or "UTC", got '


class TestADeclaration:
    @pytest.mark.parametrize("zone", ["Israel Time", "", "+02:00", "localtime", "America", 2])
    def test_a_zone_nobody_knows_is_refused(self, zone: Any) -> None:
        told = f"{NOT_A_ZONE}{zone!r}"
        params_type: Any = zone_params(Annotated[str, Param(format="datetime", timezone=zone)])
        with pytest.raises(ValueError) as refused:
            params_from_typeddict(params_type)
        assert str(refused.value) == f"ZoneParams.since: {told}"
        # By hand: only its own runs, and nothing raises.
        wrong = by_hand("zone_wrong", moment(zone))
        assert pipeline_discovery.project_problems() == [
            f"pipeline 'zone_wrong' parameter 'since': {told}"
        ]
        assert "timezone" not in wrong.to_dict()["parameters"][0]
        with pytest.raises(InvalidParametersError, match="is a zone's name"):
            check_runnable("zone_wrong", {"since": SENT})

    @pytest.mark.parametrize("format", [None, "date"])
    def test_it_is_for_a_moment_only(self, format: Any) -> None:
        with pytest.raises(ValueError) as refused:
            params_from_typeddict(
                zone_params(Annotated[str, Param(format=format, timezone=ISRAEL)])
            )
        assert (
            str(refused.value)
            == 'ZoneParams.since: timezone= and text_format= are for format="datetime"'
        )

    def test_it_is_not_for_an_internal_key(self) -> None:
        with pytest.raises(ValueError) as refused:
            params_from_typeddict(
                zone_params(Annotated[str, Param(internal=True, timezone=ISRAEL)])
            )
        assert str(refused.value).startswith("ZoneParams.since: timezone= is for a parameter")


def zone_params(annotation: Any) -> Any:
    return cast(Any, TypedDict("ZoneParams", {"since": annotation}, total=False))


SEEN: Dict[str, Any] = {}


class Hooks(AbstractPipeline[Any]):
    """Keeps what each hook got."""

    abstract = True

    def validate_parameters(self, runtime_params: Any) -> List[str]:
        SEEN["check"] = runtime_params.get("since")
        return super().validate_parameters(runtime_params)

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
    pipeline_registry.get(name).resolve({"since": SENT})


def _toolkit(name: str) -> None:
    run_pipeline(name, params={"since": SENT}, send=False)


def _fixture(name: str) -> None:
    fixture = record_fixture(name, params={"since": SENT})
    SEEN.clear()
    replay(fixture)


def _terminal(name: str) -> None:
    result = CliRunner().invoke(
        app, ["test", name, "--no-input", "--dry-run", "-p", f"since={SENT}"]
    )
    assert result.exit_code == 0, result.output


class TestEveryWayIn:
    @pytest.mark.parametrize("run", [_plan, _toolkit, _fixture, _terminal])
    def test_every_hook_gets_the_same_text(self, run: Callable[[str], None]) -> None:
        by_hand("zone_ways", moment(required=True))
        SEEN.clear()
        run("zone_ways")
        assert set(SEEN.values()) == {THERE}, SEEN
        assert len(SEEN) >= 2  # planning runs no step, a replay builds no source

    def test_a_default_is_given_in_the_zone_too(self) -> None:
        pipeline = by_hand("zone_default", moment(default=SENT))
        assert make_params("zone_default")["since"] == THERE
        # Shown as it was written: the console sends it back.
        shown = pipeline.to_dict()["parameters"][0]
        assert (shown["default"], shown["timezone"]) == (SENT, ISRAEL)
        assert by_hand("zone_left_out", moment()).apply_defaults({}) == {}

    def test_a_parent_can_hand_its_moment_to_a_pipeline_in_another_zone(self) -> None:
        child = by_hand("zone_child", moment("UTC"))
        # The start keeps what was given; the child's own run gives it in the child's zone.
        given = check_target("zone_child", records=None, params={"since": THERE})
        assert given == {"since": THERE}
        assert child.resolve(given).params["since"] == SENT

    def test_a_params_type_declares_it(self) -> None:
        class SinceParams(RuntimeParams, total=False):
            since: Required[Annotated[str, Param(format="datetime", timezone=ISRAEL)]]

        (parameter,) = params_from_typeddict(SinceParams)
        assert parameter.timezone == ISRAEL and parameter.for_hooks(SENT) == THERE
