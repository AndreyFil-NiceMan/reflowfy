"""Params and planning errors say what is wrong, where it is written.

- broken JSON for a list parameter is no longer split at its commas;
- a PushPipeline's ``records_per_job`` is checked at class definition;
- an option typo names the option it was meant to be, a missing one lists what the step
  takes;
- ``define_source`` returning a list of record dicts names ``define_source`` and
  ``mock_source``, not ``define_jobs``;
- ``plan_slices``'s message carries no ``[records]`` (Rich markup ate it in the CLI).
"""

import re
from typing import Any, Dict, List

import pytest

from reflowfy import (
    AbstractPipeline,
    PipelineError,
    PushPipeline,
    RuntimeParams,
    console_destination,
    destination,
    job,
    mock_source,
    transformation,
)
from reflowfy.core.abstract_pipeline import PipelineParameter, parse_object_list
from reflowfy.core.options import option_binder
from reflowfy.execution.job_runner import plan_slices
from reflowfy.testing import CaptureDestination
from testing_support import isolated_registry


@pytest.fixture(autouse=True)
def registry() -> Any:
    with isolated_registry():
        yield


# --- a broken list parameter -----------------------------------------------------


class TestBrokenListParameter:
    @pytest.mark.parametrize(
        "text",
        [
            '[{"a": 1}, {"b"',  # an unfinished object, no closing ]
            "[1,2",  # an unclosed bracket
            '[{"id": 1}, {"id": 2]',  # closed, but a broken object inside
        ],
    )
    def test_parse_object_list_refuses_broken_json(self, text: str) -> None:
        with pytest.raises(ValueError, match="not valid JSON"):
            parse_object_list(text)

    def test_a_plain_list_and_objects_still_parse(self) -> None:
        assert parse_object_list("7,8") is None  # a plain list: split by the caller
        assert parse_object_list("[1, 2]") == [1, 2]
        assert parse_object_list('{"a": 1}, {"b": 2}') == [{"a": 1}, {"b": 2}]
        assert parse_object_list("[a, b]") is None  # bracketed words: a plain list

    def test_coerce_keeps_broken_json_as_the_string_and_validation_refuses_it(self) -> None:
        param = PipelineParameter(name="items", param_type=list, required=True)
        text = '[{"a": 1}, {"b"'

        value = param.coerce(text)

        # It used to become ['[{"a": 1}', '{"b"'] and the run went on with those strings.
        assert value == text
        assert param.validate(value) == "Parameter 'items' must be array, got str"

    def test_coerce_still_splits_a_plain_list_and_reads_good_json(self) -> None:
        param = PipelineParameter(name="items", param_type=list)
        assert param.coerce("7,8") == ["7", "8"]
        assert param.coerce('[{"a": 1}, {"b": 2}]') == [{"a": 1}, {"b": 2}]


# --- PushPipeline.records_per_job --------------------------------------------------


class TestRecordsPerJob:
    @pytest.mark.parametrize("size", [0, -1, True, "5", 2.5, None])
    def test_a_value_that_is_not_a_whole_number_of_one_or_more_fails_the_class(
        self, size: Any
    ) -> None:
        with pytest.raises(TypeError) as info:
            type("BadSizePush", (PushPipeline,), {"records_per_job": size})
        assert str(info.value) == (
            f"BadSizePush.records_per_job must be a whole number of 1 or more, got {size!r}"
        )

    def test_a_positive_int_and_the_inherited_default_are_accepted(self) -> None:
        class OneEach(PushPipeline[RuntimeParams]):
            records_per_job = 1

        class Inherits(OneEach):
            pass

        assert OneEach.records_per_job == 1
        assert Inherits.records_per_job == 1
        assert PushPipeline.records_per_job == 100


# --- options -----------------------------------------------------------------------


@transformation("pe_multiply")
def pe_multiply(records: List[Any], runtime_params: Any, *, factor: int) -> List[Any]:
    return records


@transformation("pe_no_options")
def pe_no_options(records: List[Any], runtime_params: Any) -> List[Any]:
    return records


@destination(per_record=True)
def pe_route(record: Any, runtime_params: Any, *, topic: str, env: str = "prod") -> Any:
    return CaptureDestination()


class TestOptionHints:
    def test_a_typo_names_the_option_it_was_meant_to_be(self) -> None:
        with pytest.raises(TypeError) as info:
            pe_multiply(facotr=2)
        # Python 3.10's inspect says "missing a required argument"; 3.11+ adds
        # "keyword-only".
        assert re.fullmatch(
            r"transformation 'pe_multiply': missing a required (keyword-only )?"
            r"argument: 'factor'; did you mean 'facotr' → 'factor'\?",
            str(info.value),
        ), str(info.value)

    def test_a_step_named_apart_from_its_function_names_both(self) -> None:
        @transformation("pe_renamed")
        def pe_renamed_fn(records: Any, runtime_params: Any, *, factor: int) -> Any:
            return records

        with pytest.raises(TypeError, match=r"^transformation 'pe_renamed' \(pe_renamed_fn\): "):
            pe_renamed_fn(facotr=2)

    def test_a_missing_option_lists_what_the_step_takes(self) -> None:
        with pytest.raises(TypeError) as info:
            pe_multiply()
        assert str(info.value).endswith("'factor'; it takes factor")

    def test_an_unknown_option_far_from_any_lists_what_the_step_takes(self) -> None:
        with pytest.raises(TypeError, match="unexpected keyword argument 'zzz'; it takes factor$"):
            pe_multiply(factor=2, zzz=1)

    def test_a_step_without_options_says_so(self) -> None:
        with pytest.raises(TypeError, match="'x'; it takes no options$"):
            pe_no_options(x=1)

    @pytest.mark.parametrize("per_record", [False, True])
    def test_a_function_without_runtime_params_is_refused_at_decoration(
        self, per_record: bool
    ) -> None:
        # It used to fail at the first call with "too many positional arguments; it
        # takes no options", about options it was never given.
        def one_arg(records: Any) -> Any:
            return records

        with pytest.raises(TypeError, match=r"must take the record\(s\) and runtime_params.*1 "):
            transformation(name="pe_one_arg", per_record=per_record)(one_arg)

    def test_a_destination_without_runtime_params_is_refused_too(self) -> None:
        def route(record: Any) -> Any:
            return record

        with pytest.raises(TypeError, match="destination 'pe_route_one' .* 1 positional"):
            destination(name="pe_route_one", per_record=True)(route)

    def test_star_args_counts_as_taking_them(self) -> None:
        def anything(*args: Any) -> Any:
            return args[0]

        built = transformation(name="pe_star_args")(anything)

        step = built()  # no options to bind: *args takes the records and runtime_params
        assert (built.name, step.name, step.options) == ("pe_star_args", "pe_star_args", {})
        assert step.apply([{"id": 1}], {}) == [{"id": 1}]

    def test_a_per_record_destination_gets_the_same_hints(self) -> None:
        with pytest.raises(TypeError) as info:
            pe_route(topik="orders")
        assert str(info.value).endswith("did you mean 'topik' → 'topic'?")
        with pytest.raises(TypeError, match="it takes topic, env$"):
            pe_route(env="dev")

    def test_several_typos_are_all_named(self) -> None:
        def fn(records: Any, params: Any, *, factor: int, offset: int) -> Any:
            return records

        bind = option_binder(fn, "transformation 'x'")
        with pytest.raises(
            TypeError, match="did you mean 'facter' → 'factor', 'ofset' → 'offset'\\?$"
        ):
            bind({"facter": 1, "ofset": 2})

    def test_valid_options_bind_without_error(self) -> None:
        assert pe_multiply(factor=3).options == {"factor": 3}


# --- define_source returning records ------------------------------------------------


def _plan_of(pipeline: AbstractPipeline[Any]) -> Any:
    return pipeline.define_jobs({})


class TestDefineSourceReturningRecords:
    def test_a_list_of_record_dicts_names_define_source_and_mock_source(self) -> None:
        class RecordsFromDefineSource(AbstractPipeline[RuntimeParams]):
            name = "pe_records_from_define_source"

            def define_source(self, runtime_params: RuntimeParams) -> Any:
                return [{"id": 1}, {"id": 2}]

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        pipeline = RecordsFromDefineSource()
        with pytest.raises(TypeError) as info:
            _plan_of(pipeline)
        message = str(info.value)
        assert message.startswith(
            "RecordsFromDefineSource.define_source returned a list holding dict; return a source."
        )
        assert "mock_source(data=records)" in message
        assert "chunk(records, size=N)" in message

        # Through resolve (what the manager calls) it is the step's PipelineError.
        with pytest.raises(PipelineError, match="define_source returned a list holding dict"):
            pipeline.resolve({})

    def test_a_list_of_jobs_sources_and_planned_jobs_is_still_a_plan(self) -> None:
        source = mock_source(data=[{"id": 3}], batch_size=10)
        plan: List[Any] = [[{"id": 1}], source, job([{"id": 2}], tenant="a")]

        class ListPlan(AbstractPipeline[RuntimeParams]):
            name = "pe_list_plan"

            def define_source(self, runtime_params: RuntimeParams) -> Any:
                return plan

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        assert _plan_of(ListPlan()) is plan
        assert len(list(plan_slices(plan, {}))) == 3

    def test_an_empty_list_is_an_empty_plan(self) -> None:
        class EmptyList(AbstractPipeline[RuntimeParams]):
            name = "pe_empty_list"

            def define_source(self, runtime_params: RuntimeParams) -> Any:
                return []

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        assert _plan_of(EmptyList()) == []


# --- plan_slices' message ----------------------------------------------------------


def test_plan_slices_says_how_to_make_one_job_without_rich_markup() -> None:
    plan: List[Dict[str, Any]] = [{"id": 1}]
    with pytest.raises(TypeError) as info:
        list(plan_slices(plan, {}))
    message = str(info.value)
    assert "[records]" not in message
    assert message.endswith(
        "Wrap records with chunk(records, size=N), or put them in a list "
        "of one element for a single job."
    )
