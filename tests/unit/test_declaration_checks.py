"""Mistakes in a pipeline's code are reported by the hook that made them.

What a hook returned (other than None: test_authoring_checks.py), the parameters it takes, the framework's
own keys used as parameters, a start asked for in define_transformations, shared defaults
and the hint on a missing key.
"""

import types
from typing import Any, Dict, Iterator, List

import pytest
import typer
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    PipelineParameter,
    PushPipeline,
    RuntimeParams,
    console_destination,
    job,
    mock_source,
    start_pipeline,
    transformation,
)
from reflowfy.cli.commands.preview_inputs import collect_params
from reflowfy.core import pipeline_discovery
from reflowfy.core.abstract_pipeline import ScheduledRun
from reflowfy.core.authoring_checks import HookResultError, takes
from reflowfy.core.exceptions import PipelineError, TransformationError
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.pipeline_discovery import project_problems
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.start_buffer import collect_starts
from reflowfy.execution.job_runner import plan_slices, run_job_records
from reflowfy.sources.static import StaticSource
from reflowfy.testing import run_pipeline

ROWS: List[Dict[str, Any]] = [{"data": {"amount": 1}}, {"data": {"amount": 2}}]


@pytest.fixture(autouse=True)
def own_registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A registry of this test's pipelines alone; the process-wide one is put back."""
    for attribute in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, attribute, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    yield


def make(base: Any = AbstractPipeline, **namespace: Any) -> Any:
    """A pipeline class ``ac_p`` with ``namespace`` over working hooks."""
    hooks: Dict[str, Any] = {
        "name": "ac_p",
        "define_source": lambda self, runtime_params: mock_source(ROWS),
        "define_transformations": lambda self, records, runtime_params: [],
        "define_destination": lambda self, records, runtime_params: console_destination(),
    }
    return types.new_class(
        "AcPipeline", (base,), exec_body=lambda ns: ns.update(hooks, **namespace)
    )


def failure() -> str:
    return pipeline_registry.failures().get("ac_p", "")


@transformation("ac_noop")
def noop(records: Any, runtime_params: Any) -> Any:
    return records


@transformation("ac_drop_all")
def drop_all(records: Any, runtime_params: Any) -> Any:
    return []


# ----- 1. what a hook returned -------------------------------------------------------


@pytest.mark.parametrize("returned, what", [("kafka", "str"), ({"a": 1}, "dict"), (3, "int")])
@pytest.mark.parametrize("hook", ["define_source", "define_jobs"])
def test_a_plan_hook_that_returned_no_plan_is_named(hook: str, returned: Any, what: str) -> None:
    pipeline = make(**{hook: lambda self, runtime_params: returned})
    with pytest.raises(PipelineError, match=f"returned {what}; it returns a source, or"):
        pipeline().resolve({})


def test_a_plan_the_cli_hands_on_is_checked_too() -> None:
    with pytest.raises(HookResultError, match="define_jobs returned str"):
        list(plan_slices("kafka", {}))


def test_a_destination_hook_that_returned_no_destination_fails_run_pipeline() -> None:
    pipeline = make(define_destination=lambda self, records, runtime_params: "kafka")
    result = run_pipeline(pipeline)
    assert not result.ok
    assert "returned str; it returns a destination such as kafka_destination" in str(result.error)


def test_no_destination_for_no_records_is_a_fair_hook() -> None:
    pipeline = make(
        define_transformations=lambda self, records, runtime_params: [drop_all],
        define_destination=lambda self, records, runtime_params: None,
    )
    assert run_job_records(StaticSource(ROWS), pipeline(), {})[3] is None


@pytest.mark.parametrize(
    "returned, expected",
    [
        (noop, "it returns a list of steps: put a single one in a list"),
        (noop(), "it returns a list of steps: put a single one in a list"),
        ([noop, None], "returned NoneType; it returns steps: functions decorated"),
    ],
)
def test_a_steps_hook_is_named(returned: Any, expected: str) -> None:
    pipeline = make(define_transformations=lambda self, records, runtime_params: returned)
    with pytest.raises(HookResultError) as info:
        run_job_records(StaticSource(ROWS), pipeline(), {})
    assert expected in str(info.value)
    assert expected in str(run_pipeline(pipeline).error)


def test_a_wrong_return_is_never_retried() -> None:
    error = HookResultError("x")
    assert not JobRetryConfig(max_retries=1).should_retry(error)


def test_a_duck_typed_source_without_split_is_one_job() -> None:
    class Duck:
        def fetch(self, runtime_params: Any) -> Any:
            return ROWS

    (planned,) = plan_slices(Duck(), {})
    assert planned.source.fetch({}) == ROWS


# ----- 4. start_pipeline in define_transformations ------------------------------------


def test_a_start_in_define_transformations_is_refused() -> None:
    make(base=PushPipeline, name="ac_child", define_source=PushPipeline.define_source)

    def steps(self: Any, records: Any, runtime_params: Any) -> Any:
        start_pipeline("ac_child", records=[{"id": 1}])
        return [noop, noop]

    pipeline = make(define_transformations=steps)
    with collect_starts() as buffer:
        with pytest.raises(PipelineError, match="called from define_transformations, which runs"):
            run_job_records(StaticSource(ROWS), pipeline(), {})
    assert not buffer.requests


# ----- 5. the framework's keys --------------------------------------------------------


def test_a_framework_key_declared_with_another_type_does_not_register() -> None:
    class Params(RuntimeParams, total=False):
        created_at: Required[int]

    make(AbstractPipeline[Params])
    assert "Params.created_at: 'created_at' is a key reflowfy sets on every job" in failure()


def test_a_framework_key_restated_with_its_own_type_registers() -> None:
    class Params(RuntimeParams, total=False):
        batch_id: Required[str]
        created_at: Annotated[NotRequired[str], Param("when")]
        execution_id: str

    make(AbstractPipeline[Params])
    assert failure() == "" and project_problems() == []


def test_a_framework_key_in_define_parameters_is_refused() -> None:
    pipeline = make(define_parameters=lambda self: [PipelineParameter(name="batch_id")])
    (problem,) = project_problems()
    assert problem.startswith("pipeline 'ac_p': Parameter 'batch_id' is a key reflowfy sets")
    assert "'batch_id' is a key reflowfy sets" in pipeline().validate_parameters({})[0]


def test_a_schedule_of_a_pipeline_whose_check_returns_nothing_is_still_checked() -> None:
    typo = ScheduledRun("night", "0 3 * * *", params={"regoin": "eu"})
    make(
        define_parameters=lambda self: [PipelineParameter(name="region")],
        validate_parameters=lambda self, runtime_params: None,
        schedules=[typo],
    )

    (problem,) = project_problems()

    assert problem.endswith("schedule 'night' cannot run: undeclared parameter(s) ['regoin']")


def test_a_pipeline_whose_parameters_cannot_be_read_does_not_hide_the_others() -> None:
    def raises(*args: Any) -> Any:
        raise ConnectionError("no answer from postgresql://u:pa55@db/shop")

    make(name="a_params", define_parameters=raises)
    make(
        name="b_schedule",
        validate_parameters=raises,
        schedules=[ScheduledRun("night", "0 3 * * *")],
    )
    make(name="c_key", define_parameters=lambda self: [PipelineParameter(name="batch_id")])

    params, schedule, key = project_problems()

    said = "ConnectionError: no answer from postgresql://u:***@db/shop"
    assert params.startswith(f"pipeline 'a_params': its parameters cannot be read: {said}")
    assert schedule.startswith(f"pipeline 'b_schedule': its schedules cannot be checked: {said}")
    assert "test_declaration_checks.py" in params and "Traceback" not in params + schedule
    assert key.startswith("pipeline 'c_key': Parameter 'batch_id'")


def test_reflowfy_test_refuses_a_framework_key_as_a_parameter(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The preview ran and sent, with the framework's value over the one passed."""
    pipeline = make(define_parameters=lambda self: [PipelineParameter(name="batch_id")])
    with pytest.raises(typer.Exit) as stopped:
        collect_params(pipeline(), {"batch_id": "mine"}, no_input=True)
    assert stopped.value.exit_code == 1
    assert "'batch_id' is a key reflowfy sets" in " ".join(capsys.readouterr().out.split())


def test_a_framework_key_as_a_job_param_is_refused_unless_it_is_handed_on() -> None:
    with pytest.raises(ValueError, match="a job's params set 'batch_id', 'created_at', which"):
        list(plan_slices([job(ROWS, created_at="x", batch_id="1")], {"created_at": "now"}))
    params = {"created_at": "now", "tenant": "a"}
    (planned,) = plan_slices([job(ROWS, **{**params, "pushed_records": []})], params)
    assert planned.params["created_at"] == "now"


# ----- 6. should_apply_transformation -------------------------------------------------


def test_should_apply_returning_none_fails_the_job_and_false_skips() -> None:
    def pipeline(answer: Any) -> Any:
        return make(
            define_transformations=lambda self, records, runtime_params: [noop],
            should_apply_transformation=lambda self, step, runtime_params, records: answer,
        )()

    with pytest.raises(
        TransformationError,
        match="'ac_noop'.*should_apply_transformation raised HookResultError.*returned None",
    ):
        run_job_records(StaticSource(ROWS), pipeline(None), {})
    applied = run_job_records(StaticSource(ROWS), pipeline(0), {})[2]
    assert [a.name for a in applied if a.mode == "skipped"] == ["ac_noop"]


# ----- 7. rates ----------------------------------------------------------------------


@pytest.mark.parametrize("attribute", ["rate_limit", "record_rate_limit"])
@pytest.mark.parametrize(
    "value, expected", [("100", "a number of"), (True, "a number"), (-1, "positive or 0")]
)
def test_a_rate_of_the_wrong_type_does_not_register(
    attribute: str, value: Any, expected: str
) -> None:
    make(**{attribute: value})
    assert f"AcPipeline.{attribute} must be {expected}" in failure()


@pytest.mark.parametrize("value", [None, 0, 1.5, 60])
def test_a_rate_registers(value: Any) -> None:
    make(rate_limit=value, record_rate_limit=value)
    assert failure() == ""


# ----- 8. the parameters a hook takes -------------------------------------------------


@pytest.mark.parametrize(
    "hook, wrong, right",
    [
        ("define_destination", lambda self, records: None, "(self, records, runtime_params)"),
        ("define_transformations", lambda self: None, "(self, records, runtime_params)"),
        ("on_execution_complete", lambda self, summary: None, "(self, summary, "),
        ("define_rate_limit", lambda self: None, "(self, runtime_params)"),
    ],
)
def test_a_hook_that_cannot_be_called_does_not_register(hook: str, wrong: Any, right: str) -> None:
    make(**{hook: wrong})
    assert f"AcPipeline.{hook} cannot be called with" in failure()
    assert f"def {hook}{right}" in failure()


def test_other_parameter_names_defaults_varargs_and_static_hooks_register() -> None:
    make(
        define_destination=lambda self, *args: console_destination(),
        define_transformations=lambda self, rows, p, extra=1: [],
        define_source=staticmethod(lambda runtime_params: mock_source(ROWS)),
    )
    assert failure() == ""


def test_a_bare_dedup_key_function_names_staticmethod() -> None:
    make(enable_duplicate_records=False, dedup_key=lambda record, params: record["id"])
    assert "dedup_key = staticmethod(...)" in failure()


def test_a_builtin_without_a_signature_is_taken_as_callable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unreadable(function: Any) -> Any:
        raise ValueError("no signature found")

    monkeypatch.setattr("reflowfy.core.authoring_checks.inspect.signature", unreadable)
    assert takes(max, 2)


# ----- 9. shared mutable values --------------------------------------------------------


def test_a_changed_default_does_not_reach_the_next_run() -> None:
    class Params(RuntimeParams, total=False):
        tags: Annotated[NotRequired[List[str]], Param(default=["a"])]

    pipeline = make(AbstractPipeline[Params])()
    pipeline.apply_defaults({})["tags"].append("b")
    assert pipeline.apply_defaults({})["tags"] == ["a"]


def test_jobs_of_run_pipeline_do_not_share_nested_params() -> None:
    seen: List[Any] = []

    @transformation("ac_append")
    def append(records: Any, runtime_params: Any) -> Any:
        runtime_params["state"]["tags"].append(len(seen))
        seen.append(list(runtime_params["state"]["tags"]))
        return records

    pipeline = make(
        define_jobs=lambda self, runtime_params: [[row] for row in ROWS],
        define_transformations=lambda self, records, runtime_params: [append],
    )
    given = {"state": {"tags": ["x"]}}
    assert run_pipeline(pipeline, params=given).ok
    assert seen == [["x", 0], ["x", 1]] and given == {"state": {"tags": ["x"]}}


# ----- 10. Required with a default -----------------------------------------------------


def test_a_parameter_with_a_default_is_not_required() -> None:
    class Params(RuntimeParams):
        days: Annotated[int, Param(default=9)]
        region: str

    days, region = make(AbstractPipeline[Params])().get_all_parameters()
    assert (days.required, days.default) == (False, 9)
    assert region.required


# ----- hints ----------------------------------------------------------------------------


@pytest.mark.parametrize("per_record", [False, True])
def test_a_key_under_data_is_pointed_at_without_its_value(per_record: bool) -> None:
    @transformation("ac_flat", per_record=per_record)
    def flat(given: Any, runtime_params: Any) -> Any:
        return given["amount"] if per_record else [r["amount"] for r in given]

    pipeline = make(define_transformations=lambda self, records, runtime_params: [flat])
    rows = [{"data": {"amount": "SECRET"}}]
    with pytest.raises(TransformationError) as info:
        run_job_records(StaticSource(rows), pipeline(), {})
    assert "('amount' is under record['data']" in str(info.value)
    assert "SECRET" not in str(info.value)


@pytest.mark.parametrize("row", [{"data": {"total": 1}}, {"data": 3}, {"id": 1}, "text"])
def test_no_hint_when_the_key_is_not_there(row: Any) -> None:
    @transformation("ac_missing", per_record=True)
    def missing(record: Any, runtime_params: Any) -> Any:
        raise KeyError("amount")

    pipeline = make(define_transformations=lambda self, records, runtime_params: [missing])
    with pytest.raises(TransformationError) as info:
        run_job_records(StaticSource([row]), pipeline(), {})
    assert "record['data']" not in str(info.value)
