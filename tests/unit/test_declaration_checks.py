"""Mistakes in a pipeline's code are reported by the hook that made them.

What a hook returned, the parameters it takes, misspelt class attributes, the framework's
own keys used as parameters, a start asked for in define_transformations, shared defaults
and the hint on a missing key.
"""

import logging
import types
from typing import Any, Dict, Iterator, List

import pytest
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    PipelineParameter,
    PushPipeline,
    RuntimeParams,
    ScheduledRun,
    console_destination,
    job,
    mock_source,
    start_pipeline,
    transformation,
)
from reflowfy.core import pipeline_discovery
from reflowfy.core.exceptions import HookReturnError, PipelineError, TransformationError
from reflowfy.core.hook_contracts import takes
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.pipeline_discovery import project_problems, project_warnings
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


@pytest.fixture
def warnings() -> Iterator[List[logging.LogRecord]]:
    """Warnings off the 'reflowfy' logger itself (setup_logging stops propagation)."""
    records: List[logging.LogRecord] = []

    class Collector(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    handler = Collector(level=logging.WARNING)
    logger = logging.getLogger("reflowfy")
    logger.addHandler(handler)
    yield records
    logger.removeHandler(handler)


def events(records: List[logging.LogRecord], event: str) -> List[str]:
    return [r.getMessage() for r in records if getattr(r, "event", None) == event]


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


def undecorated(records: Any, runtime_params: Any) -> Any:
    return records


# ----- 1. what a hook returned -------------------------------------------------------


@pytest.mark.parametrize("returned, what", [(None, "None"), ("kafka", "str"), ({"a": 1}, "dict")])
@pytest.mark.parametrize("hook", ["define_source", "define_jobs"])
def test_a_plan_hook_that_returned_no_plan_is_named(hook: str, returned: Any, what: str) -> None:
    pipeline = make(**{hook: lambda self, runtime_params: returned})
    with pytest.raises(PipelineError, match=f"{hook} of pipeline 'ac_p' returned {what}"):
        pipeline().resolve({})


@pytest.mark.parametrize("returned, what", [(None, "None"), ("kafka", "str")])
def test_a_destination_hook_that_returned_none_fails_run_pipeline(returned: Any, what: str) -> None:
    pipeline = make(define_destination=lambda self, records, runtime_params: returned)
    result = run_pipeline(pipeline)
    assert not result.ok
    message = str(result.error)
    assert f"define_destination of pipeline 'ac_p' returned {what}" in message
    assert ("forget `return`" in message) == (returned is None)


@pytest.mark.parametrize(
    "returned, expected",
    [
        (None, "define_transformations of pipeline 'ac_p' returned None"),
        (noop(), "define_transformations of pipeline 'ac_p' returned "),
        ([noop, undecorated], "returned undecorated as step 2, which is not a transformation"),
        ([None], "returned NoneType as step 1"),
    ],
)
def test_a_steps_hook_is_named(returned: Any, expected: str) -> None:
    pipeline = make(define_transformations=lambda self, records, runtime_params: returned)
    with pytest.raises(HookReturnError) as info:
        run_job_records(StaticSource(ROWS), pipeline(), {})
    assert expected in str(info.value)
    assert "define_transformations" in str(run_pipeline(pipeline).error)


def test_a_wrong_return_is_never_retried() -> None:
    error = HookReturnError("x")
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


def test_a_framework_key_restated_is_a_warning_only_when_callers_are_asked_for_it() -> None:
    class Params(RuntimeParams, total=False):
        batch_id: Required[str]
        created_at: Annotated[NotRequired[str], Param("when")]
        execution_id: str
        skip_reason: Annotated[str, Param(internal=True)]

    make(AbstractPipeline[Params])
    assert failure() == "" and project_problems() == []
    asked = [line.split(" is declared")[0] for line in project_warnings()]
    assert asked == ["pipeline 'ac_p': Params.batch_id", "pipeline 'ac_p': Params.created_at"]


def test_a_framework_key_in_define_parameters_is_refused() -> None:
    pipeline = make(define_parameters=lambda self: [PipelineParameter(name="batch_id")])
    (problem,) = project_problems()
    assert problem.startswith("pipeline 'ac_p': Parameter 'batch_id' is a key reflowfy sets")
    assert "'batch_id' is a key reflowfy sets" in pipeline().validate_parameters({})[0]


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
        TransformationError, match="'ac_noop'.*should_apply_transformation returned"
    ):
        run_job_records(StaticSource(ROWS), pipeline(None), {})
    applied = run_job_records(StaticSource(ROWS), pipeline(0), {})[2]
    assert [a.name for a in applied if a.mode == "skipped"] == ["ac_noop"]


# ----- 7. attributes ------------------------------------------------------------------


def test_a_misspelt_attribute_is_a_warning_not_a_problem(
    warnings: List[logging.LogRecord],
) -> None:
    make(
        rate_limits=5,
        job_retries=None,
        on_execution_completed=lambda self: None,
        tenant="acme",
        _rate_limit_=1,
    )
    lines = events(warnings, "pipeline_attribute_misspelt")
    assert len(lines) == 3
    assert "AcPipeline.rate_limits is not read by reflowfy; did you mean 'rate_limit'?" in lines[0]
    assert "'job_retry'" in lines[1] and "'on_execution_complete'" in lines[2]
    assert len(project_warnings()) == 3 and project_problems() == []


def test_an_attribute_beside_the_real_setting_is_the_authors_own() -> None:
    make(rate_limits={"eu": 5}, rate_limit=5)
    assert project_warnings() == []


def test_project_warnings_leaves_other_registered_objects_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Fake:
        name = "ac_fake"
        rate_limits = 1

    monkeypatch.setattr(pipeline_registry, "_pipelines", {"ac_fake": Fake()})
    assert project_warnings() == []


@pytest.mark.parametrize("attribute", ["rate_limit", "record_rate_limit"])
@pytest.mark.parametrize(
    "value, expected", [("100", "a number per minute"), (True, "a number"), (-1, "0 or more")]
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

    monkeypatch.setattr("reflowfy.core.hook_contracts.inspect.signature", unreadable)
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


def test_a_schedule_is_unaffected() -> None:
    make(schedules=[ScheduledRun(name="daily", cron="0 0 * * *")])
    assert project_problems() == [] and project_warnings() == []
