"""Unit tests for the iterative transformation runner."""

import pytest

from reflowfy.core.async_utils import run_coroutine_sync
from reflowfy.core.exceptions import TransformationError
from reflowfy.execution.transformation_runner import apply_transformations_iteratively_async
from reflowfy.transformations.base import BaseTransformation


def apply_transformations_iteratively(*args, **kwargs):
    return run_coroutine_sync(apply_transformations_iteratively_async(*args, **kwargs))


class AppendMarker(BaseTransformation):
    """Appends its own name to the record list (so we can see ordering)."""

    name = "append_marker"

    def apply(self, records, runtime_params):
        return records + [self.name]


class SetFlag(BaseTransformation):
    name = "set_flag"

    def apply(self, records, runtime_params):
        runtime_params["should_add_2"] = True
        return records + [self.name]


class Marker2(BaseTransformation):
    name = "marker2"

    def apply(self, records, runtime_params):
        return records + [self.name]


class SetK2(BaseTransformation):
    name = "set_k2"

    def apply(self, records, runtime_params):
        runtime_params["k2"] = True
        return records + [self.name]


class Marker3(BaseTransformation):
    name = "marker3"

    def apply(self, records, runtime_params):
        return records + [self.name]


class BoomOnApply(BaseTransformation):
    name = "boom"

    def apply(self, records, runtime_params):
        raise ValueError("kaboom")


class FakePipeline:
    """Minimal stand-in: the helper only needs `name` + `define_transformations`."""

    name = "fake_pipeline"

    def __init__(self, fn):
        self._fn = fn

    def define_transformations(self, records, runtime_params):
        return self._fn(records, runtime_params)


def test_static_list_applies_each_once():
    pipeline = FakePipeline(lambda records, params: [AppendMarker(), Marker2()])
    result, applied = apply_transformations_iteratively(pipeline, [], {})
    assert result == ["append_marker", "marker2"]
    assert [step.name for step in applied] == ["append_marker", "marker2"]


def test_midchain_param_reveals_next_transformation():
    def define(records, params):
        trans = [SetFlag()]
        if params.get("should_add_2"):
            trans.append(Marker2())
        return trans

    pipeline = FakePipeline(define)
    result, applied = apply_transformations_iteratively(pipeline, [], {})
    assert result == ["set_flag", "marker2"]
    assert [step.name for step in applied] == ["set_flag", "marker2"]


def test_three_deep_chain():
    def define(records, params):
        trans = [SetFlag()]
        if params.get("should_add_2"):
            trans.append(SetK2())
        if params.get("k2"):
            trans.append(Marker3())
        return trans

    pipeline = FakePipeline(define)
    result, applied = apply_transformations_iteratively(pipeline, [], {})
    assert [step.name for step in applied] == ["set_flag", "set_k2", "marker3"]


def test_runaway_append_raises():
    # define_transformations always returns one more transformation than the
    # previous pass — an unbounded append that the call counter keeps growing.
    state = {"n": 0}

    def grow(records, params):
        state["n"] += 1
        return [AppendMarker() for _ in range(state["n"] + 1)]

    pipeline = FakePipeline(grow)
    with pytest.raises(TransformationError) as exc:
        apply_transformations_iteratively(pipeline, [], {}, max_steps=5)
    assert "max_steps" in str(exc.value)


def test_a_changed_step_that_already_ran_fails_the_job():
    """The list is append-only: replacing a step that ran used to be ignored, and
    every later position silently shifted."""
    calls = {"n": 0}

    def define(records, params):
        calls["n"] += 1
        if calls["n"] == 1:
            return [AppendMarker()]
        return [Marker2(), Marker3()]  # index 0 changed AppendMarker->Marker2

    pipeline = FakePipeline(define)
    with pytest.raises(
        TransformationError, match="changed step 1 from 'append_marker' to 'marker2'"
    ) as exc:
        apply_transformations_iteratively(pipeline, [], {})
    assert exc.value.transformation_name == "append_marker"


def test_a_list_that_shrinks_below_the_steps_run_fails_the_job():
    calls = {"n": 0}

    def define(records, params):
        calls["n"] += 1
        return [AppendMarker(), Marker2()] if calls["n"] <= 2 else [AppendMarker()]

    with pytest.raises(TransformationError, match="returned 1 step\\(s\\) after 2 had run") as exc:
        apply_transformations_iteratively(FakePipeline(define), [], {})
    # Named after the step that went missing; the pipeline is in the message.
    assert exc.value.transformation_name == "marker2"
    assert "define_transformations of pipeline 'fake_pipeline'" in str(exc.value)


def test_an_append_only_failure_tells_which_steps_ran():
    """`reflowfy test` showed none of the steps that had run before one."""
    calls = {"n": 0}

    def define(records, params):
        calls["n"] += 1
        return [AppendMarker(), Marker2()] if calls["n"] <= 2 else [AppendMarker(), Marker3()]

    with pytest.raises(TransformationError) as changed:
        apply_transformations_iteratively(FakePipeline(define), [{"id": 1}], {})
    ran = changed.value.applied_steps
    assert [step.name for step in ran] == ["append_marker", "marker2"]
    assert (changed.value.step_index, changed.value.records_in) == (1, ran[1].records_in)


def test_a_runaway_chain_tells_which_steps_ran():
    grow = FakePipeline(lambda records, params: [AppendMarker() for _ in range(9)])
    with pytest.raises(TransformationError, match="max_steps=2") as exc:
        apply_transformations_iteratively(grow, [{"id": 1}], {}, max_steps=2)
    ran = exc.value.applied_steps
    assert [step.name for step in ran] == ["append_marker"] * 2
    assert (exc.value.step_index, exc.value.records_in) == (2, ran[1].records_out)


def test_appending_after_the_steps_run_is_fine():
    calls = {"n": 0}

    def define(records, params):
        calls["n"] += 1
        return [AppendMarker()] if calls["n"] == 1 else [AppendMarker(), Marker3()]

    _, applied = apply_transformations_iteratively(FakePipeline(define), [], {})
    assert [step.name for step in applied] == ["append_marker", "marker3"]


def test_apply_error_is_wrapped():
    pipeline = FakePipeline(lambda records, params: [BoomOnApply()])
    with pytest.raises(TransformationError) as exc:
        apply_transformations_iteratively(pipeline, [], {})
    assert exc.value.transformation_name == "boom"


class _DuckTransformation:
    """A duck-typed transformation: only `name` + `apply`, no validate hooks."""

    name = "duck"

    def apply(self, records, runtime_params):
        return records + [self.name]


def test_duck_typed_transformation_without_validate_hooks():
    # validate_input / validate_output are optional hooks; a transformation that
    # only implements `apply` (no BaseTransformation subclass) must still run.
    pipeline = FakePipeline(lambda records, params: [_DuckTransformation()])
    result, applied = apply_transformations_iteratively(pipeline, [], {})
    assert result == ["duck"]
    assert [step.name for step in applied] == ["duck"]
