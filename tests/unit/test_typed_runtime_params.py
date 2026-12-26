"""Typed runtime_params: params declared as a TypedDict drive the runtime.

The point of `AbstractPipeline[MyParams]` is that one declaration types the
hooks *and* replaces `define_parameters()`. These tests pin the second half —
that the derived declaration is equivalent to the hand-written list it replaces,
and that pipelines which declare nothing keep working exactly as before.
"""

import re
import warnings
from datetime import date
from typing import Any, Dict, List, Literal, Optional, Set, Tuple

import pytest
from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    PushPipeline,
    Param,
    PipelineParameter,
    RuntimeParams,
    pipeline_registry,
)
from reflowfy.core.abstract_pipeline import params_from_typeddict


class SampleParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]
    limit: Annotated[NotRequired[int], Param("Max rows", default=10)]
    ratio: NotRequired[float]
    enabled: Annotated[NotRequired[bool], Param(default=False)]
    tags: NotRequired[List[str]]
    extra: NotRequired[Dict[str, Any]]
    maybe: NotRequired[Optional[str]]
    # An enrichment key: types the dict, but is not a caller-supplied parameter.
    written_at_runtime: Annotated[str, Param(internal=True)]


def _by_name(params: List[PipelineParameter]) -> Dict[str, PipelineParameter]:
    return {p.name: p for p in params}


class TestParamsFromTypedDict:
    def test_required_and_choices_from_literal(self):
        env = _by_name(params_from_typeddict(SampleParams))["env"]
        assert env.required is True
        assert env.choices == ["dev", "prod"]
        # str, not Literal — PipelineParameter._check_type calls isinstance().
        assert env.param_type is str

    def test_annotated_param_supplies_default_and_description(self):
        limit = _by_name(params_from_typeddict(SampleParams))["limit"]
        assert limit.param_type is int
        assert limit.required is False
        assert limit.default == 10
        assert limit.description == "Max rows"

    def test_param_types_are_bare_runtime_types(self):
        """`isinstance()` and the body/query split need `list`, not `list[str]`."""
        derived = _by_name(params_from_typeddict(SampleParams))
        assert derived["ratio"].param_type is float
        assert derived["enabled"].param_type is bool
        assert derived["enabled"].default is False
        assert derived["tags"].param_type is list
        assert derived["extra"].param_type is dict
        assert derived["maybe"].param_type is str

    def test_derived_params_validate_real_values(self):
        derived = _by_name(params_from_typeddict(SampleParams))
        assert derived["limit"].validate(5) is None
        assert derived["limit"].validate("nope") is not None
        assert derived["env"].validate("dev") is None
        assert derived["env"].validate("staging") is not None
        assert derived["env"].validate(None) == "Missing required parameter: env"

    def test_framework_keys_are_not_user_params(self):
        """RuntimeParams' own keys are the execution context, not parameters."""
        names = {p.name for p in params_from_typeddict(SampleParams)}
        assert "execution_id" not in names
        assert "pushed_records" not in names
        assert "env" in names

    def test_bare_runtime_params_derives_nothing(self):
        assert params_from_typeddict(RuntimeParams) == []

    def test_internal_keys_are_not_parameters(self):
        """Enrichment keys must not leak into the API schema or CLI prompts.

        They are written by the pipeline at runtime, never supplied by a caller,
        so declaring one to make the write type-check must not make it settable.
        """
        names = {p.name for p in params_from_typeddict(SampleParams)}
        assert "written_at_runtime" not in names
        assert "limit" in names, "a normal Param() key is still derived"


class TestDeclarationsNoValueCanSatisfy:
    """A type no JSON or CLI value passes, or a default its own type refuses, is refused
    where it is declared: the pipeline used to load and then refuse every run."""

    @pytest.mark.parametrize(
        ("annotation", "shown"),
        [
            (date, "date"),
            (Tuple[int, int], "Tuple[int, int]"),
            (Set[str], "Set[str]"),
            (Any, "Any"),
        ],
    )
    def test_an_unsupported_type_is_refused(self, annotation: Any, shown: str) -> None:
        params_type = TypedDict("OddParams", {"when": annotation}, total=False)

        with pytest.raises(TypeError, match=rf"OddParams.when is annotated {re.escape(shown)}"):
            params_from_typeddict(params_type)

    def test_a_default_of_the_wrong_type_is_refused(self) -> None:
        class BadDefault(RuntimeParams, total=False):
            level: Annotated[NotRequired[int], Param("level", default="high")]

        with pytest.raises(ValueError, match="BadDefault.level has a default that fails"):
            params_from_typeddict(BadDefault)

    def test_a_default_outside_its_choices_is_refused(self) -> None:
        class BadChoice(RuntimeParams, total=False):
            mode: Annotated[NotRequired[Literal["a", "b"]], Param("mode", default="c")]

        with pytest.raises(ValueError, match="Invalid value for mode: 'c'"):
            params_from_typeddict(BadChoice)

    def test_the_pipeline_fails_to_construct_so_validate_reports_it(self) -> None:
        class BadDefaultParams(RuntimeParams, total=False):
            level: Annotated[NotRequired[int], Param("level", default="high")]

        saved_failures = dict(pipeline_registry._failures)
        try:

            class BadDefaultPipeline(AbstractPipeline[BadDefaultParams]):
                name = "unit_bad_default_params"

                def define_source(self, runtime_params: BadDefaultParams) -> List[Any]:
                    return []

                def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                    return []

                def define_destination(self, records: Any, runtime_params: Any) -> Any:
                    return None

            assert "unit_bad_default_params" not in pipeline_registry.list_names()
            assert (
                "has a default that fails"
                in pipeline_registry.failures()["unit_bad_default_params"]
            )
        finally:
            pipeline_registry._failures.clear()
            pipeline_registry._failures.update(saved_failures)


class TestDerivedDefineParameters:
    def test_declared_type_becomes_define_parameters(self):
        class DerivedPipeline(AbstractPipeline[SampleParams]):
            name = "unit_typed_params_derived"

            def define_source(self, runtime_params: SampleParams) -> List[Any]:
                return []

            def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return None

            def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return []

        pipeline = DerivedPipeline()
        assert pipeline._params_type is SampleParams
        assert _by_name(pipeline.define_parameters())["limit"].default == 10
        # Defaults flow through the normal machinery, unchanged by derivation.
        assert pipeline.apply_defaults({"env": "dev"})["limit"] == 10
        assert pipeline.validate_parameters({"env": "dev", "limit": 1}) == []
        assert pipeline.validate_parameters({}) != []

    def test_hand_written_define_parameters_still_wins(self):
        hand_written = [PipelineParameter(name="only_mine", param_type=int, default=7)]

        class OverridePipeline(AbstractPipeline[SampleParams]):
            name = "unit_typed_params_override"

            def define_parameters(self) -> List[PipelineParameter]:
                return hand_written

            def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return None

            def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return []

        assert OverridePipeline().define_parameters() == hand_written

    def test_undeclared_pipeline_registers_without_a_warning(self):
        """Untyped runtime_params is a supported style: no warning, no failure."""
        with warnings.catch_warnings():
            warnings.simplefilter("error")

            class WarnsPipeline(AbstractPipeline):
                name = "unit_typed_params_warns"

                def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                    return None

                def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                    return []

        assert pipeline_registry.get("unit_typed_params_warns") is not None

    def test_declared_pipeline_does_not_warn(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)

            class QuietPipeline(AbstractPipeline[SampleParams]):
                name = "unit_typed_params_quiet"

                def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                    return None

                def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                    return []

    def test_undeclared_pipeline_is_unchanged(self):
        """The backward-compat contract: no type argument, no behavior change."""

        class LegacyPipeline(AbstractPipeline):
            name = "unit_typed_params_legacy"

            def define_source(self, runtime_params):  # type: ignore[no-untyped-def]
                return []

            def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return None

            def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return []

        pipeline = LegacyPipeline()
        assert pipeline._params_type is None
        assert pipeline.define_parameters() == []
        assert pipeline.apply_defaults({"anything": 1}) == {"anything": 1}

    def test_push_pipeline_derives_and_keeps_records(self):
        """PushPipeline prepends its own `records` parameter to the derived ones."""

        class IdParams(RuntimeParams, total=False):
            region: Annotated[NotRequired[str], Param("Region", default="eu")]

        class IdPipeline(PushPipeline[IdParams]):
            name = "unit_typed_params_push"

            def define_source(self, runtime_params: IdParams) -> List[Any]:
                return []

            def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return None

            def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return []

        params = _by_name(IdPipeline().get_all_parameters())
        assert params["records"].required is True
        assert params["region"].default == "eu"

    def test_subclass_inherits_declared_params(self):
        class Parent(AbstractPipeline[SampleParams]):
            name = "unit_typed_params_parent"

            def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return None

            def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return []

        class Child(Parent):
            name = "unit_typed_params_child"

        assert Child()._params_type is SampleParams


class TestInputIdsIsAFrameworkKey:
    """`records` is reflowfy's key, injected by PushPipeline.

    It lives on RuntimeParams so a `define_jobs` override reads it typed, and
    it must never be derived as a user parameter — `get_all_parameters` adds
    the real one itself and rejects a duplicate.
    """

    def test_records_is_not_derived_as_a_user_param(self):
        class IdParams(RuntimeParams, total=False):
            region: Annotated[NotRequired[str], Param("Region", default="eu")]

        assert [p.name for p in params_from_typeddict(IdParams)] == ["region"]

    def test_push_pipeline_injects_exactly_one_records(self):
        class IdParams(RuntimeParams, total=False):
            region: Annotated[NotRequired[str], Param("Region", default="eu")]

        class IdPipeline(PushPipeline[IdParams]):
            name = "unit_typed_params_push_records"

            def define_jobs(self, runtime_params: IdParams):
                for entity_id in runtime_params.get("records", []):
                    yield entity_id

            def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return None

            def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
                return []

        names = [p.name for p in IdPipeline().get_all_parameters()]
        assert names == ["records", "region"]

    def test_a_plain_pipeline_may_still_own_a_param_called_ids(self):
        """The rename is what makes this safe: `ids` is no longer reserved."""

        class ApiParams(RuntimeParams, total=False):
            ids: Annotated[NotRequired[List[Any]], Param("IDs to fetch", default=[1, 2])]

        ids = _by_name(params_from_typeddict(ApiParams))["ids"]
        assert ids.default == [1, 2]
        assert ids.param_type is list


class TestUndeclaredNames:
    """Each way to start a run asks the pipeline which keys are not its own; the rules that
    differ between them are arguments of that one question."""

    GIVEN = {"zone": 1, "env": "dev", "execution_id": "e", "_x": 1, "records": [1]}

    @staticmethod
    def _pipeline(base: Any, declared: List[str]) -> Any:
        hooks: Dict[str, Any] = {
            "define_parameters": lambda self: [PipelineParameter(name=n) for n in declared],
            "define_source": lambda self, *args: [],
            "define_transformations": lambda self, records, runtime_params: [],
            "define_destination": lambda self, records, runtime_params: None,
        }
        # Named after the class is made, so it is not registered.
        cls = type(base)("_Asked", (base,), hooks)
        cls.name = "undeclared_asked"
        return cls()

    @pytest.mark.parametrize(
        "base, declared, how, names",
        [
            (AbstractPipeline, ["env"], {}, ["zone"]),
            (AbstractPipeline, ["env"], {"reserved_too": True}, ["zone", "execution_id"]),
            (AbstractPipeline, ["env"], {"exact": True}, ["zone", "execution_id", "_x"]),
            (AbstractPipeline, [], {}, []),
            (AbstractPipeline, [], {"exact": True}, []),
            (PushPipeline, ["env"], {}, ["zone"]),
            (PushPipeline, [], {"reserved_too": True}, []),
            (PushPipeline, [], {"exact": True}, ["zone", "env", "execution_id", "_x"]),
        ],
    )
    def test_names(self, base: Any, declared: List[str], how: Any, names: List[str]) -> None:
        given = dict(self.GIVEN)
        if base is AbstractPipeline:
            del given["records"]
        assert self._pipeline(base, declared).undeclared_names(given, **how) == names
