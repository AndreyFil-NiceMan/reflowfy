"""TransformationRegistry and the @transformation decorator that feeds it.

The registry is a process-wide singleton and every BaseTransformation subclass with
a ``name`` registers itself at class-definition time, so each test restores the
registry's contents afterwards.
"""

from typing import Any, Dict, Iterator, List

import pytest

from reflowfy.transformations.base import BaseTransformation
from reflowfy.transformations.decorators import transformation
from reflowfy.transformations.registry import TransformationRegistry, transformation_registry


@pytest.fixture(autouse=True)
def restore_registry() -> Iterator[None]:
    saved = dict(transformation_registry._transformations)
    yield
    with transformation_registry._registry_lock:
        transformation_registry._transformations.clear()
        transformation_registry._transformations.update(saved)


def test_registry_is_a_singleton() -> None:
    assert TransformationRegistry() is transformation_registry


def test_subclass_with_a_name_registers_itself() -> None:
    class Upper(BaseTransformation):
        name = "unit_upper"

        def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
            return [str(r).upper() for r in records]

    assert transformation_registry.get("unit_upper") is Upper
    assert transformation_registry.exists("unit_upper")
    assert "unit_upper" in transformation_registry.list_all()


def test_subclass_without_a_name_is_not_registered() -> None:
    before = transformation_registry.list_all()

    class Abstractish(BaseTransformation):
        def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
            return records

    assert transformation_registry.list_all() == before


def test_unknown_name() -> None:
    assert transformation_registry.get("unit_nope") is None
    assert not transformation_registry.exists("unit_nope")


def test_re_registering_a_name_is_rejected_and_keeps_the_first() -> None:
    class First(BaseTransformation):
        name = "unit_dup"

        def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
            return records

    with pytest.raises(
        ValueError, match=r"'unit_dup' is already registered by First \(in [\w.]+\)"
    ):

        class Second(BaseTransformation):
            name = "unit_dup"

            def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
                return records

    assert transformation_registry.get("unit_dup") is First


def test_register_rejects_an_empty_name() -> None:
    class Nameless:
        name = ""

    with pytest.raises(ValueError, match="Nameless must define a non-empty 'name'"):
        transformation_registry.register(Nameless)


def test_clear_empties_the_registry() -> None:
    transformation("unit_x")(lambda records, params: records)
    transformation_registry.clear()
    assert transformation_registry.list_all() == []


# -- @transformation ---------------------------------------------------------------


def test_decorator_builds_a_registered_transformation_class() -> None:
    @transformation("unit_double")
    def double(records: List[int], runtime_params: Dict[str, Any]) -> List[int]:
        """Double every value by a factor."""
        return [r * runtime_params.get("factor", 2) for r in records]

    assert isinstance(double, type) and issubclass(double, BaseTransformation)
    assert double.name == "unit_double"
    assert double.__name__ == "double"
    assert double.__doc__ == "Double every value by a factor."
    assert double.__module__ == __name__
    assert transformation_registry.get("unit_double") is double
    assert double().apply([1, 2], {"factor": 3}) == [3, 6]
    assert repr(double()) == "double(name='unit_double')"


def test_decorator_default_doc_and_duplicate_name() -> None:
    @transformation("unit_nodoc")
    def nodoc(records: Any, runtime_params: Any) -> Any:
        return records

    assert nodoc.__doc__ == "Transformation: unit_nodoc"
    with pytest.raises(ValueError, match="already registered"):
        transformation("unit_nodoc")(lambda records, params: records)


# -- declared inside a hook ------------------------------------------------------------


def _declare_in_hook(factor: int) -> Any:
    # What define_transformations does when it declares its step itself: the runner
    # calls it again before every step, so this runs once per step.
    @transformation("unit_in_hook")
    def scaled(records: List[int], runtime_params: Dict[str, Any]) -> List[int]:
        return [r * factor for r in records]

    return scaled


def _declare_class_in_hook() -> Any:
    class InHook(BaseTransformation):
        name = "unit_class_in_hook"

        def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
            return records

    return InHook


def test_the_same_declaration_in_a_hook_registers_again_and_the_newest_wins() -> None:
    first = _declare_in_hook(2)
    second = _declare_in_hook(3)  # used to raise "already registered"
    assert transformation_registry.get("unit_in_hook") is second
    assert first().apply([1], {}) == [2] and second().apply([1], {}) == [3]

    again = _declare_class_in_hook()
    assert _declare_class_in_hook() is not again
    assert transformation_registry.get("unit_class_in_hook") is not again


def test_another_function_under_the_name_of_a_hook_declared_one_is_refused() -> None:
    _declare_in_hook(2)
    with pytest.raises(ValueError, match="'unit_in_hook' is already registered"):
        transformation("unit_in_hook")(lambda records, params: records)

    _declare_class_in_hook()
    with pytest.raises(ValueError, match="'unit_class_in_hook' is already registered"):

        class Other(BaseTransformation):
            name = "unit_class_in_hook"

            def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
                return records


def test_a_module_imported_a_second_time_registers_its_transformations_again(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Discovery importing a file whose module was dropped from sys.modules (a test, or
    # `reflowfy test path.py` after discovery) used to fail it: "already registered".
    import importlib
    import sys

    (tmp_path / "unit_reimported.py").write_text(
        "from reflowfy import BaseTransformation, transformation\n"
        "@transformation('unit_reimported_fn')\n"
        "def fn(records, params):\n"
        "    return records\n"
        "class Cls(BaseTransformation):\n"
        "    name = 'unit_reimported_cls'\n"
        "    def apply(self, records, runtime_params):\n"
        "        return records\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    first = importlib.import_module("unit_reimported")
    del sys.modules["unit_reimported"]
    second = importlib.import_module("unit_reimported")

    assert first.Cls is not second.Cls
    assert transformation_registry.get("unit_reimported_cls") is second.Cls
    assert transformation_registry.get("unit_reimported_fn") is second.fn
    monkeypatch.delitem(sys.modules, "unit_reimported")
