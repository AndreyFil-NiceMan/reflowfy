"""`reflowfy validate`: load the project as the services do and list what is broken."""

import logging
import types
from typing import Any, Iterator, List

import pytest
from typer.testing import CliRunner

from reflowfy import AbstractPipeline, RuntimeParams, pipeline_registry
from reflowfy.cli.commands import validate as validate_mod
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.core import pipeline_discovery
from reflowfy.sources.mock import MockSource

runner = CliRunner()


class _Collect(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """An empty registry; discovery stubbed (the conftest restores registry state)."""
    pipeline_registry._pipelines.clear()
    pipeline_registry._failures.clear()
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", lambda *a, **k: 0)
    monkeypatch.setattr(console, "_width", 250)
    yield


@pytest.fixture
def validated() -> Iterator[List[logging.LogRecord]]:
    """The command's own log records."""
    handler = _Collect()
    validate_mod.logger.addHandler(handler)
    level = validate_mod.logger.level
    validate_mod.logger.setLevel(logging.INFO)
    try:
        yield handler.records
    finally:
        validate_mod.logger.removeHandler(handler)
        validate_mod.logger.setLevel(level)


def _pipeline(name: str, cls_name: str = "P") -> None:
    class Base(AbstractPipeline[RuntimeParams]):
        def define_source(self, runtime_params: Any) -> Any:
            return MockSource(data=[{"id": 1}])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return None

    types.new_class(cls_name, (Base,), {}, lambda ns: ns.update({"name": name}))


def validate() -> Any:
    return runner.invoke(app, ["validate"])


def _event(records: List[logging.LogRecord]) -> logging.LogRecord:
    [record] = [r for r in records if getattr(r, "event", None) == "project_validated"]
    return record


def test_a_clean_project_lists_its_pipelines_and_exits_0(validated):
    _pipeline("val_orders")
    _pipeline("val_accounts")

    result = validate()

    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    assert lines.index("✓ val_accounts") < lines.index("✓ val_orders")  # sorted
    assert "✅ 2 pipeline(s) load cleanly" in result.output
    assert "✗" not in result.output
    event = _event(validated)
    assert (event.__dict__["pipelines"], event.__dict__["problems"]) == (2, 0)
    assert event.getMessage() == "Validated the project: 2 pipeline(s), 0 problem(s)"


def test_every_problem_is_listed_and_exits_1(validated):
    _pipeline("val_fine")
    pipeline_discovery._load_failures["/proj/src/pipelines/broken.py"] = (
        "SyntaxError: invalid syntax (broken.py, line 3)"
    )
    pipeline_registry.record_failure("val_needs_es", ValueError("ES_URL is not set"))
    _pipeline("val_twice", "First")
    _pipeline("val_twice", "Second")

    result = validate()

    assert result.exit_code == 1, result.output
    out = " ".join(result.output.split())
    assert "✓ val_fine" in out and "✓ val_twice" in out
    assert "✗ /proj/src/pipelines/broken.py: SyntaxError: invalid syntax (broken.py, line 3)" in out
    assert "✗ pipeline 'val_needs_es' failed to register: ValueError: ES_URL is not set" in out
    assert "✗ pipeline name 'val_twice' is used by 2 classes:" in out
    assert "❌ 3 problem(s) found" in out
    assert "load cleanly" not in out
    event = _event(validated)
    assert (event.__dict__["pipelines"], event.__dict__["problems"]) == (2, 3)


def test_a_registration_failure_alone_fails_validate(validated):
    """`reflowfy test` only warns about it; validate, a CI check, fails."""
    _pipeline("val_ok")
    pipeline_registry.record_failure("val_broken", KeyError("ES_URL"))

    result = validate()

    assert result.exit_code == 1, result.output
    assert "✗ pipeline 'val_broken' failed to register: KeyError: 'ES_URL'" in result.output
    assert "1 problem(s) found" in result.output


def test_no_pipelines_exits_1(validated):
    result = validate()

    assert result.exit_code == 1, result.output
    assert "No pipelines found (is this a reflowfy project?)" in result.output
    event = _event(validated)
    assert (event.__dict__["pipelines"], event.__dict__["problems"]) == (0, 0)


def test_validate_runs_discovery(monkeypatch):
    calls: List[str] = []

    def discover(*args: Any, **kwargs: Any) -> int:
        calls.append("discover")
        _pipeline("val_discovered")
        return 1

    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", discover)

    result = validate()

    assert calls == ["discover"]
    assert result.exit_code == 0, result.output
    assert "✓ val_discovered" in result.output


def test_validate_is_a_registered_command():
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "validate" in result.output
    assert runner.invoke(app, ["validate", "--help"]).exit_code == 0
