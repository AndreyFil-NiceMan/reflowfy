"""The commands find the project from any folder in it, and say so when there is none."""

import importlib.util
import logging
import os
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

import reflowfy.cli.main as main_mod
from reflowfy import pipeline_registry
from reflowfy.cli.main import app
from reflowfy.cli.project import outside_project_note, project_root
from reflowfy.core import pipeline_discovery
from reflowfy.cli.utils import console, one_line_load_failures

runner = CliRunner()
DISCOVERY = "reflowfy.core.pipeline_discovery"


@pytest.fixture(autouse=True)
def _wide(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(console, "_width", 400)
    monkeypatch.delenv("PIPELINE_MODULE", raising=False)


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "proj"
    (root / "src/pipelines/deep").mkdir(parents=True)
    monkeypatch.chdir(root / "src/pipelines/deep")
    return root


@pytest.fixture
def no_pipelines(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing registered, this checkout's own ``pipelines/`` included, and none of what
    other tests' pipelines left broken."""
    monkeypatch.setattr(pipeline_discovery, "_scan_directory", lambda module, label: 0)
    for name in ("_pipelines", "_failures", "_conflicts"):
        monkeypatch.setattr(pipeline_registry, name, {})
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})


def test_the_root_is_found_from_a_subfolder(
    project: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert project_root() == project
    assert f"run this from {project}." in outside_project_note()
    monkeypatch.chdir(project)
    assert project_root() == Path(".") and outside_project_note() == ""
    monkeypatch.chdir(tmp_path)
    assert project_root() == Path(".")
    assert "make a project with `reflowfy init`" in outside_project_note()
    monkeypatch.setenv("PIPELINE_MODULE", "mine")  # the pipelines are where it says
    assert outside_project_note() == ""


@pytest.mark.parametrize(
    "kind, folder",
    [
        ("pipeline", "pipelines"),
        ("source", "sources"),
        ("destination", "destinations"),
        ("transformation", "transformations"),
    ],
)
def test_new_writes_into_the_project_from_a_subfolder(
    project: Path, kind: str, folder: str
) -> None:
    result = runner.invoke(app, ["new", kind, "orders_x"])
    assert result.exit_code == 0, result.output
    assert (project / "src" / folder / "orders_x.py").exists()
    assert not (Path.cwd() / "src").exists() and not (Path.cwd() / "tests").exists()
    assert (project / "tests/test_orders_x.py").exists() == (kind == "pipeline")
    assert "not in a reflowfy project" not in result.output


def test_new_outside_a_project_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(app, ["new", "source", "orders_x"])
    assert result.exit_code == 0, result.output
    assert "is not in a reflowfy project" in result.output and "reflowfy init" in result.output
    assert (tmp_path / "src/sources/orders_x.py").exists()


@pytest.mark.parametrize("args", [["test", "orders", "--no-input"], ["validate"]])
def test_no_pipeline_from_a_subfolder_names_the_folder_to_run_in(
    project: Path, no_pipelines: None, args: Any
) -> None:
    result = runner.invoke(app, args)
    assert result.exit_code == 1
    assert f"run this from {project}." in result.output


def test_an_empty_project_is_not_told_to_move(
    project: Path, no_pipelines: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(project)
    for args in (["test", "orders", "--no-input"], ["validate"]):
        result = runner.invoke(app, args)
        assert result.exit_code == 1 and "run this from" not in result.output


def test_the_cli_reads_both_env_files_of_the_project(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    names = ("ROOT_PROBE_A", "ROOT_PROBE_B")
    for name in names:
        monkeypatch.delenv(name, raising=False)
    (project / ".env").write_text("ROOT_PROBE_A=env\n")
    (project / ".env.pipelines").write_text("ROOT_PROBE_A=pipelines\nROOT_PROBE_B=mine\n")
    spec = importlib.util.spec_from_file_location("root_cli_main", main_mod.__file__)
    assert spec is not None and spec.loader is not None
    try:
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
        assert [os.environ.get(n) for n in names] == ["env", "mine"]  # .env wins
    finally:
        for name in names:
            os.environ.pop(name, None)


def test_build_from_a_subfolder_does_not_say_there_is_no_env_file(
    project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("REGISTRY", raising=False)
    (project / ".env").write_text("PROJECT=x\n")
    assert "No .env file found" not in runner.invoke(app, ["build"]).output


# ----- a file that does not import ----------------------------------------------------


def _log_failure() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        logging.getLogger(DISCOVERY).warning("Failed to load it", exc_info=True)


def test_a_load_failure_is_one_line_unless_debugging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kept = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            kept.append(record.exc_info is not None)

    handler = Keep()
    logging.getLogger(DISCOVERY).addHandler(handler)
    try:
        monkeypatch.setenv("LOG_LEVEL", "INFO")
        with one_line_load_failures():
            _log_failure()
        _log_failure()  # a service's log keeps it
        monkeypatch.setenv("LOG_LEVEL", "debug")
        with one_line_load_failures():
            _log_failure()
    finally:
        logging.getLogger(DISCOVERY).removeHandler(handler)
    assert kept == [False, True, True]
