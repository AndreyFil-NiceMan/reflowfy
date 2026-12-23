"""The CLI in the wrong folder, without a name, with a mistyped one, and on its own."""

import re
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from reflowfy import AbstractPipeline, RuntimeParams, pipeline_registry
from reflowfy.cli.commands.preview_inputs import did_you_mean
from reflowfy.cli.main import app
from reflowfy.cli.project import components_dir, not_in_project
from reflowfy.cli.utils import console
from reflowfy.core import pipeline_discovery

NOT_THE_ROOT = "This folder is not the root of a Reflowfy project. Run: cd "
NEW = ["pipeline", "source", "destination", "transformation"]


@pytest.fixture(autouse=True)
def _here(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(console, "_width", 300)
    monkeypatch.setattr(pipeline_discovery, "discover_and_load_pipelines", lambda *a, **k: 0)
    for kept in (
        pipeline_registry._pipelines,
        pipeline_registry._failures,
        pipeline_registry._conflicts,
    ):
        kept.clear()  # the conftest restores them


def cli(*args: str) -> Any:
    return CliRunner().invoke(app, list(args))


def _project(path: Path) -> Path:
    (path / "src" / "pipelines").mkdir(parents=True)
    return path


def _pipeline(pipeline_name: str) -> None:
    class Named(AbstractPipeline[RuntimeParams]):
        name = pipeline_name

        def define_source(self, runtime_params: Any) -> Any: ...

        def define_transformations(self, records: Any, runtime_params: Any) -> Any: ...

        def define_destination(self, records: Any, runtime_params: Any) -> Any: ...


class TestWhereTheProjectIs:
    def test_its_root(self, tmp_path):
        _project(tmp_path)
        assert components_dir() == Path("src")

    def test_a_project_without_src(self, tmp_path):
        (tmp_path / "pipelines").mkdir()
        assert components_dir() == Path(".")
        made = cli("new", "pipeline", "orders")
        assert made.exit_code == 0, made.output
        assert (tmp_path / "pipelines" / "orders.py").is_file()
        assert not (tmp_path / "src").exists()  # it would hide pipelines/

    @pytest.mark.parametrize("folder", ["src", "src/pipelines", "tests"])
    def test_inside_it(self, tmp_path, monkeypatch, folder):
        root = _project(tmp_path / "my proj")
        (root / folder).mkdir(exist_ok=True)
        monkeypatch.chdir(root / folder)
        assert components_dir() is None
        assert not_in_project() == f'{NOT_THE_ROOT}"{root}"'

    def test_above_it(self, tmp_path):
        _project(tmp_path / "one")
        assert not_in_project() == f"{NOT_THE_ROOT}one"
        _project(tmp_path / "two")
        assert not_in_project() == f"{NOT_THE_ROOT}one (or two)"

        flat = tmp_path / "zflat"
        (flat / "pipelines").mkdir(parents=True)  # a project without src/
        assert not_in_project() == f"{NOT_THE_ROOT}one (or two, zflat)"

    def test_a_folder_of_other_code_is_not_the_project(self, tmp_path, monkeypatch):
        (tmp_path / "src" / "sources").mkdir(parents=True)
        (tmp_path / "work" / "etl" / "pipelines").mkdir(parents=True)
        monkeypatch.chdir(tmp_path / "work")
        assert not_in_project() == f"{NOT_THE_ROOT}etl"
        monkeypatch.chdir(tmp_path / "work" / "etl")
        assert components_dir() == Path(".")

    def test_a_project_with_no_pipeline_yet(self, tmp_path):
        (tmp_path / "src").mkdir()
        assert cli("new", "source", "orders").exit_code == 0
        assert (tmp_path / "src" / "sources" / "orders.py").is_file()
        _project(tmp_path / "shop")  # src/ is then a folder of other code beside it
        assert components_dir() is None and not_in_project() == f"{NOT_THE_ROOT}shop"

    def test_pipelines_under_another_name(self, tmp_path, monkeypatch):
        monkeypatch.setenv("PIPELINE_MODULE", "jobs.flows")
        (tmp_path / "proj" / "src" / "jobs" / "flows").mkdir(parents=True)
        assert not_in_project() == f"{NOT_THE_ROOT}proj"

    def test_nowhere_near(self):
        assert not_in_project() == (
            "This folder is not a Reflowfy project. Make one with: reflowfy init"
        )

    def test_a_folder_that_cannot_be_read(self, tmp_path, monkeypatch):
        _project(tmp_path / "shop")
        (tmp_path / "locked").mkdir()
        is_dir = Path.is_dir

        def refuse(self: Path, **kwargs: Any) -> Any:
            if "locked" in self.parts:
                raise PermissionError(self)
            return is_dir(self, **kwargs)

        monkeypatch.setattr(Path, "is_dir", refuse)
        assert not_in_project() == f"{NOT_THE_ROOT}shop"
        monkeypatch.setattr(Path, "iterdir", lambda self: refuse(Path("locked")))
        assert "Make one with: reflowfy init" in not_in_project()


@pytest.mark.parametrize("kind", NEW)
def test_new_outside_the_root_writes_nothing(tmp_path, kind):
    _project(tmp_path / "proj")
    before = sorted(tmp_path.rglob("*"))
    refused = cli("new", kind, "orders")
    assert refused.exit_code == 1, refused.output
    assert f"{NOT_THE_ROOT}proj" in refused.output
    assert sorted(tmp_path.rglob("*")) == before


class TestTestCommand:
    def test_a_mistyped_name(self):
        _pipeline("my_pipeline")
        result = cli("test", "my_pipelin", "--no-input")
        assert result.exit_code == 1
        assert "No pipeline named 'my_pipelin' — did you mean 'my_pipeline'?" in result.output

    def test_nothing_close_is_not_guessed(self):
        assert did_you_mean("orders", ["my_pipeline"]) == ""

    def test_a_pipeline_that_did_not_load_is_not_a_typo(self):
        _pipeline("orders_a")
        pipeline_registry.record_failure("orders_b", ValueError("missing ES_URL"))
        result = cli("test", "orders_b", "--no-input")
        assert "missing ES_URL" in result.output and "did you mean" not in result.output

    def test_no_name_lists_them(self, tmp_path):
        _project(tmp_path)
        _pipeline("orders")
        _pipeline("invoices")
        result = cli("test")
        assert result.exit_code == 2, result.output
        assert "Which pipeline? Run: reflowfy test <name>" in result.output
        assert "Pipelines in this project:\n  invoices\n  orders\n" in result.output

    def test_no_name_in_an_empty_project(self, tmp_path):
        _project(tmp_path)
        result = cli("test")
        assert result.exit_code == 2 and "No pipelines found." in result.output
        assert "not the root" not in result.output

    @pytest.mark.parametrize("args, code", [(["test"], 2), (["test", "x"], 1), (["validate"], 1)])
    def test_the_wrong_folder(self, tmp_path, args, code):
        _project(tmp_path / "proj")
        result = cli(*args)
        assert result.exit_code == code, result.output
        assert f"{NOT_THE_ROOT}proj" in result.output


class TestHelp:
    def test_alone_it_shows_the_help_in_the_order_of_use(self):
        shown = re.sub(r"\x1b\[[\d;]*m", "", cli().output)  # GitHub Actions turns colours on
        assert "Missing command" not in shown
        order = [
            line.split()[1]
            for line in shown.partition("Commands")[2].splitlines()
            if line[2:3].isalpha()
        ]
        assert order == [
            "init",
            "new",
            "test",
            "validate",
            "run",
            "build",
            "deploy",
            "check",
            "analytics",
            "skill",
            "version",
        ]  # one line each: a wrapped description would start a line of its own

    @pytest.mark.parametrize("group", ["new", "skill"])
    def test_so_do_the_groups(self, group):
        shown = cli(group).output
        assert "Commands" in shown and "Missing command" not in shown
