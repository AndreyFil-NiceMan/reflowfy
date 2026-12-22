"""Plan row 3: `reflowfy new ...` writes code that imports, tests and type-checks."""

import json
import os
import shutil
import sys
from pathlib import Path

import pytest

from tests.cli.conftest import run

KINDS = {
    "pipeline": "src/pipelines/{}.py",
    "source": "src/sources/{}.py",
    "destination": "src/destinations/{}.py",
    "transformation": "src/transformations/{}.py",
}


def _new(project, kind, name, *extra):
    result = project.cli("new", kind, name, *extra)
    assert result.code == 0, str(result)
    assert (project.path / KINDS[kind].format(name)).is_file()
    return result


@pytest.mark.parametrize("push", [False, True], ids=["pipeline", "push"])
def test_new_pipeline_runs_and_says_what_to_implement(project, push):
    name = "order_push" if push else "orders"
    _new(project, "pipeline", name, *(["--push"] if push else []))
    params = ["-p", 'records=[{"id": 1}]'] if push else []
    missing = "define_destination" if push else "define_source"
    for target in (name, f"src/pipelines/{name}.py"):
        result = project.cli("test", target, "--no-input", "--fail-fast", *params)
        assert result.code == 1, str(result)
        assert f"{missing} is not implemented for {name}" in result.text


@pytest.mark.parametrize("push", [False, True], ids=["pipeline", "push"])
def test_new_pipeline_tests_are_marked_until_implemented(project, push):
    name = "order_push" if push else "orders"
    _new(project, "pipeline", name, *(["--push"] if push else []))
    assert (project.path / f"tests/test_{name}.py").is_file()
    result = project.pytest(f"tests/test_{name}.py")
    assert result.code == 0, str(result)
    assert "xfailed" in result.out and "failed" not in result.out.replace("xfailed", "")


def test_every_kind_imports_and_the_project_still_runs(project):
    """Discovery imports every module under src/: a generated file that fails to import,
    or registers a name twice, breaks every pipeline of the project."""
    _new(project, "pipeline", "orders")
    _new(project, "pipeline", "order_push", "--push")
    _new(project, "source", "warehouse")
    _new(project, "destination", "audit_log")
    _new(project, "transformation", "add_tax")
    result = project.cli("test", "my_pipeline", "--no-input", "--dry-run")
    assert result.code == 0, str(result)

    imports = run(
        [
            sys.executable,
            "-c",
            "import sys; sys.path.insert(0, 'src');"
            "import sources.warehouse, destinations.audit_log, transformations.add_tax;"
            "import pipelines.orders, pipelines.order_push",
        ],
        project.path,
        project.env,
    )
    assert imports.code == 0, str(imports)


def test_multi_word_names(project):
    _new(project, "pipeline", "sync_daily_orders_v2")
    text = (project.path / "src/pipelines/sync_daily_orders_v2.py").read_text()
    assert "class SyncDailyOrdersV2Pipeline(" in text
    assert 'name = "sync_daily_orders_v2"' in text


@pytest.mark.parametrize("kind", list(KINDS))
def test_duplicate_is_refused_and_the_file_kept(project, kind):
    _new(project, kind, "dup_me")
    path = project.path / KINDS[kind].format("dup_me")
    path.write_text(path.read_text() + "\n# mine\n")
    result = project.cli("new", kind, "dup_me")
    assert result.code == 1, str(result)
    assert "already exists" in result.text
    assert path.read_text().endswith("# mine\n")


@pytest.mark.parametrize("kind", list(KINDS))
@pytest.mark.parametrize("name", ["Bad-Name", "123x", "class", "with space"])
def test_invalid_name_is_refused(project, kind, name):
    result = project.cli("new", kind, name)
    assert result.code == 2, str(result)
    assert f"not a valid {kind} name" in result.text
    assert not (project.path / KINDS[kind].format(name)).exists()


def test_generated_pipelines_type_check(project, import_root):
    """The templates stay typed: pyright, in strict mode, finds no error in what init and
    new write."""
    pyright = shutil.which("pyright", path=str(Path(sys.executable).parent))
    if pyright is None:
        pytest.skip("pyright is not installed")
    _new(project, "pipeline", "orders")
    _new(project, "pipeline", "order_push", "--push")
    _new(project, "source", "warehouse")
    _new(project, "destination", "audit_log")
    _new(project, "transformation", "add_tax")
    config = {
        "include": ["src"],
        "extraPaths": ["src", str(import_root)],
        "typeCheckingMode": "strict",
    }
    (project.path / "pyrightconfig.json").write_text(json.dumps(config))
    # pyright may fetch its node runtime on first use: give it the real network.
    env = {k: v for k, v in project.env.items() if "proxy" not in k.lower()}
    env.update({k: v for k, v in os.environ.items() if "proxy" in k.lower()})
    result = run(
        [pyright, "--outputjson", "--pythonpath", sys.executable],
        project.path,
        env,
    )
    report = json.loads(result.out)
    errors = [d for d in report["generalDiagnostics"] if d["severity"] == "error"]
    assert errors == [], json.dumps(errors, indent=1)


def test_a_new_project_reports_mistakes_as_you_type(project, import_root):
    """init turns type checking on: with the project's own settings its files are clean, and
    a forgotten return and a misspelled hook (the templates' @override) are errors."""
    pyright = shutil.which("pyright", path=str(Path(sys.executable).parent))
    if pyright is None:
        pytest.skip("pyright is not installed")
    _new(project, "pipeline", "orders")
    settings = project.path / "pyproject.toml"
    text = settings.read_text()
    assert 'extraPaths = ["src"]' in text
    # An editable install cannot be followed; a user's project has reflowfy in its .venv.
    settings.write_text(
        text.replace('extraPaths = ["src"]', f'extraPaths = ["src", "{import_root}"]')
    )
    env = {k: v for k, v in project.env.items() if "proxy" not in k.lower()}
    env.update({k: v for k, v in os.environ.items() if "proxy" in k.lower()})

    def errors() -> list[str]:
        argv = [pyright, "--outputjson", "--pythonpath", sys.executable]
        report = json.loads(run(argv, project.path, env).out)
        found = [d for d in report["generalDiagnostics"] if d["severity"] == "error"]
        return [f"{Path(d['file']).name}: {d['message']}" for d in found]

    assert errors() == []

    orders = project.path / "src/pipelines/orders.py"
    code = orders.read_text().replace("def define_transformations(", "def define_transformation(")
    raises = 'raise PipelineError("define_source is not implemented for orders")'
    assert raises in code
    orders.write_text(code.replace(raises, "print(runtime_params)"))
    said = "\n".join(errors())
    assert 'Method "define_transformation" is marked as override' in said, said
    assert "must return value on all code paths" in said, said


def test_generated_transformation_runs_in_a_pipeline(project):
    _new(project, "transformation", "add_tax")
    project.write_pipeline(
        "taxed",
        """
        from typing import Any, List

        from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
        from transformations.add_tax import add_tax


        class Taxed(AbstractPipeline[RuntimeParams]):
            name = "taxed"

            def define_source(self, runtime_params: RuntimeParams) -> Any:
                return mock_source([{"id": i} for i in range(3)])

            def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
                return [add_tax]

            def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
                return console_destination()
        """,
    )
    result = project.cli("test", "taxed", "--no-input", "--dry-run", "-v")
    assert result.code == 0, str(result)
    assert "add_tax" in result.text
