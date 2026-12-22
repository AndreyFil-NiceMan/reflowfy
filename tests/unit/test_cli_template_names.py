"""Plan Tier 3: every `reflowfy new` template renders valid Python for every name shape,
and a name that cannot be valid is refused before anything is written."""

import ast
from pathlib import Path

import pytest
from typer.testing import CliRunner

from reflowfy.cli.main import app

KINDS = [["pipeline"], ["pipeline", "--push"], ["source"], ["destination"], ["transformation"]]
GOOD = ["a", "a_b_c", "x9", "_private", "CamelName"]
BAD = ["class", "lambda", "9lives", "Bad-Name", "with space"]


@pytest.fixture(autouse=True)
def _in_tmp(tmp_path, monkeypatch) -> None:
    (tmp_path / "src" / "pipelines").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)


def _python_files(root: Path):
    return sorted(p for p in root.rglob("*.py") if "__pycache__" not in p.parts)


@pytest.mark.parametrize("kind", KINDS, ids=lambda k: "-".join(k))
@pytest.mark.parametrize("name", GOOD)
def test_every_template_parses_for_every_name_shape(tmp_path, kind, name):
    result = CliRunner().invoke(app, ["new", *kind, name])
    assert result.exit_code == 0, result.output
    written = _python_files(tmp_path)
    assert written, result.output
    for path in written:
        ast.parse(path.read_text(), filename=str(path))
    assert any(name in path.stem for path in written)


@pytest.mark.parametrize("kind", KINDS, ids=lambda k: "-".join(k))
@pytest.mark.parametrize("name", BAD)
def test_a_name_python_cannot_use_is_refused_with_nothing_written(tmp_path, kind, name):
    result = CliRunner().invoke(app, ["new", *kind, name])
    assert result.exit_code == 2, result.output
    assert "not a valid" in result.output
    assert _python_files(tmp_path) == []
