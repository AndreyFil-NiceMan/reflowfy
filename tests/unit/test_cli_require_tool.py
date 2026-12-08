"""Commands that run docker/kubectl/helm say so when the tool is missing (no traceback)."""

import pytest
from typer.testing import CliRunner

from reflowfy.cli import utils
from reflowfy.cli.main import app

runner = CliRunner()


@pytest.fixture
def no_tools(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(utils, "_which", lambda name: None)


@pytest.mark.real_tools
@pytest.mark.parametrize(
    "args, tool",
    [(["run"], "docker"), (["run", "-d"], "docker"), (["check"], "kubectl")],
)
def test_a_missing_tool_is_a_clear_error(no_tools, args, tool):
    result = runner.invoke(app, args)
    assert result.exit_code == 1
    assert f"'{tool}' was not found on PATH" in result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)


@pytest.mark.real_tools
def test_require_tool_returns_the_path(monkeypatch):
    monkeypatch.setattr(utils, "_which", lambda name: f"/opt/bin/{name}")
    assert utils.require_tool("helm", "deploy") == "/opt/bin/helm"


@pytest.mark.real_tools
def test_an_unknown_tool_gets_a_generic_hint(no_tools):
    import typer

    with pytest.raises(typer.Exit):
        utils.require_tool("oc", "expose routes")


def test_check_passes_kubectls_failure_on(monkeypatch):
    import subprocess
    from unittest.mock import MagicMock

    monkeypatch.setattr(subprocess, "run", MagicMock(return_value=MagicMock(returncode=3)))
    result = runner.invoke(app, ["check"])
    assert result.exit_code == 3
    assert "kubectl failed (exit 3)" in result.output
