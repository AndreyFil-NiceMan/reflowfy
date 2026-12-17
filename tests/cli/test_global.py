"""Plan row 1: the global options and every command's --help."""

import pytest

import reflowfy

COMMANDS = ["init", "new", "run", "build", "check", "deploy", "test", "validate"]


@pytest.mark.parametrize("args", [["--version"], ["-v"], ["version"]])
def test_version(cli_anywhere, args):
    result = cli_anywhere(*args)
    assert result.code == 0, str(result)
    assert result.out.strip() == f"reflowfy {reflowfy.__version__}"


def test_help_lists_every_command(cli_anywhere):
    result = cli_anywhere("--help")
    assert result.code == 0, str(result)
    for command in COMMANDS:
        assert command in result.out


@pytest.mark.parametrize("command", COMMANDS)
def test_command_help(cli_anywhere, command):
    result = cli_anywhere(command, "--help")
    assert result.code == 0, str(result)
    assert "Usage" in result.out


@pytest.mark.parametrize("what", ["pipeline", "source", "destination", "transformation"])
def test_new_subcommand_help(cli_anywhere, what):
    result = cli_anywhere("new", what, "--help")
    assert result.code == 0, str(result)


def test_unknown_command_is_a_usage_error(cli_anywhere):
    result = cli_anywhere("no-such-command")
    assert result.code == 2, str(result)
