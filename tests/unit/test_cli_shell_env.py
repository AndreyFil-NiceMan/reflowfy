"""`reflowfy test` tells the user's shell settings from the project's .env."""

import reflowfy.cli
from reflowfy.cli.commands import test as test_cmd


def test_a_setting_from_the_shell_counts(monkeypatch):
    monkeypatch.setattr(reflowfy.cli, "SHELL_ENV", frozenset({"LOG_JSON"}))
    monkeypatch.setenv("LOG_JSON", "true")
    assert test_cmd._shell_set("LOG_JSON") is True


def test_a_setting_only_the_env_file_gave_does_not(monkeypatch):
    monkeypatch.setattr(reflowfy.cli, "SHELL_ENV", frozenset())
    monkeypatch.setenv("LOG_JSON", "true")  # what load_dotenv did
    assert test_cmd._shell_set("LOG_JSON") is False
