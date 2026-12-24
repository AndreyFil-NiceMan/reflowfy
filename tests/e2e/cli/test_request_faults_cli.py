"""``reflowfy init``, ``test``, ``run`` and ``deploy``: the faults of the 2026-12-23 bug hunt."""

from pathlib import Path

import pytest

from tests.cli.conftest import Project
from tests.e2e.cli.request_faults import (
    FROZEN,
    check_a_step_frozen_twice,
    check_the_options_of_a_database_url,
)
from tests.e2e.cli.test_cov_a_cli_commands import _tools, flat

READS = """
import os
from typing import Any, Dict, List, Literal

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
from reflowfy.core.runtime_params import Param


class ReadsParams(RuntimeParams, total=False):
    shape: Annotated[NotRequired[Dict[str, Any]], Param(default={"region": "eu", "on": True})]
    ids: Annotated[NotRequired[List[int]], Param(default=[1, 2])]
    note: Annotated[NotRequired[str], Param(default="as it was")]
    level: Annotated[NotRequired[Literal["low", 1]], Param(default="low")]


class Reads(AbstractPipeline[ReadsParams]):
    name = "cli_reads"

    def define_source(self, runtime_params: ReadsParams) -> Any:
        return mock_source([{"id": 1, "word": os.environ.get("ORDERS_WORD")}])

    def define_transformations(self, records: List[Any], runtime_params: ReadsParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ReadsParams) -> Any:
        print("given", *(repr(runtime_params.get(name)) for name in ("shape", "ids", "note", "level")))
        print("word", records[0]["data"]["word"])
        return console_destination()
"""


def test_a_step_frozen_twice_in_a_chain(project: Project) -> None:
    check_a_step_frozen_twice(project)


def test_a_replay_unlike_the_recorded_run_is_said(project: Project) -> None:
    project.write_pipeline("cli_frozen", FROZEN)
    fixture = "tests/fixtures/first.json"
    saved = project.cli("test", "cli_first_call", "--no-input", "--save-fixture", fixture)
    assert saved.code == 0, str(saved)
    assert "other records than the run just recorded" in flat(saved), str(saved)


def test_enter_takes_the_default_of_a_dict(project: Project) -> None:
    """The dict's default was shown as Python writes it, and refused when read back."""
    pytest.importorskip("pty")  # POSIX only
    from tests.cli.test_choice_picker import in_terminal

    project.write_pipeline("cli_reads", READS)
    code, out = in_terminal(
        [*project.command, "test", "cli_reads"],
        project.path,
        project.env,
        [("→ shape", "\r"), ("→ ids", "[3, 4]\r"), ("→ note", "\r"), ("low", "\r")],
    )
    assert code == 0 and "given {'region': 'eu', 'on': True} [3, 4] 'as it was' 'low'" in out, out
    assert '{"region": "eu", "on": true}' in out, out
    # A number among text choices is that number.
    named = project.cli("test", "cli_reads", "--no-input", "-p", "level=1")
    assert named.code == 0 and "[1, 2] 'as it was' 1" in named.text, str(named)


def test_a_dollar_in_a_value_is_what_the_containers_get(project: Project, tmp_path: Path) -> None:
    project.write_pipeline("cli_reads", READS)
    (project.path / ".env.pipelines").write_text("# mine\nORDERS_WORD='pa$HOME'\n")
    new = project.cli("test", "cli_reads", "--no-input")
    assert new.code == 0 and "word 'pa$HOME'" in new.text, str(new)

    # A project made before: Compose reads its file, and so does the CLI, as a shell would.
    compose = project.path / "docker-compose.yml"
    before = compose.read_text()
    assert before.count("format: raw") == 2
    compose.write_text(before.replace("        format: raw\n", ""))
    old = project.cli("test", "cli_reads", "--no-input")
    assert old.code == 0 and "word pa$HOME" in old.text, str(old)
    env = _tools(tmp_path, docker="exit 0")
    assert "ORDERS_WORD" not in project.cli("run", "-d", env=env).text  # quoted: the same word
    (project.path / ".env.pipelines").write_text("ORDERS_WORD=pa$HOME\n")
    said = project.cli("run", "-d", env=env)
    assert "The containers get ORDERS_WORD without the part from the $ on" in flat(said), str(said)
    assert "pa$HOME" not in said.text, str(said)

    (project.path / ".env.pipelines").unlink()
    quiet = project.cli("run", "-d", env=env)
    assert "ORDERS_WORD" not in quiet.text, str(quiet)


def test_the_options_of_an_external_database(project: Project, tmp_path: Path) -> None:
    check_the_options_of_a_database_url(project, tmp_path)


def test_init_in_another_project_and_in_a_folder_named_as_the_framework(
    project: Project, tmp_path: Path
) -> None:
    (project.path / "Dockerfile.api").write_text("FROM mine\n")
    inside = project.cli("init", "reflowfy", "--no-lock")
    assert inside.code == 0, str(inside)
    made = project.path / "reflowfy"
    assert "FROM mine" not in (made / "Dockerfile.api").read_text()
    assert 'name = "reflowfy-project"' in (made / "pyproject.toml").read_text()

    refused = project.cli("init", str(tmp_path / "new"), "--no-lock", "--name", "café")
    assert refused.code == 2 and "English letters" in flat(refused), str(refused)
    assert not (tmp_path / "new").exists()
