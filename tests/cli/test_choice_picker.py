"""The arrow-key picker, in a real terminal: `reflowfy test` runs in a
pseudo-terminal and the test presses the keys a user would."""

import os
import re
import select
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Sequence, Tuple

import pytest

from tests.cli import pipelines as P

pty = pytest.importorskip("pty")  # POSIX only

DOWN, UP, ENTER, ESC = "\x1b[B", "\x1b[A", "\r", "\x1b"

PICKY = """
from typing import Any, List, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
from reflowfy.core.runtime_params import Param
from transformations.record_seen import record_seen


class PickyParams(RuntimeParams, total=False):
    env: Annotated[NotRequired[Literal["dev", "staging", "prod"]], Param("target", default="dev")]
    level: Required[Literal[1, 2, 3]]
    region: NotRequired[Literal["eu", "us"]]


class Picky(AbstractPipeline[PickyParams]):
    name = "picky"

    def define_source(self, runtime_params: PickyParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: PickyParams) -> Any:
        return [record_seen]

    def define_destination(self, records: List[Any], runtime_params: PickyParams) -> Any:
        return console_destination()
"""


def in_terminal(
    argv: Sequence[str], cwd: Path, env: Dict[str, str], script: List[Tuple[str, str]]
) -> Tuple[int, str]:
    """Run ``argv`` on a pseudo-terminal. For each (text, keys): wait until ``text``
    has been printed since the last step, then type ``keys``."""
    master, slave = pty.openpty()
    proc = subprocess.Popen(
        argv, cwd=cwd, env={**env, "TERM": "xterm"}, stdin=slave, stdout=slave, stderr=slave
    )
    os.close(slave)
    seen, start = "", 0
    deadline = time.monotonic() + 120

    def read_some(timeout: float) -> None:
        nonlocal seen
        ready, _, _ = select.select([master], [], [], timeout)
        if ready:
            try:
                seen += os.read(master, 4096).decode(errors="replace")
            except OSError:  # the child closed the terminal
                pass

    for text, keys in script:
        while text not in seen[start:]:
            if time.monotonic() > deadline or proc.poll() is not None:
                read_some(0.5)
                proc.kill()
                raise AssertionError(f"never saw {text!r}; output:\n{seen}")
            read_some(0.2)
        start = seen.index(text, start) + len(text)
        time.sleep(0.2)  # the picker is in raw mode once its list is drawn
        os.write(master, keys.encode())
    while proc.poll() is None and time.monotonic() < deadline:
        read_some(0.2)
    read_some(0.2)
    os.close(master)
    if proc.poll() is None:
        proc.kill()
        raise AssertionError(f"still running; output:\n{seen}")
    return proc.returncode, re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", seen)


@pytest.fixture
def proj(project):
    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("picky", PICKY)
    return project


def run(proj, script, *args):
    env = {k: v for k, v in proj.env.items() if k != "REFLOWFY_NO_MENU"}
    return in_terminal([*proj.command, "test", "picky", "--dry-run", *args], proj.path, env, script)


def test_arrows_and_enter_pick_each_value(proj):
    code, out = run(
        proj,
        [
            ("Enter picks", DOWN + DOWN + ENTER),  # env: dev → staging → prod
            ("Enter picks", DOWN + ENTER),  # level: 1 → 2
            ("Enter picks", DOWN + DOWN + ENTER),  # region: (leave unset) → eu → us
        ],
    )
    assert code == 0, out
    params = proj.seen()[0]["params"]
    assert (params["env"], params["level"], params["region"]) == ("prod", 2, "us")
    assert "env = 'prod'" in out and "level = 2" in out


def test_enter_alone_takes_the_default_and_leaves_an_optional_unset(proj):
    code, out = run(proj, [("Enter picks", ENTER), ("Enter picks", ENTER), ("Enter picks", ENTER)])
    assert code == 0, out
    params = proj.seen()[0]["params"]
    assert params["env"] == "dev" and params["level"] == 1
    assert "region" not in params


def test_escape_cancels_the_run(proj):
    code, out = run(proj, [("Enter picks", ESC)])
    assert code != 0
    assert "Aborted" in out
    assert proj.seen() == []


def test_flags_skip_the_picker(proj):
    code, out = run(proj, [("Enter picks", UP + ENTER)], "-p", "env=staging", "-p", "level=3")
    assert code == 0, out
    params = proj.seen()[0]["params"]
    assert (params["env"], params["level"]) == ("staging", 3)
    assert "region" not in params  # the one picker shown was region's, at (leave unset)


def test_no_menu_env_keeps_the_typed_prompt(proj):
    env = {**proj.env, "REFLOWFY_NO_MENU": "1"}
    code, out = in_terminal(
        [*proj.command, "test", "picky", "--dry-run"],
        proj.path,
        env,
        [("→ env", "3\r"), ("→ level", "2\r"), ("→ region", "\r")],
    )
    assert code == 0, out
    assert "Enter picks" not in out
    params = proj.seen()[0]["params"]
    assert (params["env"], params["level"]) == ("prod", 2)


TWO = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class First(AbstractPipeline[RuntimeParams]):
    name = "first"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class Second(First):
    name = "second"
"""


def test_several_pipelines_in_a_file_are_picked(proj):
    proj.write_pipeline("two", TWO)
    env = {k: v for k, v in proj.env.items() if k != "REFLOWFY_NO_MENU"}
    argv = [*proj.command, "test", "src/pipelines/two.py", "--dry-run"]
    code, out = in_terminal(argv, proj.path, env, [("Enter picks", DOWN + ENTER)])
    assert code == 0, out
    assert "Testing second" in out
    assert "Select pipeline number" not in out


if sys.platform == "win32":  # pragma: no cover
    pytestmark = pytest.mark.skip("pseudo-terminals are POSIX only")
