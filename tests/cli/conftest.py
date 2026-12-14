"""Harness for the real-CLI suite: the ``reflowfy`` command as a user runs it.

Every test here runs the CLI as a separate process, inside a project made by
``reflowfy init``, with nothing stubbed: discovery, the registry, the generated code and
its own tests, exit codes and the real stdout/stderr. The in-process ``CliRunner`` tests
in ``tests/unit`` cannot see any of that (docs/superpowers/plans/2026-12-08-cli-test-plan.md).

The command is the venv's ``reflowfy`` entry point when the package is installed (``uv
sync``), else ``python -m reflowfy.cli.main`` from the checkout (CI installs the
dependencies only; ``REFLOWFY_CLI_FROM_SOURCE=1`` forces this mode locally). Either way the project imports reflowfy and nothing else from this
repository: the repo root's own ``pipelines/`` would shadow the project's.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional

import pytest

REPO = Path(__file__).resolve().parents[2]
TIMEOUT = 120

#: A proxy nothing listens on: an unexpected network call fails at once, loudly.
DEAD_PROXY = "http://127.0.0.1:9"


def _executable() -> Optional[Path]:
    exe = Path(sys.executable).parent / "reflowfy"
    if os.environ.get("REFLOWFY_CLI_FROM_SOURCE") or not exe.exists():
        return None
    return exe


@dataclass
class Result:
    code: int
    out: str
    err: str
    args: List[str]

    @property
    def text(self) -> str:
        return self.out + self.err

    @property
    def json(self) -> Any:
        return json.loads(self.out)

    def __str__(self) -> str:  # what an assertion message shows
        return f"$ {' '.join(self.args)}\n-> exit {self.code}\n{self.out}\n{self.err}"


@pytest.fixture(scope="session")
def import_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A directory holding only reflowfy's own packages (for PYTHONPATH, and for pyright,
    which cannot follow an editable install's import hook)."""
    root = tmp_path_factory.mktemp("import_root")
    for name in ("reflowfy", "reflowfy_pytest"):
        (root / name).symlink_to(REPO / name, target_is_directory=True)
    return root


@pytest.fixture(scope="session")
def cli_command() -> List[str]:
    """How to start the CLI: the installed executable, else the module from the checkout."""
    exe = _executable()
    if exe is not None:
        return [str(exe)]
    return [sys.executable, "-m", "reflowfy.cli.main"]


@pytest.fixture(scope="session")
def base_env(import_root: Path, tmp_path_factory: pytest.TempPathFactory) -> Dict[str, str]:
    """A clean environment: none of the developer's reflowfy settings leak in (nor the docs
    `reflowfy docs update` downloaded into their cache)."""
    keep = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "SYSTEMROOT", "UV_CACHE_DIR")
    env = {k: os.environ[k] for k in keep if k in os.environ}
    env.update(
        HTTP_PROXY=DEAD_PROXY,
        HTTPS_PROXY=DEAD_PROXY,
        http_proxy=DEAD_PROXY,
        https_proxy=DEAD_PROXY,
        NO_PROXY="",
        no_proxy="",
        NO_COLOR="1",
        TERM="dumb",
        COLUMNS="200",
        PYTHONDONTWRITEBYTECODE="1",
        XDG_CACHE_HOME=str(tmp_path_factory.mktemp("xdg_cache")),
    )
    if _executable() is None:
        env["PYTHONPATH"] = str(import_root)
    if os.environ.get("E2E_CLI_COVERAGE_RCFILE"):  # the e2e gate measures each CLI run
        env["COVERAGE_PROCESS_START"] = os.environ["E2E_CLI_COVERAGE_RCFILE"]
    return env


def run(argv: List[str], cwd: Path, env: Dict[str, str], input: Optional[str] = None) -> Result:
    proc = subprocess.run(
        argv,
        cwd=cwd,
        env=env,
        input=input if input is not None else "",
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
        check=False,
    )
    return Result(proc.returncode, proc.stdout, proc.stderr, argv)


@dataclass
class Project:
    """A scaffolded project and the CLI pointed at it."""

    path: Path
    command: List[str]
    env: Dict[str, str]

    def cli(
        self,
        *args: str,
        input: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        cwd: Optional[Path] = None,
    ) -> Result:
        return run([*self.command, *args], cwd or self.path, {**self.env, **(env or {})}, input)

    def pytest(self, *args: str) -> Result:
        """The project's own tests, as `uv run pytest` would run them there."""
        # -p reflowfy_pytest: by name, for a checkout where reflowfy is not installed (CI).
        argv = [sys.executable, "-m", "pytest", "-q", "-p", "reflowfy_pytest"]
        argv += ["-p", "no:cacheprovider", "-p", "no:randomly", *args]
        return run(argv, self.path, self.env)

    def write(self, rel: str, body: str) -> Path:
        path = self.path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(body).lstrip())
        return path

    def write_pipeline(self, name: str, body: str, folder: str = "pipelines") -> Path:
        return self.write(f"src/{folder}/{name}.py", body)

    def seen(self) -> List[Dict[str, Any]]:
        """What the ``record_seen`` transformation (tests/cli/pipelines.py) wrote, per call."""
        path = self.path / "seen.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines()]


@pytest.fixture(scope="module")
def _scaffold(
    tmp_path_factory: pytest.TempPathFactory, cli_command: List[str], base_env: Dict[str, str]
) -> Path:
    """`reflowfy init` once per module; tests get a copy."""
    path = tmp_path_factory.mktemp("scaffold") / "proj"
    result = run([*cli_command, "init", str(path), "--no-lock"], path.parent, base_env)
    assert result.code == 0, str(result)
    return path


@pytest.fixture(scope="session")
def latest_typer_python(tmp_path_factory):
    """A venv with reflowfy's dependencies and the newest typer, which is what
    `pip install reflowfy` gets (the lock pins 0.24; 0.29+ vendors its own click)."""
    python = tmp_path_factory.mktemp("latest_typer") / "venv" / "bin" / "python"
    subprocess.run(
        ["uv", "venv", "-q", str(python.parent.parent), "--python", sys.executable],
        check=True,
        timeout=120,
    )
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "-q",
            "--python",
            str(python),
            "-r",
            str(REPO / "pyproject.toml"),
            "typer>=0.29",
        ],
        check=True,
        timeout=600,
    )
    return python


@pytest.fixture
def project(
    _scaffold: Path, tmp_path: Path, cli_command: List[str], base_env: Dict[str, str]
) -> Iterator[Project]:
    path = tmp_path / "proj"
    shutil.copytree(_scaffold, path, symlinks=True)
    yield Project(path, cli_command, base_env)


@pytest.fixture
def cli_anywhere(
    tmp_path: Path, cli_command: List[str], base_env: Dict[str, str]
) -> Callable[..., Result]:
    """The CLI in an empty directory (no project)."""

    def call(*args: str, cwd: Optional[Path] = None) -> Result:
        return run([*cli_command, *args], cwd or tmp_path, base_env)

    return call


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "cli: runs the reflowfy executable in a scaffolded project (tests/cli)"
    )


def pytest_collection_modifyitems(items: List[pytest.Item]) -> None:
    here = Path(__file__).parent
    for item in items:
        if here in Path(str(item.fspath)).parents:
            item.add_marker(pytest.mark.cli)
