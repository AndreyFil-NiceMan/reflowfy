"""`reflowfy test` against the distributed deployment's sink, and cancelled at its picker.

The CLI runs on the author's machine and never calls the manager. These tests run it from a
project that holds the distributed suite's own pipelines, send to the live sink, and check what
arrives there.
"""

import json
from pathlib import Path
from typing import Any

from tests.cli import conftest as cli_harness
from tests.cli import pipelines as P
from tests.e2e_distributed.conftest import SINK_URL
from tests.e2e_distributed.helpers import Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project
latest_typer_python = cli_harness.latest_typer_python

PIPELINES = Path(__file__).parent / "pipelines" / "dist_start_pipelines.py"


def _picker_cancelled(command: list[str], project: Any, import_root: Path) -> None:
    from tests.cli.test_choice_picker import ESC, PICKY, in_terminal

    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("picky", PICKY)
    skip = ("REFLOWFY_NO_MENU", "COVERAGE_PROCESS_START")
    env = {k: v for k, v in project.env.items() if k not in skip}
    env["PYTHONPATH"] = str(import_root)
    code, out = in_terminal(
        [*command, "test", "picky", "--dry-run"], project.path, env, [("Enter picks", ESC)]
    )
    assert code != 0 and "Aborted" in out and "Traceback" not in out, out


def test_cancelling_the_picker_aborts_cleanly_on_the_latest_typer(
    project: Any, latest_typer_python: Path, import_root: Path
) -> None:
    """Esc at the picker, with the CLI run by the newest typer (0.29+, its own click): there
    the click package's Abort prints a traceback and typer's own prints "Aborted."."""
    _picker_cancelled([str(latest_typer_python), "-m", "reflowfy.cli.main"], project, import_root)


def test_reflowfy_test_runs_each_started_child_at_the_call_and_sends_to_the_sink(
    project: Any, sink: Sink, channel: str
) -> None:
    """`reflowfy test dist_start_parent` (via=call) follows each job's `start_pipeline`: the
    child runs nested in the report and its records reach the live sink exactly once, beside
    the parent's own delivery."""
    project.write_pipeline("dist_start", PIPELINES.read_text())
    args = ["test", "dist_start_parent", "--no-input", "--json"]
    for key, value in (
        ("run", channel),
        ("sink_url", SINK_URL),
        ("via", "call"),
        ("total", "40"),
        ("per_job", "20"),
    ):
        args += ["-p", f"{key}={value}"]
    result = project.cli(*args, env={"NO_PROXY": "localhost,127.0.0.1", "no_proxy": "localhost"})
    assert result.code == 0, str(result)

    report = json.loads(result.out)
    children = [child for batch in report["batches"] for child in batch["children"]]
    assert [c["pipeline"] for c in children] == ["dist_start_child"] * 2, children
    assert all(c["ok"] and c["depth"] == 1 for c in children), children
    assert_exactly_once(sink, channel, range(1, 41))
    assert_exactly_once(sink, f"{channel}.parent", range(1, 41))
    sink.reset(f"{channel}.parent")


def test_reflowfy_test_on_a_source_with_no_data_says_so_and_sends_nothing(
    project: Any, sink: Sink, channel: str
) -> None:
    """`reflowfy test dist_no_data` (an empty plan): the CLI says the source had no data,
    as the manager does for the same run, and nothing reaches the live sink."""
    project.write_pipeline(
        "dist_no_data",
        (Path(__file__).parent / "pipelines" / "dist_no_data_pipelines.py").read_text(),
    )
    env = {"NO_PROXY": "localhost,127.0.0.1", "no_proxy": "localhost"}
    args = [
        "test",
        "dist_no_data",
        "--no-input",
        "-p",
        f"run={channel}",
        "-p",
        f"sink_url={SINK_URL}",
    ]

    result = project.cli(*args, env=env)
    assert result.code == 0, str(result)
    assert "Source returned no data: 0 records fetched, nothing was sent" in result.out

    as_json = project.cli(*args, "--json", env=env)
    assert as_json.code == 0, str(as_json)
    assert json.loads(as_json.out)["no_data"] is True
    assert sink.ids(channel) == []
