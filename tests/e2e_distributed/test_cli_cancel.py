"""`reflowfy test` against the distributed deployment's sink, and cancelled at its picker.

The CLI runs on the author's machine and never calls the manager. These tests run it from a
project that holds the distributed suite's own pipelines, send to the live sink, and check what
arrives there.
"""

import json
from pathlib import Path
from typing import Any

import httpx

from tests.cli import conftest as cli_harness
from tests.cli import pipelines as P
from tests.e2e_distributed.conftest import MANAGER_URL, SINK_URL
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
    # records_sent counts the parent's records that reached the sink; sent_count its sends.
    assert sum(b["records_sent"] for b in report["batches"]) == 40, report["batches"]
    assert sum(b["sent_count"] for b in report["batches"]) == 2, report["batches"]
    assert all(b["tree_ok"] for b in report["batches"]), report["batches"]
    # How a followed run is timed is said once (on stderr: --json keeps stdout for the
    # report), though two runs were followed.
    assert " ".join(result.err.split()).count("Pipelines it starts run at the call;") == 1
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


FOUR_JOBS = """
from typing import Annotated

from typing_extensions import Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, api_destination, job, transformation


class JobsParams(RuntimeParams, total=False):
    url: Annotated[Required[str], Param("Where to send")]


@transformation(per_record=True)
def tag(record, params):
    return {**record, "tagged": True}


class DistCliJobs(AbstractPipeline[JobsParams]):
    name = "dist_cli_jobs"

    def define_jobs(self, params):
        for first in range(1, 41, 10):
            yield job([{"id": i} for i in range(first, first + 10)])

    def define_source(self, params):
        raise AssertionError("define_jobs plans this pipeline")

    def define_transformations(self, records, params):
        return [tag]

    def define_destination(self, records, params):
        return api_destination(url=params["url"], body={"records": records})
"""

LOCAL = {"NO_PROXY": "localhost,127.0.0.1", "no_proxy": "localhost"}


def _dist_project(project: Any) -> None:
    project.write_pipeline("dist_start", PIPELINES.read_text())
    project.write_pipeline(
        "dist_no_data",
        (Path(__file__).parent / "pipelines" / "dist_no_data_pipelines.py").read_text(),
    )


def test_reflowfy_validate_loads_what_the_deployment_runs(project: Any) -> None:
    """`reflowfy validate` on a project holding the distributed suite's pipelines lists
    each one, and they are the names the deployed manager serves; a file that does not
    import fails validate and every `reflowfy test` of the project."""
    _dist_project(project)
    deployed = {p["name"] for p in httpx.get(f"{MANAGER_URL}/pipelines", timeout=10).json()}

    clean = project.cli("validate")
    assert clean.code == 0, str(clean)
    listed = {line[2:].strip() for line in clean.out.splitlines() if line.startswith("✓ ")}
    ours = {"dist_start_parent", "dist_start_child", "dist_no_data"}
    assert ours <= listed, listed
    assert ours <= deployed, deployed
    assert "pipeline(s) load cleanly" in clean.out

    project.write_pipeline("dist_cli_broken", "import dist_no_such_module\n")
    broken = project.cli("validate")
    assert broken.code == 1, str(broken)
    out = " ".join(broken.out.split())
    assert "dist_cli_broken.py: ModuleNotFoundError" in out and "1 problem(s) found" in out
    refused = project.cli("test", "dist_start_parent", "--no-input", "-p", "run=x", env=LOCAL)
    assert refused.code == 1, str(refused)
    assert "dist_cli_broken.py failed to load" in " ".join(refused.out.split())


def test_reflowfy_test_checks_the_parameters_of_a_distributed_pipeline(
    project: Any, sink: Sink, channel: str
) -> None:
    """A mistyped `-p` key, `records` for a pipeline that is not a PushPipeline and a
    `--limit` below 1 exit 2 before anything is sent to the live sink."""
    _dist_project(project)
    base = ["test", "dist_start_parent", "--no-input", "-p", f"run={channel}"]
    base += ["-p", f"sink_url={SINK_URL}", "-p", "total=4", "-p", "per_job=2"]

    typo = project.cli(*base, "-p", "per_jobs=3", env=LOCAL)
    assert typo.code == 2, str(typo)
    assert "did you mean 'per_job'?" in " ".join(typo.out.split())

    pushed = project.cli(*base, "-p", "records=1,2", env=LOCAL)
    assert pushed.code == 2, str(pushed)
    assert "dist_start_parent is not a PushPipeline" in " ".join(pushed.out.split())

    assert project.cli(*base, "--limit", "0", env=LOCAL).code == 2
    assert sink.ids(f"{channel}.parent") == []


def test_scaffolding_in_the_distributed_project(project: Any) -> None:
    """`reflowfy new pipeline` says what is left to write, and `init` again over the project
    holding the distributed pipelines keeps every folder and says so."""
    _dist_project(project)
    made = project.cli("new", "pipeline", "dist_cli_new")
    assert made.code == 0, str(made)
    assert "Next: implement define_source and define_destination" in " ".join(made.out.split())
    listed = project.cli("validate")
    assert listed.code == 0 and "✓ dist_cli_new" in listed.out, str(listed)

    again = project.cli("init", ".", "--no-lock", "--agent", "none")
    assert again.code == 0, str(again)
    out = " ".join(again.out.split())
    assert "✔ Exists src/pipelines/" in out and "Created src/pipelines/" not in out
    assert "Coding agents: none set up" in out
    # The first step it prints runs, beside the distributed pipelines.
    assert "1. reflowfy test my_pipeline --dry-run" in out
    sample = project.cli("test", "my_pipeline", "--dry-run", "--no-input", env=LOCAL)
    assert sample.code == 0, str(sample)
    assert "✓ my_pipeline_filter_active_users" in sample.out, str(sample)
    assert "✓ my_pipeline_uppercase_names" in sample.out, str(sample)
    # The scaffolded project has the test tools its starter tests need.
    assert 'dev = [\n    "reflowfy[test]",\n]' in (project.path / "pyproject.toml").read_text()


def test_the_preview_of_a_distributed_pipeline_adds_its_jobs_up(
    project: Any, sink: Sink, channel: str
) -> None:
    """`reflowfy test` on a pipeline of four jobs prints one line per step, and the sink got
    every record of every job; -v prints each job's own line."""
    project.write_pipeline("dist_jobs", FOUR_JOBS)
    args = ["test", "dist_cli_jobs", "--no-input", "-p", f"url={SINK_URL}/ingest/{channel}"]
    short = project.cli(*args, env=LOCAL)
    assert short.code == 0, str(short)
    assert short.out.count("✓ tag  40 → 40 records") == 1, str(short)
    assert "execution_id=" not in short.out
    assert_exactly_once(sink, channel, range(1, 41))

    each = project.cli(*args, "-v", "--dry-run", env=LOCAL)
    assert each.out.count("✓ tag  10 → 10 records") == 4 and "Job 4/4" in each.out, str(each)


def test_run_reuses_the_build_cache_and_says_where_the_stack_is(project: Any) -> None:
    from tests.e2e.cli.test_run_stack import check_run_build_and_addresses

    check_run_build_and_addresses(project)


def test_a_docker_that_never_answers_ends_the_build(project: Any) -> None:
    from tests.e2e.cli.test_run_stack import check_a_silent_docker_ends_the_build

    _dist_project(project)
    check_a_silent_docker_ends_the_build(project)


def test_finding_the_way_in_the_distributed_project(project: Any) -> None:
    """In the project holding the distributed pipelines: a mistyped name gets the closest one,
    no name lists them, and outside its root nothing is written and the way back is said."""
    _dist_project(project)
    listed = project.cli("test")
    assert listed.code == 2, str(listed)
    names = [line.strip() for line in listed.out.splitlines() if line.startswith("  ")]
    assert "dist_start_parent" in names and names == sorted(names), str(listed)

    typo = project.cli("test", "dist_start_parnt", "--no-input")
    assert typo.code == 1, str(typo)
    assert "did you mean 'dist_start_parent'?" in " ".join(typo.out.split())

    before = sorted(project.path.rglob("*.py"))
    lost = project.cli("new", "pipeline", "lost", cwd=project.path / "src")
    assert lost.code == 1 and "not the root of a Reflowfy project" in lost.out, str(lost)
    assert sorted(project.path.rglob("*.py")) == before
