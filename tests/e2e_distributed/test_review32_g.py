"""Review 32, part G: what the CLI says, in a project holding the deployment's pipelines
(``pipelines/dist_review32_g_pipelines.py``), with the workers running the same pipelines.

1. ``reflowfy validate`` of a project with no pipeline left says so and exits 1;
2. a failed ``docker build`` (a ``docker`` stand-in on PATH) names docker's exit code and
   points at docker's own output, not at a stack trace that is not printed;
3. ``reflowfy test`` prints user text as written: brackets in an error message, in a
   record of the sample and in the user's line of code are not read as Rich markup (only
   ``-vv``'s traceback kept them); the workers store the same message;
4. a destination's error is shown as the destination wrote it (the record's position), not
   httpx's error under it, whose URL is filled from the record; the workers store the
   same message;
5. a failing ``@destination(per_record=True)``: "Destination route failed", the
   destination's message, then "caused by" and the function's own error; a route with no
   exception under it (the function returned None) has no "caused by" line; the workers
   count the first under its cause and the second as itself;
6. "Pipelines it starts run at the call…" is said once per command, and only when a
   started pipeline is followed; the workers start one child run per job;
7. a started pipeline that failed is named after the batch ("✗ started pipeline …
   failed"), and ``--json`` says ``tree_ok: false`` while ``ok`` and ``records_sent``
   count the batch's own send; on the workers the parent completes and its child fails.
"""

import json
import re
import stat
import time
from pathlib import Path
from typing import Any, Callable, Dict, List

import httpx

from tests.cli import conftest as cli_harness
from tests.cli.conftest import Project, Result
from tests.e2e_distributed.conftest import MANAGER_URL, SINK_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = vars(cli_harness)["_scaffold"]
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

PIPELINES = Path(__file__).parent / "pipelines" / "dist_review32_g_pipelines.py"
OURS = {"dist_r32g_cli", "dist_r32g_child"}
TERMINAL = ("completed", "failed", "cancelled")
# The harness points every proxy at a dead port; the live sink is reached directly.
DIRECT = {"NO_PROXY": "*", "no_proxy": "*"}
FOLLOW_NOTE = "Pipelines it starts run at the call;"

Params = Callable[..., Dict[str, Any]]


def flat(text: str) -> str:
    return " ".join(text.split())


def _with_pipelines(project: Project) -> None:
    deployed = {p["name"] for p in httpx.get(f"{MANAGER_URL}/pipelines", timeout=10).json()}
    assert OURS <= deployed, sorted(OURS - deployed)
    project.write_pipeline("dist_review32_g_pipelines", PIPELINES.read_text())


def _test(project: Project, channel: str, scenario: str, *args: str) -> Result:
    """`reflowfy test dist_r32g_cli` sending to the live sink."""
    return project.cli(
        "test",
        "dist_r32g_cli",
        "--no-input",
        "-p",
        f"run={channel}",
        "-p",
        f"sink_url={SINK_URL}",
        "-p",
        f"scenario={scenario}",
        *args,
        env=DIRECT,
    )


def _workers_job(manager: Manager, params: Dict[str, Any], state: str) -> Dict[str, Any]:
    """Run a one-job scenario of ``dist_r32g_cli`` on the workers; its job row."""
    execution = manager.run("dist_r32g_cli", params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return job


def _children(manager: Manager, execution: str, count: int) -> List[Dict[str, Any]]:
    """The execution's child runs, once ``count`` are listed, each waited to its end."""
    deadline = time.time() + 60
    runs: List[Dict[str, Any]] = []
    while time.time() < deadline and len(runs) < count:
        listed = manager.stats(execution)["child_pipelines"]["runs"]
        runs = [run for run in listed if run["state"]]  # none until the manager starts it
        time.sleep(1)
    assert len(runs) == count, runs
    return [manager.wait(r["execution_id"], states=TERMINAL, timeout=180) for r in runs]


# --------------------------------------------------------------------------------
# 1. validate with no pipelines
# --------------------------------------------------------------------------------


def test_validate_in_the_distributed_project_says_when_no_pipeline_is_left(
    project: Project,
) -> None:
    _with_pipelines(project)
    loaded = project.cli("validate")
    assert loaded.code == 0, str(loaded)
    assert "✓ dist_r32g_cli" in loaded.out and "load cleanly" in loaded.out, str(loaded)

    for path in (project.path / "src" / "pipelines").glob("*.py"):
        if path.name != "__init__.py":
            path.unlink()
    empty = project.cli("validate")

    assert empty.code == 1, str(empty)
    assert "No pipelines found (is this a reflowfy project?)" in flat(empty.out), str(empty)
    assert "load cleanly" not in empty.out, str(empty)


# --------------------------------------------------------------------------------
# 2. a failed docker build
# --------------------------------------------------------------------------------

#: A docker whose base image is not loaded and whose build fails with exit code 5,
#: saying why on its own stderr (as docker does).
FAILING_DOCKER = r"""#!/bin/sh
echo "$@" >> "$PWD/docker-calls.txt"
case "$1 $2" in
  "image inspect") exit 1;;
  "buildx inspect") printf 'Name:   default\nDriver: docker\n'; exit 0;;
  "buildx ls") echo '{"Name":"default","Driver":"docker"}'; exit 0;;
  "buildx build") echo "dist-r32g: no space left on device" >&2; exit 5;;
esac
exit 9
"""


def test_a_failed_docker_build_in_the_distributed_project_names_dockers_exit_code(
    project: Project, tmp_path: Path
) -> None:
    _with_pipelines(project)
    (project.path / "uv.lock").write_text("version = 1\n")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(FAILING_DOCKER)
    docker.chmod(docker.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "REFLOWFY_BASE_IMAGE": ""}

    result = project.cli("build", "--registry", "r.local", "--no-push", env=env)

    assert result.code == 1, str(result)
    text = flat(result.text)
    assert (
        "❌ Failed to build reflowfy-api: docker exited with code 5; its error is in the "
        "output above" in text
    ), str(result)
    # python-on-whales' own message pointed at "the stacktrace", which is not printed.
    assert "stacktrace" not in result.text, str(result)
    assert "registry reachable" not in text, str(result)  # --no-push: nothing was pushed
    assert "dist-r32g: no space left on device" in result.err, str(result)  # docker's own
    assert "Build Complete" not in text, str(result)
    calls = (project.path / "docker-calls.txt").read_text().splitlines()
    assert len([c for c in calls if c.startswith("buildx build")]) == 1, calls


# --------------------------------------------------------------------------------
# 3. brackets print as written
# --------------------------------------------------------------------------------


def test_brackets_in_a_message_a_record_and_a_line_print_as_written(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)

    failed = _test(project, channel, "brackets")
    sent = _test(project, channel, "ok")

    assert failed.code == 1, str(failed)
    text = flat(failed.text)
    assert "ValueError: dist_r32g return [records] from apply" in text, str(failed)
    assert 'raise ValueError("dist_r32g return [records] from apply")' in text, str(failed)
    assert "--- full traceback ---" not in failed.text, str(failed)  # not -vv
    assert sent.code == 0, str(sent)
    assert '"name": "[bold]dist-r32g[/bold]"' in flat(sent.out), str(sent)
    assert_exactly_once(sink, channel, [1, 2])  # the second preview's send only

    workers = f"{channel}-svc"
    try:
        job = _workers_job(manager, params(run=workers, scenario="brackets"), "failed")
        assert "ValueError: dist_r32g return [records] from apply" in (job["error_message"] or "")
        assert job["stats"]["error_type"] == "ValueError", job["stats"]
        assert sink.ids(workers) == []
    finally:
        sink.reset(workers)


# --------------------------------------------------------------------------------
# 4. the destination's own error, not httpx's
# --------------------------------------------------------------------------------

NOT_FOUND = re.compile(r"Destination 'api' error: record [12] of 2: HTTP 404 Not Found")


def test_the_destinations_error_is_shown_not_the_http_librarys_as_the_workers_store_it(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)

    result = _test(project, channel, "api404")

    assert result.code == 1, str(result)
    text = flat(result.text)
    assert re.search("PermanentDestinationError: " + NOT_FOUND.pattern, text), str(result)
    # httpx's error under it names the URL, filled from the record.
    assert "HTTPStatusError" not in text, str(result)
    for order in (1, 2):
        assert f"r32g-nowhere/{channel}/{order}" not in text, str(result)

    workers = f"{channel}-svc"
    job = _workers_job(manager, params(run=workers, scenario="api404"), "failed")
    message = job["error_message"] or ""
    assert NOT_FOUND.search(message), job
    assert f"r32g-nowhere/{workers}/" not in message, job
    assert job["stats"]["error_type"] == "PermanentDestinationError", job["stats"]


# --------------------------------------------------------------------------------
# 5. a route that failed, with and without an exception under it
# --------------------------------------------------------------------------------


def test_a_failing_route_names_the_destination_then_its_cause_as_the_workers_count_it(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    wrapper = "record_destination 'dist_r32g_route' failed on record 1 of 2: ValueError"

    result = _test(project, channel, "route_fails")

    assert result.code == 1, str(result)
    out = flat(result.out)
    header = out.index("❌ Destination route failed")
    error = out.index(f"RecordDestinationError: {wrapper}")
    caused = out.index("caused by")
    cause = out.index("ValueError: dist_r32g no region for [eu-west]")  # brackets as written
    assert header < error < caused < cause, out
    assert sink.ids(channel) == []

    job = _workers_job(manager, params(scenario="route_fails"), "failed")
    assert wrapper in (job["error_message"] or ""), job
    assert job["stats"]["error_type"] == "ValueError", job["stats"]  # counted under its cause


def test_a_route_with_no_exception_under_it_has_no_caused_by_line(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    wrapper = "record_destination 'dist_r32g_route_none' returned NoneType for record 1 of 2"

    result = _test(project, channel, "route_none")

    assert result.code == 1, str(result)
    out = flat(result.out)
    assert "❌ Destination route failed" in out, str(result)
    assert f"RecordDestinationError: {wrapper}" in out, str(result)
    assert "caused by" not in out, str(result)
    assert sink.ids(channel) == []

    job = _workers_job(manager, params(scenario="route_none"), "failed")
    assert wrapper in (job["error_message"] or ""), job
    assert job["stats"]["error_type"] == "RecordDestinationError", job["stats"]


# --------------------------------------------------------------------------------
# 6. the follow note: once, and only when a start is followed
# --------------------------------------------------------------------------------


def test_the_follow_note_is_said_once_and_only_when_a_start_is_followed(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)

    plain = _test(project, f"{channel}-plain", "ok", "--dry-run")
    followed = _test(project, channel, "starts")
    listed = _test(project, f"{channel}-listed", "starts", "--no-follow-starts")

    assert plain.code == 0, str(plain)
    assert FOLLOW_NOTE not in flat(plain.text), str(plain)  # it starts nothing
    assert followed.code == 0, str(followed)
    out = flat(followed.text)
    assert out.count("↳ start_pipeline → dist_r32g_child (depth 1, 1 records)") == 2, out
    assert out.count(FOLLOW_NOTE) == 1, out  # two runs followed, said once
    assert listed.code == 0, str(listed)
    assert FOLLOW_NOTE not in flat(listed.text), str(listed)
    assert "→ would start dist_r32g_child (1 records" in flat(listed.text), str(listed)
    assert_exactly_once(sink, channel, [1, 2])
    assert_exactly_once(sink, f"{channel}.child", [1, 2])

    workers = f"{channel}-svc"
    try:
        execution = manager.run("dist_r32g_cli", params(run=workers, scenario="starts"))
        assert manager.wait(execution, states=TERMINAL, timeout=180)["state"] == "completed"
        children = _children(manager, execution, 2)  # one run per job, as followed
        assert [c["state"] for c in children] == ["completed", "completed"], children
        assert_exactly_once(sink, f"{workers}.child", [1, 2])
    finally:
        for name in (f"{channel}.child", f"{channel}-listed", workers, f"{workers}.child"):
            sink.reset(name)


# --------------------------------------------------------------------------------
# 7. a started pipeline that failed
# --------------------------------------------------------------------------------


def test_a_started_pipeline_that_failed_is_named_and_json_says_tree_ok_false(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    as_json_run = f"{channel}-json"

    shown = _test(project, channel, "child_fails")
    as_json = _test(project, as_json_run, "child_fails", "--json")

    try:
        assert shown.code == 1, str(shown)
        assert "dist_r32g child broke" in shown.text, str(shown)
        out = flat(shown.out)
        assert out.count("✗ started pipeline dist_r32g_child failed (depth 1); see above") == 2
        assert_exactly_once(sink, channel, [1, 2])  # the parent's own send went through
        assert sink.ids(f"{channel}.child") == []

        assert as_json.code == 1, str(as_json)
        report = json.loads(as_json.out)
        batches = report["batches"]
        assert report["ok"] is False, report
        assert all(b["ok"] for b in batches), batches  # the batch itself sent
        assert all(b["tree_ok"] is False for b in batches), batches
        assert sum(b["records_sent"] for b in batches) == 2, batches
        assert_exactly_once(sink, as_json_run, [1, 2])

        workers = f"{channel}-svc"
        execution = manager.run("dist_r32g_cli", params(run=workers, scenario="child_fails"))
        assert manager.wait(execution, states=TERMINAL, timeout=180)["state"] == "completed"
        children = _children(manager, execution, 2)
        assert [c["state"] for c in children] == ["failed", "failed"], children
        assert_exactly_once(sink, workers, [1, 2])
        assert sink.ids(f"{workers}.child") == []
    finally:
        for name in (as_json_run, f"{channel}.child", f"{channel}-svc", f"{channel}-svc.child"):
            sink.reset(name)
