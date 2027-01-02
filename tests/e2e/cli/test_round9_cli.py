"""The round-9 CLI and ``reflowfy.testing`` fixes, the `reflowfy` executable in a
scaffolded project, with the E2E stack up.

- `reflowfy test -p 'records={"id": 1}'` on a PushPipeline exits 2 saying records is a
  list (it wrapped the object into one record, while ``/run`` refuses it); the list form
  still runs (ea3a0d2);
- an empty ``-p count=`` for an ``int`` parameter says "an integer parameter" (ab22635);
- in the project's own pytest, ``reflowfy.testing.run_pipeline(records={...})`` raises
  ``ValueError`` (it ran on the dict's keys) (75ed62c), and ``assert_skipped`` on a run
  that failed names the failure first (ab22635).
"""

import json
import stat
import uuid
from pathlib import Path
from typing import Any, Dict, List

import httpx

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import WEBHOOK, live_env

PUSH = """
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    Param,
    PushPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    transformation,
)


class R9PushParams(RuntimeParams, total=False):
    count: Annotated[NotRequired[int], Param(default=1)]


@transformation("cli_r9_check", per_record=True)
def cli_r9_check(record: Dict[str, Any], runtime_params: R9PushParams) -> Dict[str, Any]:
    if record.get("id") == 99:
        raise ValueError("cli_r9 record 99 is broken")
    if record.get("id") == 7:
        raise SkipRecord("cli_r9 seven")
    return record


class R9Push(PushPipeline[R9PushParams]):
    name = "cli_r9_push"

    def define_transformations(self, records: List[Any], runtime_params: R9PushParams) -> Any:
        return [cli_r9_check]

    def define_destination(self, records: List[Any], runtime_params: R9PushParams) -> Any:
        return console_destination()
"""

TESTING = """
import pytest

from reflowfy.testing import assert_skipped, run_pipeline


def test_one_record_as_a_dict_is_refused():
    with pytest.raises(ValueError) as caught:
        run_pipeline("cli_r9_push", records={"id": 1})
    message = str(caught.value)
    assert "records must be a list of records, got dict" in message, message
    assert "wrap one record in a list: records=[record]" in message, message


def test_a_list_runs_and_skips():
    result = run_pipeline("cli_r9_push", records=[{"id": 1}, {"id": 7}])
    assert_skipped(result, reason="cli_r9 seven", count=1)


def test_a_count_assert_on_a_failed_run_names_the_failure():
    result = run_pipeline("cli_r9_push", records=[{"id": 7}, {"id": 99}])
    assert result.error is not None
    with pytest.raises(AssertionError) as caught:
        assert_skipped(result, reason="cli_r9 seven", count=2)
    message = str(caught.value)
    assert message.startswith("pipeline 'cli_r9_push' failed ("), message
    assert "so the run stopped early: expected 2 record(s) skipped" in message, message
"""


def flat(result: Result) -> str:
    return " ".join(result.text.split())


def test_one_json_object_as_records_is_refused(project: Project) -> None:
    project.write_pipeline("cli_r9_push", PUSH)

    refused = project.cli(
        "test", "cli_r9_push", "--no-input", "-p", 'records={"id": 1}', env=live_env()
    )
    listed = project.cli(
        "test", "cli_r9_push", "--no-input", "-p", 'records=[{"id": 1}]', env=live_env()
    )

    # It became a one-record list and the preview ran.
    assert refused.code == 2, str(refused)
    assert "--param records: one JSON object, but records is a list" in flat(refused)
    assert listed.code == 0, str(listed)
    assert "Test complete" in flat(listed), str(listed)


def test_an_empty_integer_param_says_an_integer(project: Project) -> None:
    project.write_pipeline("cli_r9_push", PUSH)

    result = project.cli(
        "test",
        "cli_r9_push",
        "--no-input",
        "-p",
        'records=[{"id": 1}]',
        "-p",
        "count=",
        env=live_env(),
    )

    assert result.code == 2, str(result)
    # "empty value for a integer parameter".
    assert "--param count: empty value for an integer parameter" in flat(result), str(result)


def test_reflowfy_testing_refuses_a_dict_and_names_a_failed_run(project: Project) -> None:
    project.write_pipeline("cli_r9_push", PUSH)
    project.write("tests/test_cli_r9_testing.py", TESTING)

    result = project.pytest("tests/test_cli_r9_testing.py")

    assert result.code == 0, str(result)
    assert "3 passed" in result.out, str(result)


# ---------------------------------------------------------------------------------------
# Gaps A: `reflowfy test` against the stack's mock API (``/gaps/{run}/{name}``: its HEAD
# answers ``head_status``, its POST ``status``), `reflowfy validate` with no pipeline, and
# `reflowfy build` with a fake docker on PATH.
# ---------------------------------------------------------------------------------------

GAPS = """
import os
from typing import Any, Dict, List, Optional

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    console_destination,
    destination,
    fan_out,
)


class GaParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="none")]


def _gap(runtime_params: GaParams, name: str) -> str:
    return f"{os.environ['WEBHOOK_URL']}/gaps/{runtime_params.get('run', 'none')}/{name}"


class GaPush(PushPipeline[GaParams]):
    name = "cli_ga_push"
    records_per_job = 2

    def define_transformations(self, records: List[Any], runtime_params: GaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GaParams) -> Any:
        @destination(per_record=True)
        def each(record: Any, params: Any) -> Any:
            return api_destination(url=_gap(runtime_params, "push"))

        return each


class GaUnhealthy(PushPipeline[GaParams]):
    name = "cli_ga_unhealthy"

    def define_transformations(self, records: List[Any], runtime_params: GaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GaParams) -> Any:
        return api_destination(
            url=f"{_gap(runtime_params, 'down')}?head_status=503", body={"n": len(records)}
        )


class GaOptional(PushPipeline[GaParams]):
    name = "cli_ga_optional"

    def define_transformations(self, records: List[Any], runtime_params: GaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GaParams) -> Any:
        @destination(per_record=True)
        def kept(record: Any, params: Any) -> Any:
            return api_destination(url=_gap(runtime_params, "kept"))

        @destination(per_record=True)
        def refused(record: Any, params: Any) -> Any:
            return api_destination(url=f"{_gap(runtime_params, 'refused')}?status=400")

        return fan_out(kept, refused, optional=[refused])


class GaDownSource(BaseSource):
    def __init__(self, config: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(config or {})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        raise ConnectionError("cli_ga source is down")

    def health_check(self) -> bool:
        return False


class GaFetchFails(AbstractPipeline[GaParams]):
    name = "cli_ga_fetch_fails"

    def define_source(self, runtime_params: GaParams) -> Any:
        return GaDownSource()

    def define_transformations(self, records: List[Any], runtime_params: GaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GaParams) -> Any:
        return console_destination()
"""


def _gap_requests(run: str, name: str) -> List[Dict[str, Any]]:
    """What the mock API's ``/gaps/{run}/{name}`` received."""
    with httpx.Client(timeout=10, trust_env=False) as http:
        answer = http.get(f"{WEBHOOK}/gaps/{run}/{name}")
    answer.raise_for_status()
    requests: List[Dict[str, Any]] = answer.json()["requests"]
    return requests


def _ga_project(project: Project) -> str:
    project.write_pipeline("cli_ga", GAPS)
    return f"cli-ga-{uuid.uuid4().hex[:8]}"


def test_limit_caps_the_pushed_records_of_the_whole_run(project: Project) -> None:
    run = _ga_project(project)
    pushed = json.dumps([{"id": i} for i in range(1, 6)])

    result = project.cli(
        "test",
        "cli_ga_push",
        "--no-input",
        "-l",
        "3",
        "-p",
        f"records={pushed}",
        "-p",
        f"run={run}",
        env=live_env(),
    )

    assert result.code == 0, str(result)
    text = flat(result)
    assert "--limit 3: previewing the first 3 of 5 pushed records; production runs all 5" in (
        text
    ), str(result)
    assert "PushPipeline: 3 record(s) in 2 job(s)" in text, str(result)
    assert "Test complete: 3 records sent successfully" in text, str(result)
    # Only the first three pushed records reached the destination.
    sent = sorted(r["body"]["id"] for r in _gap_requests(run, "push"))
    assert sent == [1, 2, 3], sent


def test_an_unhealthy_destination_fails_the_job_naming_its_answer(project: Project) -> None:
    run = _ga_project(project)

    shown = project.cli(
        "test",
        "cli_ga_unhealthy",
        "--no-input",
        "-p",
        'records=[{"id": 1}]',
        "-p",
        f"run={run}",
        env=live_env(),
    )
    as_json = project.cli(
        "test",
        "cli_ga_unhealthy",
        "--no-input",
        "-p",
        'records=[{"id": 1}]',
        "-p",
        f"run={run}",
        "--json",
        env=live_env(),
    )

    assert shown.code == 1, str(shown)
    assert "Destination health check failed: API destination: HEAD" in flat(shown), str(shown)
    assert "answered HTTP 503" in flat(shown), str(shown)
    assert as_json.code == 1, str(as_json)
    report: Dict[str, Any] = json.loads(as_json.out)
    assert report["ok"] is False, report
    error = report["batches"][0]["error"]
    assert error["type"] == "PipelineError", error
    assert error["message"].startswith("Destination health check failed"), error
    # Nothing was sent to the unhealthy destination.
    assert _gap_requests(run, "down") == []


def test_a_failed_optional_destination_is_named_in_the_outcome(project: Project) -> None:
    run = _ga_project(project)

    result = project.cli(
        "test",
        "cli_ga_optional",
        "--no-input",
        "-p",
        'records=[{"id": 1}, {"id": 2}]',
        "-p",
        f"run={run}",
        env=live_env(),
    )

    assert result.code == 0, str(result)
    text = flat(result)
    assert "1 optional destination(s) failed (ApiDestination)" in text, str(result)
    assert "Test complete: 2 records sent, but 1 optional destination(s) failed" in text
    assert "sent successfully" not in text, str(result)
    # The required destination got both records; the optional one refused both (400).
    assert sorted(r["body"]["id"] for r in _gap_requests(run, "kept")) == [1, 2]
    refused = _gap_requests(run, "refused")
    assert sorted(r["status"] for r in refused) == [400, 400], refused


def test_a_source_that_fails_before_any_record_reports_the_failure(project: Project) -> None:
    _ga_project(project)

    shown = project.cli("test", "cli_ga_fetch_fails", "--no-input", env=live_env())
    as_json = project.cli("test", "cli_ga_fetch_fails", "--no-input", "--json", env=live_env())

    assert shown.code == 1, str(shown)
    text = flat(shown)
    assert "ConnectionError: cli_ga source is down" in text, str(shown)
    assert "Fetched" not in text, str(shown)
    assert "1 of 1 batch(es) errored" in text, str(shown)
    batch = json.loads(as_json.out)["batches"][0]
    assert "ConnectionError: cli_ga source is down" in batch["error"]["message"], batch


def test_save_fixture_of_a_failing_run_writes_nothing(project: Project) -> None:
    _ga_project(project)
    target = project.path / "tests" / "fixtures" / "cli_ga.json"

    result = project.cli(
        "test",
        "cli_ga_fetch_fails",
        "--no-input",
        "--save-fixture",
        str(target),
        env=live_env(),
    )

    assert result.code == 1, str(result)
    text = flat(result)
    assert "the pipeline failed while recording, so there is nothing to save" in text, text
    assert "cli_ga source is down" in text, text
    assert not target.exists()


def test_validate_with_no_pipeline_fails(project: Project) -> None:
    for path in (project.path / "src" / "pipelines").glob("*.py"):
        if path.name != "__init__.py":
            path.unlink()

    result = project.cli("validate", env=live_env())

    assert result.code == 1, str(result)
    assert "No pipelines found" in flat(result), str(result)
    assert "load cleanly" not in flat(result), str(result)


FAKE_DOCKER = """#!/bin/sh
echo "$@" >> "$PWD/docker-calls.txt"
case "$1 $2" in "image inspect") exit 1;; esac
exit 7
"""


def _bin_with_docker(tmp_path: Path, body: str) -> Path:
    bin_dir = tmp_path / "ga-bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(body)
    docker.chmod(docker.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bin_dir


def test_build_reads_the_base_image_from_the_project_env_file(
    project: Project, tmp_path: Path
) -> None:
    """A blank REFLOWFY_BASE_IMAGE in the shell is kept by load_dotenv, so the image comes
    from the project's .env line, as Docker Compose resolves it."""
    bin_dir = _bin_with_docker(tmp_path, FAKE_DOCKER)
    (project.path / "uv.lock").write_text("version = 1\n")
    (project.path / ".env").write_text(
        "# the project's settings\nPROJECT=cli_ga\nREFLOWFY_BASE_IMAGE='cli-ga-base:9'\n"
    )

    result = project.cli(
        "build",
        "--registry",
        "r.local",
        "--no-push",
        env={"PATH": str(bin_dir), "REFLOWFY_BASE_IMAGE": ""},
    )

    assert result.code == 1, str(result)
    text = flat(result)
    assert "Base image cli-ga-base:9 is not loaded in Docker" in text, str(result)
    assert "Base: cli-ga-base:9" in text, str(result)
    assert "docker exited with code 7" in text, str(result)
    calls = (project.path / "docker-calls.txt").read_text().splitlines()
    assert calls[0] == "image inspect cli-ga-base:9", calls


def test_build_with_a_docker_that_cannot_run_skips_the_base_image_hint(
    project: Project, tmp_path: Path
) -> None:
    """An executable that is not a program: the image check cannot run docker, so it says
    nothing, and the build itself reports the failure. With the image set nowhere (a blank
    variable, a .env without it) the build uses the default base image."""
    bin_dir = _bin_with_docker(tmp_path, "this is not a program\n")
    (project.path / "uv.lock").write_text("version = 1\n")
    (project.path / ".env").write_text("PROJECT=cli_ga\n")

    result = project.cli(
        "build",
        "--registry",
        "r.local",
        "--no-push",
        env={"PATH": str(bin_dir), "REFLOWFY_BASE_IMAGE": ""},
    )

    assert result.code == 1, str(result)
    text = flat(result)
    assert "Base: reflowfy-base:latest" in text, str(result)
    assert "is not loaded in Docker" not in text, str(result)
    assert "Failed to build/push reflowfy-api" in text, str(result)
    assert "Exec format error" in text, str(result)
