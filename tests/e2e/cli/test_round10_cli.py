"""The round-10 CLI fixes, the `reflowfy` executable in a scaffolded project, with the
E2E stack up.

- `reflowfy test` of a pipeline of four jobs whose second fails says the plan's later
  jobs were not run, and `--json` has ``jobs_not_run: true`` on the batch; a failure in
  the last job says nothing of the kind (59d200e);
- `-vv` prints the full traceback with ``[nope]`` in the error's message kept (it was
  eaten as Rich markup) (0594fbb);
- `-p opts={bad` for a ``dict`` parameter exits 2 saying the JSON is not valid and where
  it breaks (c441380).
"""

import json
from typing import Any, Dict, List

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import live_env

FOUR = """
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    console_destination,
    job,
    transformation,
)


class R10FourParams(RuntimeParams, total=False):
    fail_id: Annotated[NotRequired[int], Param(default=2)]
    opts: NotRequired[Dict[str, Any]]


@transformation("cli_r10_fail_one")
def cli_r10_fail_one(records: List[Dict[str, Any]], runtime_params: R10FourParams) -> List[Any]:
    if any(r["id"] == runtime_params.get("fail_id", 2) for r in records):
        raise ValueError("cli_r10 no mapping found for [nope]")
    return records


class R10Four(AbstractPipeline[R10FourParams]):
    name = "cli_r10_four"

    def define_jobs(self, runtime_params: R10FourParams) -> Any:
        for i in range(1, 5):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: R10FourParams) -> Any:
        return [cli_r10_fail_one]

    def define_destination(self, records: List[Any], runtime_params: R10FourParams) -> Any:
        return console_destination()
"""

NOT_RUN = "stopped at this job: the plan's later jobs were not run"


def flat(text: str) -> str:
    return " ".join(text.split())


def _batches(result: Result) -> List[Dict[str, Any]]:
    report: Dict[str, Any] = json.loads(result.out)
    return list(report["batches"])


def test_a_failed_second_job_of_four_says_the_later_jobs_were_not_run(project: Project) -> None:
    project.write_pipeline("cli_r10_four", FOUR)

    shown = project.cli("test", "cli_r10_four", "--no-input", "-p", "fail_id=2", env=live_env())
    as_json = project.cli(
        "test", "cli_r10_four", "--no-input", "-p", "fail_id=2", "--json", env=live_env()
    )

    # The summary read "1 of 1 batch(es) errored", hiding that jobs 3 and 4 never ran.
    assert shown.code == 1, str(shown)
    assert NOT_RUN in flat(shown.text), str(shown)
    assert "production runs every job" in flat(shown.text), str(shown)
    assert as_json.code == 1, str(as_json)
    batches = _batches(as_json)
    assert any(b.get("jobs_not_run") is True for b in batches), batches


def test_a_failed_last_job_says_nothing_was_left_out(project: Project) -> None:
    project.write_pipeline("cli_r10_four", FOUR)

    shown = project.cli("test", "cli_r10_four", "--no-input", "-p", "fail_id=4", env=live_env())
    as_json = project.cli(
        "test", "cli_r10_four", "--no-input", "-p", "fail_id=4", "--json", env=live_env()
    )

    assert shown.code == 1, str(shown)
    assert "cli_r10 no mapping found" in flat(shown.text), str(shown)
    assert NOT_RUN not in flat(shown.text), str(shown)
    assert as_json.code == 1, str(as_json)
    assert all("jobs_not_run" not in b for b in _batches(as_json)), _batches(as_json)


def test_the_full_traceback_keeps_brackets(project: Project) -> None:
    project.write_pipeline("cli_r10_four", FOUR)

    result = project.cli(
        "test", "cli_r10_four", "--no-input", "-p", "fail_id=1", "-vv", env=live_env()
    )

    assert result.code == 1, str(result)
    assert "--- full traceback ---" in result.text, str(result)
    traceback = flat(result.text.split("--- full traceback ---", 1)[1])
    # It printed "cli_r10 no mapping found for " there: [nope] was read as markup.
    assert "Traceback (most recent call last)" in traceback, traceback
    assert "cli_r10 no mapping found for [nope]" in traceback, traceback


def test_a_dict_param_with_broken_json_exits_2_saying_where(project: Project) -> None:
    project.write_pipeline("cli_r10_four", FOUR)

    result = project.cli("test", "cli_r10_four", "--no-input", "-p", "opts={bad", env=live_env())
    fixed = project.cli(
        "test",
        "cli_r10_four",
        "--no-input",
        "-p",
        'opts={"a": 1}',
        "-p",
        "fail_id=9",
        env=live_env(),
    )

    # It said "must be object, got str", not that the JSON was broken nor where.
    assert result.code == 2, str(result)
    assert "not valid JSON" in flat(result.text), str(result)
    assert "at character 2" in flat(result.text), str(result)
    assert fixed.code == 0, str(fixed)
    assert "Test complete" in flat(fixed.text), str(fixed)
