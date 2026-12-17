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

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import live_env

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
