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

from tests.cli import pipelines as P
from tests.cli.conftest import Project, Result
from tests.cli.test_choice_picker import ENTER, PICKY, in_terminal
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


# ---------------------------------------------------------------------------
# Asking for parameters: typed answers, the picker, the end of input
# ---------------------------------------------------------------------------

ASK = """
from typing import Any, List

from typing_extensions import NotRequired, Required

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class R10AskParams(RuntimeParams, total=False):
    env: Required[str]
    tags: NotRequired[List[str]]
    flag: NotRequired[bool]
    note: NotRequired[str]


class R10Ask(AbstractPipeline[R10AskParams]):
    name = "cli_r10_ask"

    def define_source(self, runtime_params: R10AskParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R10AskParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R10AskParams) -> Any:
        return console_destination()
"""


def test_typed_answers_a_broken_list_enter_and_the_end_of_input(project: Project) -> None:
    project.write_pipeline("cli_r10_ask", ASK)

    # env; tags: a list whose JSON breaks, then Enter (left unset); flag: y; note: no input.
    result = project.cli("test", "cli_r10_ask", "--dry-run", "--json", input="staging\n[1, \n\ny\n")

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "not valid JSON" in text and "try again" in text, text
    assert "No more input: using defaults" in text, text
    assert json.loads(result.out)["params"] == {"env": "staging", "flag": True}


def test_the_picker_takes_a_default_and_leaves_an_optional_unset(project: Project) -> None:
    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("picky", PICKY)
    env = {k: v for k, v in project.env.items() if k != "REFLOWFY_NO_MENU"}

    code, out = in_terminal(
        [*project.command, "test", "picky", "--dry-run"],
        project.path,
        env,
        [("Enter picks", ENTER), ("Enter picks", ENTER), ("Enter picks", ENTER)],
    )

    assert code == 0, out
    assert "env = 'dev'" in out, out
    params = project.seen()[0]["params"]
    assert (params["env"], params["level"]) == ("dev", 1)
    assert "region" not in params


# ---------------------------------------------------------------------------
# How a failure is shown
# ---------------------------------------------------------------------------

FAILS = """
from typing import Any, Dict, List, Optional

from typing_extensions import Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    RetryConfig,
    RuntimeParams,
    SkipRecord,
    console_destination,
    destination,
    mock_source,
    transformation,
)
from reflowfy.destinations.base import DestinationError


class R10FailParams(RuntimeParams, total=False):
    scenario: Required[str]


@transformation(per_record=True)
def cli_r10_bad_record(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Any:
    if runtime_params.get("scenario") == "record" and record["data"]["id"] == 2:
        raise ValueError("cli_r10 bad record")
    return record


@transformation
def cli_r10_skip_batch(records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
    if runtime_params.get("scenario") == "skip":
        raise SkipRecord("cli_r10 not here")
    return records


@destination(per_record=True)
def cli_r10_route(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Any:
    raise ValueError("cli_r10 no route")


class R10Refusing(BaseDestination):
    def __init__(self) -> None:
        super().__init__({}, retry_config=RetryConfig(max_attempts=1))

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        raise DestinationError("r10_refusing", "cli_r10 sink refused the batch")

    async def health_check(self) -> bool:
        return True


class R10Fails(AbstractPipeline[R10FailParams]):
    name = "cli_r10_fails"

    def define_source(self, runtime_params: R10FailParams) -> Any:
        return mock_source([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: R10FailParams) -> Any:
        return [cli_r10_bad_record, cli_r10_skip_batch]

    def define_destination(self, records: List[Any], runtime_params: R10FailParams) -> Any:
        scenario = runtime_params.get("scenario")
        if scenario == "route":
            return cli_r10_route
        if scenario == "sink":
            return R10Refusing()
        return console_destination()
"""


def _fails(project: Project, scenario: str) -> str:
    project.write_pipeline("cli_r10_fails", FAILS)
    result = project.cli(
        "test", "cli_r10_fails", "--no-input", "-p", f"scenario={scenario}", env=live_env()
    )
    assert result.code == 1, str(result)
    return flat(result.text)


def test_a_failing_record_is_shown(project: Project) -> None:
    text = _fails(project, "record")
    assert "Failing record (record 2 of 3)" in text, text
    assert '"id": 2' in text, text


def test_a_skip_record_from_a_batch_step_says_what_to_use(project: Project) -> None:
    text = _fails(project, "skip")
    assert "cli_r10 not here" in text, text
    assert "per_record=True" in text, text


def test_a_route_failure_names_the_destination_and_its_cause(project: Project) -> None:
    text = _fails(project, "route")
    assert "Destination route failed" in text, text
    assert "caused by" in text and "cli_r10 no route" in text, text


def test_a_destination_error_is_shown_as_the_destination_wrote_it(project: Project) -> None:
    text = _fails(project, "sink")
    assert "cli_r10 sink refused the batch" in text, text


# ---------------------------------------------------------------------------
# init --docs-url
# ---------------------------------------------------------------------------


def test_init_with_a_docs_address_says_the_agents_read_it(project: Project, tmp_path: Any) -> None:
    target = tmp_path / "with_docs"
    result = project.cli(
        "init", str(target), "--no-lock", "--docs-url", "https://docs.example.com", cwd=tmp_path
    )

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "AGENTS.md and the reflowfy skill were written; they read" in text, text
    assert "the docs over MCP from https://docs.example.com/mcp." in text, text
    assert "https://docs.example.com/mcp" in (target / ".mcp.json").read_text()
