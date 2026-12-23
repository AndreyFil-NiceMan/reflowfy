"""`reflowfy validate` reports the round-6 project problems (0bf9245, 372cda5).

The same list is the API's ``GET /pipelines`` ``problems``. It is checked here, in a
project scaffolded for the test, rather than on the E2E stack: a pipeline with a problem
in ``tests/e2e/test_pipelines`` would break every "no problems" check of the suite.

- a parameter named like the run route's own (``mode``): the API built no route for the
  pipeline and only its log said so;
- a schedule whose params the pipeline refuses (a misspelt key, a value outside the
  ``Literal``): each fire failed with only a log line.
"""

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

RESERVED = """
from typing import Any, List

from typing_extensions import Literal, NotRequired, Required

from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun, mock_source, console_destination


class R6ModeParams(RuntimeParams, total=False):
    mode: NotRequired[str]
    region: NotRequired[str]


class R6ModePipeline(AbstractPipeline[R6ModeParams]):
    name = "cli_r6_mode_param"

    def define_source(self, runtime_params: R6ModeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R6ModeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6ModeParams) -> Any:
        return console_destination()


class R6RegionParams(RuntimeParams, total=False):
    region: Required[Literal["us", "eu"]]


class R6Scheduled(AbstractPipeline[R6RegionParams]):
    name = "cli_r6_scheduled"
    schedules = [
        ScheduledRun(name="ok", cron="0 1 * * *", params={"region": "us"}),
        ScheduledRun(name="typo", cron="0 2 * * *", params={"regoin": "us"}),
        ScheduledRun(name="bad", cron="0 3 * * *", params={"region": "asia"}),
    ]

    def define_source(self, runtime_params: R6RegionParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R6RegionParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6RegionParams) -> Any:
        return console_destination()
"""


def flat(text: str) -> str:
    return " ".join(text.split())


def test_validate_reports_a_reserved_parameter_and_refused_schedule_params(
    project: Project,
) -> None:
    clean = project.cli("validate", env=live_env())
    assert clean.code == 0, str(clean)

    project.write_pipeline("cli_r6_problems", RESERVED)
    listed = project.cli("validate", env=live_env())

    # validate passed both; the API had no route for one, and the other's fires failed.
    assert listed.code == 1, str(listed)
    out = flat(listed.out)
    assert (
        "pipeline 'cli_r6_mode_param' declares parameter(s) ['mode'], reserved by its run "
        "route (body, mode, rate_limit, record_rate_limit, run_reason): it gets no API route; "
        "rename them"
    ) in out, out
    assert (
        "pipeline 'cli_r6_scheduled' schedule 'typo' cannot run: Missing required parameter: "
        "region; undeclared parameter(s) ['regoin']"
    ) in out, out
    assert (
        "pipeline 'cli_r6_scheduled' schedule 'bad' cannot run: Invalid value for region: "
        "'asia'. Must be one of: ['us', 'eu']"
    ) in out, out
    assert "schedule 'ok'" not in out, out
    assert "3 problem(s) found" in out, out
