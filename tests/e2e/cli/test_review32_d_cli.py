"""Review 32, part D: declarations refused when the class is defined or the function
decorated, shown by `reflowfy validate` in a scaffolded project with the E2E stack up.

`validate` imports the project as the services do and lists what the API's
``GET /pipelines`` serves as ``problems`` (``project_problems()``). Checked in a project
made for the test: such a file in ``tests/e2e/test_pipelines`` would be a load problem
for the whole suite. Each file below fails to import, so the problem is the file's.

- a step or ``@destination(per_record=True)`` function without ``runtime_params`` is
  refused at decoration (it used to fail at its first call, about options);
- ``records_per_job`` must be a whole number of 1 or more (0 failed every run at
  planning);
- a transformation name taken in another module names both modules;
- a schedule whose cron never fires (February 31st) is refused, and ``@daily`` loads;
- a ``BaseTransformation`` whose ``output_type`` is a list is refused.

The distributed counterparts (in a project holding the deployment's pipelines):
``tests/e2e_distributed/test_review32_d.py``.
"""

import re

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import live_env

ONE_ARG_STEP = """
from typing import Any

from reflowfy import transformation


@transformation("cli_r32d_one_arg")
def cli_r32d_one_arg(records: Any) -> Any:
    return records
"""

ONE_ARG_DESTINATION = """
from typing import Any

from reflowfy import console_destination, destination


@destination(per_record=True)
def cli_r32d_route(record: Any) -> Any:
    return console_destination()
"""

NO_BATCH = """
from reflowfy import PushPipeline


class R32dNoBatch(PushPipeline):
    name = "cli_r32d_no_batch"
    records_per_job = {size}
"""

DUP_FIRST = """
from typing import Any

from reflowfy import transformation


@transformation("cli_r32d_dup")
def cli_r32d_dup_first(records: Any, runtime_params: Any) -> Any:
    return records
"""

DUP_SECOND = """
from typing import Any

from reflowfy import transformation


@transformation("cli_r32d_dup")
def cli_r32d_dup_second(records: Any, runtime_params: Any) -> Any:
    return records
"""

CRONS = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun, console_destination, mock_source


class _Base:
    def define_source(self, runtime_params: Any) -> Any:
        return mock_source([{{"id": 1}}])

    def define_transformations(self, records: List[Any], runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: Any) -> Any:
        return console_destination()


class R32d{cls}(_Base, AbstractPipeline[RuntimeParams]):
    name = "cli_r32d_{name}"
    schedules = [ScheduledRun(name="{name}", cron="{cron}")]
"""

LIST_OUTPUT = """
from typing import Any, Dict, List

from reflowfy import BaseTransformation


class R32dListOut(BaseTransformation):
    name = "cli_r32d_list_out"
    output_type = List[Dict[str, Any]]

    def apply(self, records: Any, runtime_params: Any) -> Any:
        return records
"""

#: What validate says for each file (the file's path ends the module name).
REFUSED_ONE_ARG = (
    "cli_r32d_one_arg_step.py: TypeError: transformation 'cli_r32d_one_arg' must take the "
    "record(s) and runtime_params as its first two parameters; it takes 1 positional "
    "parameter(s)",
    "cli_r32d_one_arg_destination.py: TypeError: destination 'cli_r32d_route' must take the "
    "record(s) and runtime_params as its first two parameters; it takes 1 positional "
    "parameter(s)",
)
REFUSED_NO_BATCH = (
    "cli_r32d_no_batch_zero.py: TypeError: R32dNoBatch.records_per_job must be a whole "
    "number of 1 or more, got 0",
    "cli_r32d_no_batch_half.py: TypeError: R32dNoBatch.records_per_job must be a whole "
    "number of 1 or more, got 2.5",
)
#: Both modules named: the one holding the name, and the one refused.
REFUSED_DUP = re.compile(
    r"cli_r32d_dup_b\.py: ValueError: Transformation 'cli_r32d_dup' is already registered "
    r"by cli_r32d_dup_first \(in [\w.]*cli_r32d_dup_a\)\. Cannot register "
    r"cli_r32d_dup_second \(in [\w.]*cli_r32d_dup_b\) under the same name"
)
REFUSED_NEVER = (
    "cli_r32d_never_cron.py: ValueError: Pipeline 'cli_r32d_feb31' schedule 'feb31' cron "
    "'0 0 31 2 *' never fires: no date matches it"
)
REFUSED_LIST_OUTPUT = (
    "cli_r32d_list_output.py: TypeError: R32dListOut.output_type is the type of ONE record "
    "the step returns, not a list of them"
)


def flat(text: str) -> str:
    return " ".join(text.split())


def write_one_arg(project: Project) -> None:
    project.write_pipeline("cli_r32d_one_arg_step", ONE_ARG_STEP)
    project.write_pipeline("cli_r32d_one_arg_destination", ONE_ARG_DESTINATION)


def write_no_batch(project: Project) -> None:
    project.write_pipeline("cli_r32d_no_batch_zero", NO_BATCH.format(size="0"))
    project.write_pipeline("cli_r32d_no_batch_half", NO_BATCH.format(size="2.5"))


def write_dup(project: Project) -> None:
    project.write_pipeline("cli_r32d_dup_a", DUP_FIRST)
    project.write_pipeline("cli_r32d_dup_b", DUP_SECOND)


def write_crons(project: Project) -> None:
    project.write_pipeline(
        "cli_r32d_never_cron", CRONS.format(cls="Feb31", name="feb31", cron="0 0 31 2 *")
    )
    project.write_pipeline(
        "cli_r32d_daily_cron", CRONS.format(cls="Daily", name="daily", cron="@daily")
    )


def write_list_output(project: Project) -> None:
    project.write_pipeline("cli_r32d_list_output", LIST_OUTPUT)


def listed(result: Result) -> set[str]:
    """The pipelines validate shows as loaded."""
    return {line[2:].strip() for line in result.out.splitlines() if line.startswith("✓ ")}


def _validate(project: Project) -> Result:
    result = project.cli("validate", env=live_env())
    assert result.code == 1, str(result)
    return result


def test_validate_reports_a_step_and_a_destination_without_runtime_params(
    project: Project,
) -> None:
    write_one_arg(project)

    result = _validate(project)

    out = flat(result.out)
    for line in REFUSED_ONE_ARG:
        assert line in out, out
    assert "2 problem(s) found" in out, out


def test_validate_reports_records_per_job_that_is_not_a_whole_number_of_one_or_more(
    project: Project,
) -> None:
    write_no_batch(project)

    result = _validate(project)

    out = flat(result.out)
    for line in REFUSED_NO_BATCH:
        assert line in out, out
    assert "2 problem(s) found" in out, out


def test_validate_reports_a_transformation_name_taken_naming_both_modules(
    project: Project,
) -> None:
    write_dup(project)

    result = _validate(project)

    out = flat(result.out)
    assert REFUSED_DUP.search(out), out
    assert "1 problem(s) found" in out, out


def test_validate_reports_a_cron_that_never_fires_and_loads_a_daily_alias(
    project: Project,
) -> None:
    write_crons(project)

    result = _validate(project)

    out = flat(result.out)
    assert REFUSED_NEVER in out, out
    assert "1 problem(s) found" in out, out
    # An alias is not five fields, and is a valid cron.
    assert "cli_r32d_daily" in listed(result), result.out
    assert "cli_r32d_daily_cron.py" not in out, out


def test_validate_reports_a_list_output_type(project: Project) -> None:
    write_list_output(project)

    result = _validate(project)

    out = flat(result.out)
    assert REFUSED_LIST_OUTPUT in out, out
    assert "1 problem(s) found" in out, out
