"""Review 32, part D, over Kafka and real workers, and in a project holding the deployment's
pipelines.

Pipelines: ``pipelines/dist_review32_d_pipelines.py`` (and ``dist_r7_retry_rule`` of
``pipelines/dist_round7_fixes_pipelines.py``).

1. ``job_retry``'s "not retried" log on the worker names the rule that refused the error:
   a ``never_retry`` match (naming the class it matched) or not in ``retry_on``; it said
   "error is not retried" either way. Read from the workers' output
   (``E2E_DIST_WORKER_LOGS_CMD``): the stack's workers log text to stdout;
2. ``record_type`` a ``TypedRecord`` subclass with ``on_invalid_record = "fail"`` fails the
   worker's job on the order whose ``data`` breaks the type; ``validate_steps`` checks a
   step's ``-> List[<subclass>]`` against its ``data`` (broken: ``StepOutputError``;
   correct: delivered once);
3. a ``@transformation`` declared inside ``define_transformations`` runs on the worker, and
   another function declared under its name fails the job naming both;
4. ``reflowfy validate`` in a project holding this suite's pipelines reports what is refused
   when a class is defined or a function decorated — a function without
   ``runtime_params``, ``records_per_job`` not a whole number of 1 or more, a
   transformation name taken in another module (naming both), a cron that never fires, a
   list ``output_type`` — while ``@daily`` and the deployed pipelines load; the scaffolded
   pipeline points at the transformation file ``init`` writes;
5. two classes claiming a deployed pipeline's name are refused (``validate`` lists both,
   ``reflowfy test`` refuses to run), and a missing pipeline names the project file that
   failed to import.

4 and 5 run in a project made for the test: such files in the deployment would be a
problem for every "no problems" check of the suite (``test_core_fixes.py``).
"""

import os
import re
import subprocess
import time
from pathlib import Path
from typing import Any, Callable, Dict, Tuple

import httpx

from tests.cli import conftest as cli_harness
from tests.cli.conftest import Project
from tests.e2e.cli import test_review32_d_cli as declarations
from tests.e2e_distributed.conftest import MANAGER_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = vars(cli_harness)["_scaffold"]
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

WORKER_LOGS_CMD = os.getenv(
    "E2E_DIST_WORKER_LOGS_CMD",
    "for c in $(docker ps --format '{{.Names}}' | grep reflofy-e2e-worker); "
    'do docker logs --since 10m "$c" 2>&1; done',
)
PIPELINES = Path(__file__).parent / "pipelines" / "dist_review32_d_pipelines.py"
OURS = {"dist_r32d_typed_fail", "dist_r32d_step_subclass", "dist_r32d_hook_clash"}
TERMINAL = ("completed", "failed", "cancelled")

Params = Callable[..., Dict[str, Any]]


def flat(text: str) -> str:
    return " ".join(text.split())


def _one_job(
    manager: Manager, pipeline: str, params: Dict[str, Any], state: str
) -> Tuple[str, Dict[str, Any]]:
    """Run a one-job pipeline on the workers; its execution id and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, job


def _worker_line(event: str, execution_id: str, timeout: float = 30) -> str:
    """The first worker output line of ``event`` for the execution."""
    deadline = time.time() + timeout
    while True:
        output = subprocess.run(
            WORKER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
        ).stdout
        for line in output.splitlines():
            if f"event={event}" in line and f"execution_id={execution_id}" in line:
                return line
        assert time.time() < deadline, f"no {event} line for {execution_id} in the workers' output"
        time.sleep(1)


# --------------------------------------------------------------------------------
# 1. the "not retried" log names the rule
# --------------------------------------------------------------------------------


def _not_retried(manager: Manager, params: Params, scenario: str) -> str:
    execution, job = _one_job(manager, "dist_r7_retry_rule", params(scenario=scenario), "failed")
    assert job["attempts"] == 1, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert not stats.get("retry_scheduled"), stats
    line = _worker_line("job_retry_exhausted", execution)
    # It said "not retried: error is not retried" for both rules.
    assert "error is not retried" not in line, line
    return line


def test_the_workers_not_retried_log_names_the_never_retry_match(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    line = _not_retried(manager, params, "never")

    assert "not retried: DistR7Bad, a ValueError, is in never_retry" in line, line
    assert sink.ids(channel) == []


def test_the_workers_not_retried_log_says_the_error_is_not_in_retry_on(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    line = _not_retried(manager, params, "unlisted")

    assert re.search(r"not retried: none of [\w, ]*DistR7Unlisted is in retry_on", line), line
    assert "never_retry" not in line, line
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. a TypedRecord subclass checks its data type on the worker
# --------------------------------------------------------------------------------


def test_a_typed_record_subclass_fails_the_workers_job_on_a_wrong_data_type(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, job = _one_job(manager, "dist_r32d_typed_fail", params(), "failed")

    message = job["error_message"] or ""
    assert "record 2 of 2 does not match DistR32dTaxed: data.id: int_type" in message, job
    assert job["stats"]["error_type"] == "RecordValidationError", job["stats"]
    assert sink.ids(channel) == []


def test_validate_steps_checks_a_subclass_return_type_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, job = _one_job(manager, "dist_r32d_step_subclass", params(scenario="broken"), "failed")

    message = job["error_message"] or ""
    assert "Transformation 'dist_r32d_tax' failed" in message, job
    assert "returned record 1 of 2 does not match DistR32dTaxed: data.id: int_type" in message
    assert job["stats"]["error_type"] == "StepOutputError", job["stats"]
    assert sink.ids(channel) == []

    _one_job(manager, "dist_r32d_step_subclass", params(), "completed")

    assert_exactly_once(sink, channel, [1, 2])


# --------------------------------------------------------------------------------
# 3. a transformation declared in the hook; another function under its name
# --------------------------------------------------------------------------------


def test_another_function_under_a_hook_declared_steps_name_fails_the_workers_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _one_job(manager, "dist_r32d_hook_clash", params(), "completed")
    assert_exactly_once(sink, channel, [1, 2])
    sink.reset(channel)

    _, job = _one_job(manager, "dist_r32d_hook_clash", params(scenario="clash"), "failed")

    message = job["error_message"] or ""
    assert re.search(
        r"Transformation 'dist_r32d_hook_step' is already registered by dist_r32d_hook_step "
        r"\(in [\w.]*dist_review32_d_pipelines\)\. Cannot register dist_r32d_other_step "
        r"\(in [\w.]*dist_review32_d_pipelines\)",
        message,
    ), job
    assert job["stats"]["error_type"] == "ValueError", job["stats"]
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. validate in the distributed project: declarations refused at definition
# --------------------------------------------------------------------------------


def _validate_with(project: Project, write: Callable[[Project], None]) -> str:
    """``validate`` of the project holding this suite's pipelines plus what ``write`` adds;
    the deployed pipelines still load. Its output, flattened."""
    deployed = {p["name"] for p in httpx.get(f"{MANAGER_URL}/pipelines", timeout=10).json()}
    assert OURS <= deployed, sorted(OURS - deployed)
    project.write_pipeline("dist_review32_d", PIPELINES.read_text())
    write(project)

    result = project.cli("validate")

    assert result.code == 1, str(result)
    assert OURS <= declarations.listed(result), result.out
    return flat(result.out)


def test_validate_in_the_distributed_project_reports_functions_without_runtime_params(
    project: Project,
) -> None:
    out = _validate_with(project, declarations.write_one_arg)

    for line in declarations.REFUSED_ONE_ARG:
        assert line in out, out
    assert "2 problem(s) found" in out, out


def test_validate_in_the_distributed_project_reports_records_per_job_below_one_or_fractional(
    project: Project,
) -> None:
    out = _validate_with(project, declarations.write_no_batch)

    for line in declarations.REFUSED_NO_BATCH:
        assert line in out, out
    assert "2 problem(s) found" in out, out


def test_validate_in_the_distributed_project_names_both_modules_of_a_duplicate_step_name(
    project: Project,
) -> None:
    out = _validate_with(project, declarations.write_dup)

    assert declarations.REFUSED_DUP.search(out), out
    assert "1 problem(s) found" in out, out


def test_validate_in_the_distributed_project_refuses_a_cron_that_never_fires_not_daily(
    project: Project,
) -> None:
    out = _validate_with(project, declarations.write_crons)

    assert declarations.REFUSED_NEVER in out, out
    assert "1 problem(s) found" in out, out
    assert "✓ cli_r32d_daily" in out, out
    assert "cli_r32d_daily_cron.py" not in out, out


def test_validate_in_the_distributed_project_refuses_a_list_output_type(
    project: Project,
) -> None:
    out = _validate_with(project, declarations.write_list_output)

    assert declarations.REFUSED_LIST_OUTPUT in out, out
    assert "1 problem(s) found" in out, out


def test_the_distributed_projects_scaffolded_pipeline_points_at_its_transformation_file(
    project: Project,
) -> None:
    pointer = "see src/transformations/example_transform.py"
    starters = [
        path
        for path in (project.path / "src" / "pipelines").glob("*.py")
        if "Raise PipelineError from any define_* hook" in path.read_text()
    ]

    assert len(starters) == 1, starters
    text = starters[0].read_text()
    assert pointer in text, text
    assert "example_transformation.py" not in text, text
    pointed = project.path / "src" / "transformations" / "example_transform.py"
    assert "raise PipelineError(" in pointed.read_text()


# --------------------------------------------------------------------------------
# 5. two classes claiming a deployed name; a missing pipeline names the broken file
# --------------------------------------------------------------------------------

#: A second class claiming the deployed ``dist_r32d_typed_fail``.
SAME_NAME = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class DistR32dImpostor(AbstractPipeline[RuntimeParams]):
    name = "dist_r32d_typed_fail"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

BROKEN = """
import r32d_no_such_module

from reflowfy import AbstractPipeline, RuntimeParams


class DistR32dBroken(AbstractPipeline[RuntimeParams]):
    name = "dist_r32d_broken_pipe"
"""

LOOKUP_TEST = """
import pytest

from reflowfy.testing import run_pipeline


def test_a_missing_pipeline_names_the_file_that_failed_to_import():
    with pytest.raises(LookupError) as caught:
        run_pipeline("dist_r32d_broken_pipe")
    message = str(caught.value)
    assert "it may be in a file that failed to import: " in message, message
    assert "dist_r32d_broken" in message, message
    assert "r32d_no_such_module" in message, message
"""


def test_two_classes_claiming_a_deployed_pipelines_name_are_refused(project: Project) -> None:
    deployed = {p["name"] for p in httpx.get(f"{MANAGER_URL}/pipelines", timeout=10).json()}
    assert "dist_r32d_typed_fail" in deployed, sorted(deployed)
    project.write_pipeline("dist_review32_d", PIPELINES.read_text())
    clean = project.cli("validate")
    assert clean.code == 0, str(clean)

    project.write_pipeline("dist_r32d_same_name", SAME_NAME)
    clash = project.cli("validate")
    refused = project.cli("test", "dist_r32d_typed_fail", "--no-input", "--dry-run")

    assert clash.code == 1, str(clash)
    out = flat(clash.out)
    assert "pipeline name 'dist_r32d_typed_fail' is used by 2 classes" in out, out
    assert "DistR32dTypedFail" in out and "DistR32dImpostor" in out, out
    assert refused.code == 1, str(refused)
    assert "rename one" in flat(refused.out), str(refused)


def test_a_missing_pipeline_names_the_distributed_projects_file_that_failed_to_import(
    project: Project,
) -> None:
    project.write_pipeline("dist_review32_d", PIPELINES.read_text())
    project.write_pipeline("dist_r32d_broken", BROKEN)
    project.write("tests/test_dist_r32d_lookup.py", LOOKUP_TEST)

    result = project.pytest("tests/test_dist_r32d_lookup.py")

    assert result.code == 0, str(result)
    assert "1 passed" in result.out, str(result)
