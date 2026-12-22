"""A pipeline author's slips, over Kafka and real workers.

``dist_hook_mistakes``: a hook returns None, or a plain function as a step. The worker fails
the job once, naming the hook, under ``HookResultError``; a None ``define_source`` fails the
plan on the manager. The mistakes the CLI refuses before a deploy (a misspelled setting, no
name, a missing hook, a failed import) are run through `reflowfy validate` beside the
deployment's own pipelines, which must stay clean.
"""

from pathlib import Path
from typing import Any

import pytest

from tests.cli import conftest as cli_harness
from tests.cli.authoring_mistakes import pipeline
from tests.e2e_distributed.helpers import Manager

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

PIPELINE = "dist_hook_mistakes"
SOURCE = Path(__file__).parent / "pipelines" / "dist_authoring_mistakes_pipelines.py"


@pytest.mark.parametrize(
    ("mistake", "says"),
    [
        ("steps", "define_transformations returned None"),
        ("plain_step", "returned the plain function not_decorated"),
        ("destination", "define_destination returned None"),
    ],
)
def test_a_worker_fails_the_job_once_naming_the_hook(
    manager: Manager, mistake: str, says: str
) -> None:
    execution_id = manager.run(PIPELINE, {"mistake": mistake})
    stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=60)

    assert (stats["state"], stats["jobs_failed"]) == ("failed", 1), stats
    [job] = manager.jobs(execution_id)
    assert says in job["error_message"], job
    assert job["stats"]["error_type"] == "HookResultError", job["stats"]
    assert job["attempts"] == 1


def test_a_source_hook_that_returned_nothing_fails_the_plan(manager: Manager) -> None:
    execution_id = manager.run(PIPELINE, {"mistake": "source"})
    stats = manager.wait(execution_id, states=("completed", "failed", "cancelled"), timeout=60)

    assert stats["state"] == "failed", stats
    assert "define_source returned None" in str(stats["error_message"])
    assert manager.jobs(execution_id) == []


def test_validate_passes_a_deployed_pipeline_and_lists_each_mistake_beside_it(project: Any) -> None:
    project.write_pipeline("dist_hook_mistakes", SOURCE.read_text())
    clean = project.cli("validate")
    assert clean.code == 0, str(clean)

    project.write_pipeline("typo", pipeline("typo", settings="ratelimit = 5"))
    project.write_pipeline("unnamed", pipeline("unnamed", named=False))
    project.write_pipeline("no_steps", pipeline("no_steps", define_transformations=""))
    project.write_pipeline("bad_import", "import pandaz\n")
    broken = project.cli("validate")

    said = " ".join(broken.text.split())
    assert broken.code == 1 and "4 problem(s) found" in said, str(broken)
    for expected in (
        "Orders.ratelimit has no effect; did you mean rate_limit?",
        "pipeline class Orders has no name of its own",
        "does not implement define_transformations (return [] for no steps)",
        "No module named 'pandaz' (line 1)",
    ):
        assert expected in said, str(broken)
