"""`reflowfy test` cancelled at its picker, while a distributed deployment is up.

The command runs on the author's machine and never contacts the manager, so this proves
only that Esc at the picker still aborts cleanly (``Aborted!``, no traceback) in the
environment the distributed suite runs in; the exception-class check is the unit test's.
"""

from typing import Any

from tests.cli import pipelines as P
from tests.cli import conftest as cli_harness

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project


def test_cancelling_the_picker_aborts_cleanly_with_a_deployment_up(project: Any) -> None:
    from tests.cli.test_choice_picker import ESC, PICKY, in_terminal

    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("picky", PICKY)
    env = {k: v for k, v in project.env.items() if k != "REFLOWFY_NO_MENU"}
    code, out = in_terminal(
        [*project.command, "test", "picky", "--dry-run"], project.path, env, [("Enter picks", ESC)]
    )
    assert code != 0 and "Aborted" in out and "Traceback" not in out, out
