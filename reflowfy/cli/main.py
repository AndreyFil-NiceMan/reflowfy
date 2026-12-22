"""Reflowfy CLI — main entry point.

All commands are organized in the `commands/` subpackage.
Shared utilities live in `utils.py`.
"""

import typer
from pathlib import Path
from dotenv import load_dotenv
from typing import Any, List, Optional

from typer.core import TyperGroup

from reflowfy.cli.commands import (
    analytics_cmd,
    build,
    check,
    deploy,
    init_cmd,
    new_cmd,
    run,
    skill_cmd,
    test,
    validate,
)
from reflowfy.cli.deploy_values import PIPELINES_ENV
from reflowfy import __version__

#: `reflowfy --help` lists the commands in the order a project needs them.
_BY_USE = [
    "init",
    "new",
    "test",
    "validate",
    "run",
    "build",
    "deploy",
    "check",
    "analytics",
    "skill",
    "version",
]


class _ByUse(TyperGroup):
    # Any: typer 0.29+ has a click of its own, so there is no one Context type to name.
    def list_commands(self, ctx: Any) -> List[str]:
        return sorted(super().list_commands(ctx), key=_BY_USE.index)


# Create the main typer app
app = typer.Typer(
    cls=_ByUse,
    no_args_is_help=True,
    help="Reflowfy: make a data pipeline, try it on this machine, then run and deploy it.",
)


def version_callback(value: bool) -> None:
    if value:
        typer.echo(f"reflowfy {__version__}")
        raise typer.Exit()


@app.callback()
def main(
    version: Optional[bool] = typer.Option(
        None,
        "-v",
        "--version",
        callback=version_callback,
        is_eager=True,
        help="Show version and exit.",
    ),
) -> None:
    pass


@app.command("version")
def version_cmd() -> None:
    """Show the reflowfy version."""
    typer.echo(f"reflowfy {__version__}")


# Load .env file if it exists
env_path = Path(".") / ".env"
if env_path.exists():
    load_dotenv(dotenv_path=env_path)
else:
    load_dotenv()
load_dotenv(dotenv_path=Path(".") / PIPELINES_ENV)  # may be absent

# Register all commands
build.register(app)
deploy.register(app)
run.register(app)
check.register(app)
init_cmd.register(app)
test.register(app)
new_cmd.register(app)
skill_cmd.register(app)
validate.register(app)
analytics_cmd.register(app)


if __name__ == "__main__":
    app()
