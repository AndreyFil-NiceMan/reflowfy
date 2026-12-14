"""``reflowfy skill install``: write the agent context into a project."""

from pathlib import Path

import typer

from reflowfy.agent import AGENT_CHOICES, install
from reflowfy.cli.utils import console


def register(app: typer.Typer) -> None:
    """Register the skill command group."""

    skill_app = typer.Typer(help="The Reflowfy skill for coding agents (Claude Code, OpenCode).")
    app.add_typer(skill_app, name="skill")

    @skill_app.command("install")
    def install_cmd(
        path: str = typer.Argument(".", help="Project directory (defaults to current)"),
        agent: str = typer.Option(
            "both",
            "--agent",
            help="Which tool to write for: claude, opencode or both.",
        ),
        force: bool = typer.Option(
            False, "--force", help="Also overwrite an existing AGENTS.md / CLAUDE.md."
        ),
    ) -> None:
        """
        Write AGENTS.md and the reflowfy skill into a project.

        The skill folder is refreshed every time (run it again after upgrading reflowfy),
        and a file in it this version does not ship is removed: keep your own files elsewhere.
        AGENTS.md and CLAUDE.md are yours: they are only written when missing.
        """
        if agent not in AGENT_CHOICES:
            console.print(
                f"❌ --agent must be one of: {', '.join(AGENT_CHOICES)}",
                style="red",
                markup=False,
                soft_wrap=True,
            )
            raise typer.Exit(code=2)
        target = Path(path)
        if not target.is_dir():
            console.print(
                f"❌ {target} is not a directory", style="red", markup=False, soft_wrap=True
            )
            raise typer.Exit(code=2)
        report_install(target, agent, force)


def report_install(target: Path, agent: str, force: bool) -> None:
    """Install the agent context and say what happened."""
    result = install(target, agent, force)
    for name in result.created:
        console.print(f"  ✅ Created {name}", style="green", markup=False)
    for name in result.updated:
        console.print(f"  ✅ Updated {name}", style="green", markup=False)
    for name in result.removed:
        console.print(f"  🗑️ Removed {name} (no longer shipped)", markup=False, soft_wrap=True)
    for name in result.kept:
        console.print(
            f"  ⚠️ {name} already exists, kept (--force overwrites)",
            style="yellow",
            markup=False,
            soft_wrap=True,
        )
