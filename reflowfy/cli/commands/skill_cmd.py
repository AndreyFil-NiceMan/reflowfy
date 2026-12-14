"""``reflowfy skill install``: write the agent context into a project."""

from pathlib import Path
from typing import Optional, Tuple

import typer

from reflowfy.agent import AGENT_CHOICES, DOCS_CHOICES, install, library
from reflowfy.cli.utils import console

DOCS_HELP = (
    "How agents read the docs: remote (your docs server's /mcp), local (`reflowfy mcp`, "
    "offline) or none. Default: remote when the docs server is known, else local."
)
DOCS_URL_HELP = "The docs server's address, for --docs remote (default: $REFLOWFY_DOCS_URL)."


def docs_choice(docs: Optional[str], docs_url: Optional[str]) -> Tuple[str, Optional[str]]:
    """``(mode, url)`` from the options; exits 2 on a bad combination."""
    url = library.docs_url(docs_url)
    mode = docs or ("remote" if url else "local")
    if mode not in DOCS_CHOICES:
        console.print(
            f"❌ --docs must be one of: {', '.join(DOCS_CHOICES)}",
            style="red",
            markup=False,
            soft_wrap=True,
        )
        raise typer.Exit(code=2)
    if mode == "remote" and url is None:
        console.print(
            f"❌ --docs remote needs the docs server's address: --docs-url or {library.ENV_URL}",
            style="red",
            markup=False,
            soft_wrap=True,
        )
        raise typer.Exit(code=2)
    return mode, url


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
        docs: Optional[str] = typer.Option(None, "--docs", help=DOCS_HELP),
        docs_url: Optional[str] = typer.Option(None, "--docs-url", help=DOCS_URL_HELP),
        force: bool = typer.Option(
            False,
            "--force",
            help="Also overwrite an existing AGENTS.md / CLAUDE.md and reflowfy-docs MCP entry.",
        ),
    ) -> None:
        """
        Write AGENTS.md, the reflowfy skill and the docs MCP server's config into a project.

        The skill folder is refreshed every time (run it again after upgrading reflowfy),
        and a file in it this version does not ship is removed: keep your own files elsewhere.
        AGENTS.md and CLAUDE.md are yours: they are only written when missing. The
        reflowfy-docs entry is added to .mcp.json (Claude Code) / opencode.json (OpenCode),
        keeping the rest of the file.
        """
        if agent not in AGENT_CHOICES:
            console.print(
                f"❌ --agent must be one of: {', '.join(AGENT_CHOICES)}",
                style="red",
                markup=False,
                soft_wrap=True,
            )
            raise typer.Exit(code=2)
        mode, url = docs_choice(docs, docs_url)
        target = Path(path)
        if not target.is_dir():
            console.print(
                f"❌ {target} is not a directory", style="red", markup=False, soft_wrap=True
            )
            raise typer.Exit(code=2)
        report_install(target, agent, force, mode, url)


def report_install(
    target: Path, agent: str, force: bool, docs: str = "local", docs_url: Optional[str] = None
) -> None:
    """Install the agent context and say what happened."""
    result = install(target, agent, force, docs=docs, docs_url=docs_url)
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
    for name in result.unreadable:
        console.print(
            f"  ⚠️ {name}: not valid JSON, left alone; add the reflowfy-docs server by hand",
            style="yellow",
            markup=False,
            soft_wrap=True,
        )
    if docs == "remote":
        console.print(f"  📚 Docs: {docs_url}/mcp", markup=False, soft_wrap=True)
    elif docs == "local":
        console.print("  📚 Docs: reflowfy mcp (offline)", markup=False, soft_wrap=True)
