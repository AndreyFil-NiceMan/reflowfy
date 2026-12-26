"""``reflowfy skill install``: write the agent context into a project."""

from pathlib import Path
from typing import Optional

import typer

from reflowfy.agent import (
    AGENT_CHOICES,
    ENV_URL,
    InstallResult,
    install,
    mcp_url,
    resolve_docs_url,
)
from reflowfy.cli.utils import console
from reflowfy.core.secrets import mask_url_password

DOCS_URL_HELP = (
    "Address of your reflowfy-docs server; agents read the docs from its /mcp "
    f"(default: ${ENV_URL})."
)


def check_docs_url(docs_url: Optional[str]) -> None:
    """Exit 2, with nothing written, for a docs address no agent could open."""
    try:
        resolve_docs_url(docs_url)
    except ValueError as exc:
        console.print(f"❌ {exc}", style="red", markup=False, soft_wrap=True)
        raise typer.Exit(code=2) from None


def register(app: typer.Typer) -> None:
    """Register the skill command group."""

    skill_app = typer.Typer(
        help="Set up coding agents (Claude Code, OpenCode) for a project.", no_args_is_help=True
    )
    app.add_typer(skill_app, name="skill")

    @skill_app.command("install")
    def install_cmd(
        path: str = typer.Argument(".", help="Project directory (defaults to current)"),
        agent: str = typer.Option(
            "both",
            "--agent",
            help="Which tool to write for: claude, opencode or both.",
        ),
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
        target = Path(path)
        if not target.is_dir():
            console.print(
                f"❌ {target} is not a directory", style="red", markup=False, soft_wrap=True
            )
            raise typer.Exit(code=2)
        check_docs_url(docs_url)
        report_install(target, agent, force, docs_url)


def shown_mcp_url(docs_url: Optional[str]) -> str:
    """The MCP address as the terminal may show it: a password or query key masked."""
    return mask_url_password(mcp_url(docs_url)) if docs_url else ""


def report_install(
    target: Path, agent: str, force: bool, docs_url: Optional[str] = None
) -> InstallResult:
    """Install the agent context, say what happened, and return what it did."""
    result = install(target, agent, force, docs_url=docs_url)
    if result.docs_url and mask_url_password(result.docs_url) != result.docs_url:
        # The address works only with its credential, so it is written as given; the
        # terminal shows it masked.
        console.print(
            "  ⚠️ The docs address carries a credential (a password or a key in its query); "
            "it is written as given to .mcp.json / opencode.json, which are usually "
            "committed. Prefer an address without one.",
            style="yellow",
            markup=False,
            soft_wrap=True,
        )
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
    shown = shown_mcp_url(result.docs_url)
    if result.docs_mcp:
        console.print(f"  📚 Docs: {shown}", markup=False, soft_wrap=True)
    elif result.docs_url:
        console.print(
            f"  ⚠️ Not pointed at {shown}: a config above was kept or left "
            "alone, so agents may still read another server (--force replaces the entry).",
            style="yellow",
            markup=False,
            soft_wrap=True,
        )
    else:
        console.print(
            f"  ⚠️ No docs server: agents cannot read the docs. Run `reflowfy skill install "
            f"--docs-url <your reflowfy-docs address>` (or set {ENV_URL}).",
            style="yellow",
            markup=False,
            soft_wrap=True,
        )
    return result
