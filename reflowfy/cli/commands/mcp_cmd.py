"""``reflowfy mcp``: the documentation as an MCP server for coding agents (stdio)."""

import sys

import typer

from reflowfy.agent import library
from reflowfy.agent.mcp_server import run_stdio


def register(app: typer.Typer) -> None:
    """Register the mcp command."""

    @app.command()
    def mcp() -> None:
        """
        Serve Reflowfy's documentation to a coding agent over MCP (stdio).

        Tools: list_pages, get_page, search_docs, the same as a docs server's /mcp, answered
        from the pages `reflowfy docs` reads (works offline). Started by the agent, from the
        config `reflowfy skill install` writes; not meant to be run by hand.
        """
        from reflowfy import __version__

        try:
            bundle = library.current()
        except library.BundleError as exc:
            typer.echo(f"reflowfy mcp: {exc}", err=True)
            raise typer.Exit(code=1)
        typer.echo(
            f"reflowfy mcp: {len(bundle.pages)} pages of the {bundle.version} docs from "
            f"{bundle.origin}",
            err=True,
        )
        run_stdio(bundle, __version__)
        sys.stdout.flush()
