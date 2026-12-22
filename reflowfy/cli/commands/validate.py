"""Load the project the way the services do and report what is broken."""

import typer
from rich.markup import escape

from reflowfy.cli.project import outside_project_note
from reflowfy.cli.utils import console, one_line_load_failures
from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)


def register(app: typer.Typer) -> None:
    """Register the validate command."""

    @app.command()
    def validate() -> None:
        """
        Import every pipeline, source, destination and transformation file of the
        project, as the API, manager and workers do at startup. Exits 1 if a file
        fails to import, a pipeline fails to construct, or two pipelines share a
        name — a check for CI before `reflowfy build` or a deploy.
        """
        from reflowfy.core.pipeline_discovery import (
            discover_and_load_pipelines,
            load_failures,
            project_problems,
        )
        from reflowfy.core.registry import pipeline_registry

        with one_line_load_failures():
            discover_and_load_pipelines()
        names = sorted(pipeline_registry.list_names())
        for name in names:
            console.print(f"[green]✓[/green] {escape(name)}")
        problems = project_problems()
        for problem in problems:
            console.print(f"[red]✗ {escape(problem)}[/red]")
        logger.info(
            "Validated the project: %d pipeline(s), %d problem(s)",
            len(names),
            len(problems),
            extra={
                "event": "project_validated",
                "pipelines": len(names),
                "problems": len(problems),
            },
        )
        if problems:
            console.print(f"\n[red]❌ {len(problems)} problem(s) found[/red]")
            if load_failures():
                console.print("[dim]LOG_LEVEL=DEBUG shows the tracebacks.[/dim]")
            raise typer.Exit(1)
        if not names:
            console.print("[yellow]⚠️  No pipelines found (is this a reflowfy project?)[/yellow]")
            note = outside_project_note()
            if note:
                console.print(note, style="yellow", markup=False, soft_wrap=True)
            raise typer.Exit(1)
        console.print(f"\n[green]✅ {len(names)} pipeline(s) load cleanly[/green]")
