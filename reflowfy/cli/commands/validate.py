"""Load the project the way the services do and report what is broken."""

import typer
from rich.markup import escape

from reflowfy.cli.project import components_dir, not_in_project
from reflowfy.cli.utils import console, quiet_loading
from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)


def register(app: typer.Typer) -> None:
    """Register the validate command."""

    @app.command()
    def validate(ctx: typer.Context) -> None:
        """
        Check that every pipeline loads the way the services load it.

        Imports every pipeline, source, destination and transformation file of the
        project, as the API, manager and workers do at startup. Exits 1 if a file
        fails to import, a pipeline fails to construct, two pipelines share a name,
        a setting is misspelled, or a pipeline class has no name — a check for CI
        before `reflowfy build` or a deploy.
        """
        from reflowfy.core.pipeline_discovery import (
            discover_and_load_pipelines,
            load_failures,
            project_problems,
        )
        from reflowfy.core.registry import pipeline_registry

        quiet_loading(ctx)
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
            console.print("[yellow]⚠️  No pipelines found[/yellow]")
            if components_dir() is None:
                console.print(not_in_project(), style="yellow", markup=False, soft_wrap=True)
            raise typer.Exit(1)
        console.print(f"\n[green]✅ {len(names)} pipeline(s) load cleanly[/green]")
