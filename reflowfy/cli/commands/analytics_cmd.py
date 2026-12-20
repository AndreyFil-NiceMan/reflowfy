"""``reflowfy analytics``: create and check the ClickHouse history schema."""

from typing import TYPE_CHECKING

import typer
from rich.markup import escape

from reflowfy.cli.utils import console
from reflowfy.observability.logging import get_logger

if TYPE_CHECKING:
    from reflowfy.analytics.client import HistoryClient
    from reflowfy.analytics.settings import AnalyticsSettings

logger = get_logger(__name__)

analytics_app = typer.Typer(
    help="The ClickHouse history: create its tables, or check that they are ready.",
    no_args_is_help=True,
)


def register(app: typer.Typer) -> None:
    """Register the analytics command group."""
    app.add_typer(analytics_app, name="analytics")


def _settings() -> "AnalyticsSettings":
    from reflowfy.analytics.settings import AnalyticsSettings

    try:
        settings = AnalyticsSettings.from_env()
    except ValueError as exc:
        console.print(f"[red]{escape(str(exc))}[/red]")
        raise typer.Exit(2)
    return settings


def _connected(settings: "AnalyticsSettings") -> "HistoryClient":
    from reflowfy.analytics.client import connect

    if not settings.url:
        console.print("[red]Set CLICKHOUSE_URL (and CLICKHOUSE_USER/PASSWORD) first[/red]")
        raise typer.Exit(2)
    try:
        return connect(settings)
    except Exception as exc:
        console.print(f"[red]Cannot reach ClickHouse: {type(exc).__name__}[/red]")
        logger.warning(
            "ClickHouse unreachable: %s",
            type(exc).__name__,
            extra={"event": "analytics_unreachable"},
        )
        raise typer.Exit(1)


@analytics_app.command("init")
def init_command(
    print_sql: bool = typer.Option(
        False, "--print-sql", help="Print the statements instead of running them (for a DBA)"
    ),
) -> None:
    """Create the history database and tables, or bring them up to date. Safe to run again."""
    from reflowfy.analytics import schema

    settings = _settings()
    if print_sql:
        typer.echo(schema.print_sql(settings), nl=False)
        return
    client = _connected(settings)
    try:
        result = schema.init(client, settings)
    finally:
        client.close()
    if result.applied:
        console.print(f"[green]✓[/green] Applied version(s) {result.applied}")
    else:
        console.print("[green]✓[/green] Schema up to date")
    for table in result.retention_moved:
        console.print(f"  retention of {escape(table)} set to {settings.retention_days} days")
    logger.info(
        "Analytics schema ready in %s",
        settings.database,
        extra={
            "event": "analytics_schema_initialized",
            "versions_applied": result.applied,
            "retention_moved": result.retention_moved,
        },
    )


@analytics_app.command("status")
def status_command() -> None:
    """Check the history tables: exit 1 unless they are all there and deduplicate."""
    from reflowfy.analytics import schema

    settings = _settings()
    client = _connected(settings)
    try:
        found = schema.status(client, settings)
    finally:
        client.close()
    console.print(
        f"ClickHouse {escape(found.server_version)}, database {escape(settings.database)}"
    )
    console.print(f"Schema versions applied: {found.applied or 'none'}")
    for table in found.missing_tables:
        console.print(f"[red]✗ missing table {escape(table)}[/red]")
    for table in found.without_dedup_window:
        console.print(f"[red]✗ {escape(table)} does not deduplicate retried inserts[/red]")
    for table, days in sorted(found.retention_days.items()):
        mark = "[green]✓[/green]" if days == settings.retention_days else "[yellow]![/yellow]"
        console.print(f"{mark} {escape(table)}: kept {days} days")
    if not found.ready:
        console.print("Run `reflowfy analytics init`")
        raise typer.Exit(1)
    console.print("[green]✓[/green] Ready")
