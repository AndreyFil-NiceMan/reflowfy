"""``reflowfy analytics``: create and check the ClickHouse history schema."""

import os
from contextlib import contextmanager
from typing import TYPE_CHECKING, Generator
from urllib.parse import urlsplit

import typer
from rich.markup import escape

from reflowfy.cli.utils import console
from reflowfy.core.secrets import mask_error_text
from reflowfy.observability.logging import get_logger

if TYPE_CHECKING:
    from reflowfy.analytics.one_shard import Look
    from reflowfy.analytics.client import HistoryClient
    from reflowfy.analytics.settings import AnalyticsSettings

logger = get_logger(__name__)

#: The compose stack's ClickHouse has an address (http://clickhouse:8123) only in there.
_IN_COMPOSE = (
    "With the ClickHouse of `docker compose --profile analytics`, leave CLICKHOUSE_URL blank "
    "and run it in the manager: docker compose exec reflow-manager reflowfy analytics init"
)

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
        if not os.getenv("CLICKHOUSE_URL", "").strip():
            console.print(_IN_COMPOSE, style="yellow", soft_wrap=True)
        raise typer.Exit(2)
    return settings


def _unreachable(what: str, exc: BaseException, url: str) -> "typer.Exit":
    server = urlsplit(url).netloc.rpartition("@")[2]  # never the address's credentials
    reason = type(exc).__name__
    if isinstance(exc, ModuleNotFoundError):
        what = "The ClickHouse client is not installed: pip install 'reflowfy[clickhouse]'"
    elif reason == "DatabaseError":
        # It answered, and refused: the password, the database's name, a missing grant.
        what = "ClickHouse refused"
        said = (mask_error_text(str(exc)) or "").strip().partition("\n")[0][:300]
        reason = f"{reason}: {said}"
    console.print(f"[red]{escape(what)}: {escape(reason)} ({escape(server)})[/red]")
    logger.warning(
        "ClickHouse unreachable: %s",
        type(exc).__name__,
        extra={"event": "analytics_unreachable"},
    )
    return typer.Exit(1)


@contextmanager
def _session(settings: "AnalyticsSettings") -> Generator["HistoryClient", None, None]:
    """A connected client, closed after; ClickHouse failing then (gone, a statement
    refused) exits 1 as failing to connect does, naming the error's type."""
    from reflowfy.analytics.client import connect

    if not settings.url:
        console.print("[red]Set CLICKHOUSE_URL (and CLICKHOUSE_USER/PASSWORD) first[/red]")
        console.print(_IN_COMPOSE, style="yellow", soft_wrap=True)
        raise typer.Exit(2)
    try:
        client = connect(settings)
    except Exception as exc:
        raise _unreachable("Cannot reach ClickHouse", exc, settings.url) from None
    try:
        yield client
    except Exception as exc:
        raise _unreachable("ClickHouse failed", exc, settings.url) from None
    finally:
        client.close()


def _say_split(found: "Look") -> None:
    """What the look at CLICKHOUSE_URL found, when it is not that all is well."""
    if found.split_over:
        console.print(f"[red]✗ {escape(found.problem())}[/red]", soft_wrap=True)
        logger.warning(
            "CLICKHOUSE_URL reaches servers that do not hold the same rows",
            extra={"event": "analytics_address_split", "servers": found.split_over},
        )
    elif found.error:
        console.print(
            "[yellow]! could not check that CLICKHOUSE_URL reaches one shard "
            f"({escape(found.error)})[/yellow]"
        )


@analytics_app.command("init")
def init_command(
    print_sql: bool = typer.Option(
        False, "--print-sql", help="Print the statements instead of running them (for a DBA)"
    ),
) -> None:
    """Create the history database and tables, or bring them up to date. Safe to run again."""
    from reflowfy.analytics import one_shard, schema

    settings = _settings()
    if print_sql:
        typer.echo(schema.print_sql(settings), nl=False)
        return
    with _session(settings) as client:
        result = schema.init(client, settings)
        address = one_shard.look(client, settings, one_shard.CONNECTIONS)
    if result.applied:
        console.print(f"[green]✓[/green] Applied version(s) {result.applied}")
    else:
        console.print("[green]✓[/green] Schema up to date")
    for table, days in result.retention_moved.items():
        console.print(f"  retention of {escape(table)} set to {days} days")
    logger.info(
        "Analytics schema ready in %s",
        settings.database,
        extra={
            "event": "analytics_schema_initialized",
            "versions_applied": result.applied,
            "retention_moved": list(result.retention_moved),
            "telemetry": settings.telemetry,
        },
    )
    _say_split(address)
    if address.split_over:
        raise typer.Exit(1)


@analytics_app.command("status")
def status_command() -> None:
    """Check the history tables: exit 1 unless they are all there and deduplicate, and
    CLICKHOUSE_URL reaches one shard."""
    from reflowfy.analytics import one_shard, schema

    settings = _settings()
    with _session(settings) as client:
        address = one_shard.look(client, settings, one_shard.CONNECTIONS)
        found = schema.status(client, settings)
    console.print(
        f"ClickHouse {escape(found.server_version)}, database {escape(settings.database)}"
    )
    console.print(f"Schema versions applied: {found.applied or 'none'}")
    for table in found.missing_tables:
        console.print(f"[red]✗ missing table {escape(table)}[/red]")
    for version in found.pending:
        console.print(f"[red]✗ version {version} not applied[/red]")
    for table in found.missing_telemetry:
        console.print(f"[red]✗ missing telemetry table {escape(table)}[/red]")
    for table in found.without_dedup_window:
        console.print(f"[red]✗ {escape(table)} does not deduplicate retried inserts[/red]")
    for table, days in sorted(found.retention_days.items()):
        wanted = (
            settings.telemetry_retention_days
            if table in schema.TELEMETRY_TTL_MOMENTS
            else settings.retention_days
        )
        mark = "[green]✓[/green]" if days == wanted else "[yellow]![/yellow]"
        console.print(f"{mark} {escape(table)}: kept {days} days")
    _say_split(address)
    if address.split_over:  # what is missing may be another server's: init comes after the mend
        raise typer.Exit(1)
    if not found.ready or found.missing_telemetry:
        console.print("Run `reflowfy analytics init`")
        raise typer.Exit(1)
    console.print("[green]✓[/green] Ready")
