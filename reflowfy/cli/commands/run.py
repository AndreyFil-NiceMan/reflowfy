"""Run Reflowfy locally using Docker Compose."""

import subprocess
from pathlib import Path
from typing import Optional

import typer

from reflowfy.cli.deploy_values import compose_env_note
from reflowfy.cli.utils import (
    base_image,
    check_uv_project,
    console,
    require_tool,
    warn_if_base_image_missing,
)


def _address(service: str, port: int) -> Optional[str]:
    """Where a service of the running stack answers on this machine, asked of Compose: the
    project's docker-compose.yml may publish another port. None when it is not running."""
    result = subprocess.run(
        ["docker", "compose", "port", service, str(port)], capture_output=True, text=True
    )
    host, _, published = (result.stdout or "").strip().partition("\n")[0].rpartition(":")
    if result.returncode != 0 or published in ("", "0"):
        return None
    host = "localhost" if host in ("0.0.0.0", "[::]", "127.0.0.1") else host
    return f"http://{host}:{published}"


def _print_addresses() -> None:
    """Say where the stack just started in the background is."""
    api, manager = _address("api", 8000), _address("reflow-manager", 8001)
    if api:
        console.print(f"  API:      {api}")
        console.print(f"  Swagger:  {api}/docs")
    if manager:
        console.print(f"  Manager:  {manager}")


def register(app: typer.Typer) -> None:
    """Register the run command."""

    @app.command()
    def run(
        build: bool = typer.Option(False, "--build", "-b", help="Rebuild images before starting"),
        detach: bool = typer.Option(False, "--detach", "-d", help="Run in background"),
    ) -> None:
        """
        Run the whole stack on this machine with Docker Compose.
        """
        from rich.panel import Panel

        console.print(Panel("🚀 Starting Local Development Stack"))
        require_tool("docker", "run the stack with Docker Compose")

        note = compose_env_note(Path("."))
        if note:
            console.print(note, style="yellow", markup=False)

        if build:
            check_uv_project()
            warn_if_base_image_missing(base_image())
            console.print("🔨 Building images...", style="yellow")
            try:
                subprocess.run(["docker", "compose", "build"], check=True)
                console.print("✅ Build complete", style="green")
            except subprocess.CalledProcessError:
                console.print("❌ Build failed", style="red")
                raise typer.Exit(code=1)

        cmd = ["docker", "compose", "up"]
        if detach:
            cmd.append("-d")

        try:
            result = subprocess.run(cmd)
        except KeyboardInterrupt:
            console.print("\n👋 Stopping...")
            return
        if result.returncode != 0:
            console.print(f"❌ docker compose up failed (exit {result.returncode})", style="red")
            raise typer.Exit(code=result.returncode)
        if detach:
            _print_addresses()
