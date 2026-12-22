"""Run Reflowfy locally using Docker Compose."""

import subprocess
import typer

from reflowfy.cli.deploy_values import compose_env_note
from reflowfy.cli.project import project_root
from reflowfy.cli.utils import (
    base_image,
    check_uv_project,
    console,
    require_tool,
    warn_if_base_image_missing,
)


def register(app: typer.Typer) -> None:
    """Register the run command."""

    @app.command()
    def run(
        build: bool = typer.Option(False, "--build", "-b", help="Rebuild images before starting"),
        detach: bool = typer.Option(False, "--detach", "-d", help="Run in background"),
    ) -> None:
        """
        Run locally using Docker Compose (Dev Mode).
        """
        from rich.panel import Panel

        console.print(Panel("🚀 Starting Local Development Stack"))
        require_tool("docker", "run the stack with Docker Compose")

        note = compose_env_note(project_root())
        if note:
            console.print(note, style="yellow", markup=False)

        if build:
            check_uv_project()
            warn_if_base_image_missing(base_image())
            console.print("🔨 Building images with --no-cache...", style="yellow")
            try:
                subprocess.run(["docker", "compose", "build", "--no-cache"], check=True)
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
