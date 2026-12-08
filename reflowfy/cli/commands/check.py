"""Verify deployment health."""

import subprocess
import typer

from reflowfy.cli.project import RELEASE
from reflowfy.cli.utils import console, require_tool


def register(app: typer.Typer) -> None:
    """Register the check command."""

    @app.command()
    def check() -> None:
        """
        Verify deployment health.
        """
        require_tool("kubectl", "check the deployment's pods")
        console.print("🔍 Checking Pod Status...")
        result = subprocess.run(
            ["kubectl", "get", "pods", "-l", f"app.kubernetes.io/instance={RELEASE}"]
        )
        if result.returncode != 0:
            console.print(f"❌ kubectl failed (exit {result.returncode})", style="red")
            raise typer.Exit(code=result.returncode)
