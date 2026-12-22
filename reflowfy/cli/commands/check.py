"""Verify deployment health."""

import subprocess
from typing import Optional

import typer

from reflowfy.cli.project import RELEASE
from reflowfy.cli.utils import console, require_tool


def register(app: typer.Typer) -> None:
    """Register the check command."""

    @app.command()
    def check(
        namespace: Optional[str] = typer.Option(
            None,
            envvar="NAMESPACE",
            help="Namespace of the deployment; kubectl's current one when not set (or set NAMESPACE in .env)",
        ),
    ) -> None:
        """
        Show whether a deployment's pods are running.
        """
        require_tool("kubectl", "check the deployment's pods")
        console.print("🔍 Checking Pod Status...")
        cmd = ["kubectl", "get", "pods", "-l", f"app.kubernetes.io/instance={RELEASE}"]
        if namespace:
            cmd += ["-n", namespace]
        result = subprocess.run(cmd)
        if result.returncode != 0:
            console.print(f"❌ kubectl failed (exit {result.returncode})", style="red")
            raise typer.Exit(code=result.returncode)
