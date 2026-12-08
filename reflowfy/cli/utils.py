"""Shared utilities for CLI commands."""

import shutil
from pathlib import Path

import typer
from rich.console import Console

console = Console()


def get_package_path() -> Path:
    """Get the path to the installed reflowfy package."""
    import reflowfy

    return Path(reflowfy.__file__).parent


def get_helm_chart_path() -> Path:
    """Get path to the bundled Helm chart. Falls back to local ./helm/reflowfy if available."""
    # Priority 1: Local development (./helm/reflowfy)
    local_chart = Path("./helm/reflowfy")
    if local_chart.exists() and (local_chart / "Chart.yaml").exists():
        return local_chart

    # Priority 1.5: Local development from root (./reflowfy/helm/reflowfy)
    root_chart = Path("reflowfy/helm/reflowfy")
    if root_chart.exists() and (root_chart / "Chart.yaml").exists():
        return root_chart

    # Priority 2: Bundled in package
    bundled_chart = get_package_path() / "helm" / "reflowfy"
    if bundled_chart.exists():
        return bundled_chart

    raise FileNotFoundError(
        "Helm chart not found. Ensure you're in the project root or have installed reflowfy with bundled charts."
    )


def get_dockerfiles_path() -> Path:
    """Get path to Dockerfiles (templates for init or dev source)."""
    # Priority 1: Current directory (User project or Development mode)
    if Path("Dockerfile.api").exists() or Path("Dockerfile.reflow-manager").exists():
        return Path(".")

    # Priority 2: Templates bundled in package (Production/Init mode)
    return get_package_path() / "templates"


def check_uv_project(project_dir: Path = Path(".")) -> None:
    """Exit with a clear message unless the project has pyproject.toml and uv.lock.

    The service images run `uv sync --locked`; without this check a missing lock
    surfaces as a COPY error deep in the docker build output.
    """
    missing = [f for f in ("pyproject.toml", "uv.lock") if not (project_dir / f).exists()]
    if missing:
        console.print(
            f"❌ Missing {' and '.join(missing)}. The images install dependencies from uv.lock: "
            "run `reflowfy init` for a pyproject.toml, then `uv lock`.",
            style="red",
        )
        raise typer.Exit(code=1)


#: shutil.which, by its own name so tests can fake the tools without touching shutil.
_which = shutil.which

#: Where to get each external tool a command runs.
TOOL_HINTS = {
    "docker": "install Docker (https://docs.docker.com/get-docker/)",
    "kubectl": "install kubectl and log in to the cluster",
    "helm": "install Helm 3 (https://helm.sh/docs/intro/install/)",
}


def require_tool(name: str, purpose: str) -> str:
    """The path of an external command, or a clear error and exit 1 when it is not on
    PATH (instead of a FileNotFoundError traceback from subprocess)."""
    path = _which(name)
    if path is None:
        hint = TOOL_HINTS.get(name, f"install {name}")
        console.print(
            f"❌ '{name}' was not found on PATH; it is needed to {purpose}: {hint}.", style="red"
        )
        raise typer.Exit(code=1)
    return path
