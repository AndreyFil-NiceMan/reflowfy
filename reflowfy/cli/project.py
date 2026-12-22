"""What `build`, `deploy`, `check` and `init` agree on about a Reflowfy project.

The image names, the Helm release, the registry requirement and where a bundled
template is found used to be written into each command separately.
"""

import shlex
from pathlib import Path
from typing import Dict, List, Optional

import typer

from reflowfy.cli.utils import console, get_package_path

#: The Helm release every command installs or inspects.
RELEASE = "reflowfy"
DEFAULT_PROJECT = "reflowfy"

#: Image name per service, and the Dockerfile.<service> it is built from.
IMAGES: Dict[str, str] = {
    "api": "reflowfy-api",
    "reflow-manager": "reflowfy-reflow-manager",
    "worker": "reflowfy-worker",
}


def image_repository(registry: str, project: str, service: str) -> str:
    """``<registry>/<project>/<image>`` for one service (no tag)."""
    return f"{registry}/{project}/{IMAGES[service]}"


def require_registry(registry: Optional[str]) -> str:
    """The registry, or exit with the message both `build` and `deploy` give."""
    if registry:
        return registry
    console.print("❌ Registry is required. Set --registry or REGISTRY in .env", style="red")
    if not Path(".env").exists():
        console.print("⚠️  No .env file found in current directory.", style="yellow")
    raise typer.Exit(code=1)


def template_path(name: str) -> Path:
    """A file under ``reflowfy/templates``: the installed package's, else the source
    tree's (running from a checkout). May not exist; callers check."""
    bundled = get_package_path() / "templates" / name
    return bundled if bundled.exists() else Path("reflowfy/templates") / name


#: The folders of a project's own code: under src/ as `reflowfy init` makes them, or beside
#: each other in a project that has no src/.
COMPONENTS = ("pipelines", "sources", "destinations", "transformations")


def _holds_components(folder: Path) -> bool:
    return any((folder / name).is_dir() for name in COMPONENTS)


def components_dir() -> Optional[Path]:
    """Where this folder's project keeps its components (``src``, or ``.`` for a project
    without one), or None when this folder is not the root of a project."""
    if _holds_components(Path("src")):
        return Path("src")
    # In a project's own src/ the components are right here too, but it is not the root.
    if _holds_components(Path(".")) and not _holds_components(Path("..") / "src"):
        return Path(".")
    return None


def _nearby_projects() -> List[Path]:
    """The project this folder is inside of, else the ones directly under it."""
    here = Path.cwd()
    for folder in here.parents:
        if _holds_components(folder / "src"):
            return [folder]
    try:
        return sorted(d for d in here.iterdir() if _holds_components(d / "src"))
    except OSError:
        return []


def not_in_project() -> str:
    """What to say in a folder that is not a project's root: where the project is."""
    found = _nearby_projects()
    if not found:
        return "This folder is not a Reflowfy project. Make one with: reflowfy init"
    first = found[0]
    where = str(first if first in Path.cwd().parents else first.relative_to(Path.cwd()))
    others = f" (or {', '.join(d.name for d in found[1:])})" if found[1:] else ""
    return (
        f"This folder is not the root of a Reflowfy project. Run: cd {shlex.quote(where)}{others}"
    )
