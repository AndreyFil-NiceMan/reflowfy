"""What `build`, `deploy`, `check` and `init` agree on about a Reflowfy project.

The image names, the Helm release, the registry requirement and where a bundled
template is found used to be written into each command separately.
"""

import os
import re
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


def _has_pipelines(folder: Path) -> bool:
    """Whether the services would find a project's pipelines in ``folder``."""
    module = os.getenv("PIPELINE_MODULE", "pipelines")
    try:
        return folder.joinpath(*module.split(".")).is_dir()
    except OSError:  # a folder of somebody else's
        return False


def _is_root(folder: Path) -> bool:
    """A project keeps its code in src/, or right in its root. A project's own src/ holds the
    pipelines too, but is not its root."""
    return _has_pipelines(folder / "src") or (folder.name != "src" and _has_pipelines(folder))


def _projects_below() -> List[Path]:
    """The projects directly under this folder."""
    try:
        return sorted(folder for folder in Path.cwd().iterdir() if _is_root(folder))
    except OSError:
        return []


def components_dir() -> Optional[Path]:
    """Where the project in this folder keeps its code: ``src``, or ``.`` for a project without
    one. None when this folder is not the root of a project."""
    if _is_root(Path.cwd()):
        return Path("src") if _has_pipelines(Path("src")) else Path(".")
    # A project with no pipeline yet, unless it is a home folder's src/ beside real projects.
    return Path("src") if Path("src").is_dir() and not _projects_below() else None


def cd(folder: str) -> str:
    """The command that changes to ``folder``, quoted as every shell takes it, cmd.exe too."""
    return f'cd "{folder}"' if re.search(r"[^\w./\\:-]", folder) else f"cd {folder}"


def not_in_project() -> str:
    """What to say in a folder that is not a project's root: where the project is."""
    found = _projects_below() or [f for f in Path.cwd().parents if _is_root(f)][:1]
    if not found:
        return "This folder is not a Reflowfy project. Make one with: reflowfy init"
    first = found[0]
    where = first.name if first.parent == Path.cwd() else str(first)
    others = f" (or {', '.join(d.name for d in found[1:])})" if found[1:] else ""
    return f"This folder is not the root of a Reflowfy project. Run: {cd(where)}{others}"
