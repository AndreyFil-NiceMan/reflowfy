"""Shared utilities for CLI commands."""

import logging
import os
import re
import shutil
import subprocess
from functools import partial
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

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
    """Where `build` finds the Dockerfiles: the project's own, else the package's."""
    if Path("Dockerfile.api").exists() or Path("Dockerfile.reflow-manager").exists():
        return Path(".")

    return get_package_path() / "templates"


def check_uv_project(project_dir: Path = Path(".")) -> None:
    """Exit with a clear message unless the project has pyproject.toml and uv.lock.

    The service images run `uv sync --locked`; without this check a missing lock
    surfaces as a COPY error deep in the docker build output.
    """
    missing = [f for f in ("pyproject.toml", "uv.lock") if not (project_dir / f).exists()]
    if missing:
        fix = (
            "run `uv lock` here"  # a project that has its pyproject.toml needs only that
            if missing == ["uv.lock"]
            else "run `reflowfy init` for a pyproject.toml, then `uv lock`"
        )
        console.print(
            f"❌ Missing {' and '.join(missing)}. The images install dependencies from uv.lock: "
            f"{fix}.",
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


#: subprocess.run, by its own name: the run command's tests replace subprocess.run and
#: assert the docker commands it got, which this check is not one of.
_run_quietly = subprocess.run


def ask_cluster(args: List[str]) -> Tuple[Optional[str], str]:
    """What kubectl (or oc, whichever is installed) prints for ``args``, and "". None and why
    when it could not be asked."""
    tool = next((name for name in ("kubectl", "oc") if _which(name)), None)
    if tool is None:
        return None, "neither kubectl nor oc was found on PATH"
    cmd = [tool, *args, "--request-timeout=15s"]
    context = os.environ.get("HELM_KUBECONTEXT")
    if context:  # helm's own setting: ask the cluster helm is going to change
        cmd += ["--context", context]
    try:
        # The timeout covers a login plugin that waits for ever; the flag, only the request.
        asked = _run_quietly(cmd, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, f"{tool}: {type(exc).__name__}"
    if asked.returncode != 0:
        lines = asked.stderr.strip().splitlines()
        return None, lines[-1] if lines else f"{tool} failed (exit {asked.returncode})"
    return asked.stdout.strip(), ""


DEFAULT_BASE_IMAGE = "reflowfy-base:latest"


def base_image(project_dir: Path = Path(".")) -> str:
    """The base image the service Dockerfiles build FROM, as Docker Compose resolves it:
    ``REFLOWFY_BASE_IMAGE`` from the environment, else from the project's ``.env``."""
    image = os.environ.get("REFLOWFY_BASE_IMAGE", "").strip()
    if image:
        return image
    env_file = project_dir / ".env"
    if env_file.is_file():
        for line in env_file.read_text(encoding="utf-8", errors="replace").splitlines():
            key, sep, value = line.strip().partition("=")
            image = _dotenv_value(value)
            if sep and key.strip() == "REFLOWFY_BASE_IMAGE" and image:
                return image
    return DEFAULT_BASE_IMAGE


def _dotenv_value(value: str) -> str:
    """A ``.env`` value as Docker Compose reads it: a quoted one up to its closing quote,
    an unquoted one up to a `` #`` comment. The scaffolded line carries a comment, which
    was read as part of the image name."""
    value = value.strip()
    if value[:1] in ("'", '"'):
        quote = value[0]
        return value[1:].partition(quote)[0]
    return re.split(r"\s#", value, maxsplit=1)[0].strip()


#: How long Docker has to answer a question about an image. A working one takes well under a
#: second; Docker Desktop waking up from its idle mode takes several.
DOCKER_ANSWER_SECONDS = 20


def warn_if_base_image_missing(image: str) -> None:
    """A yellow hint when ``image`` is not in the local Docker daemon.

    Without it the build failed with BuildKit's "pull access denied" dump for
    ``docker.io/library/reflowfy-base``, which says nothing about ``docker load``.
    Only a warning: the image may be in a registry the build pulls from.

    Exits when Docker does not answer at all: the build would wait for it for ever, silently.
    """
    try:
        found = (
            _run_quietly(
                ["docker", "image", "inspect", image],
                capture_output=True,
                check=False,
                timeout=DOCKER_ANSWER_SECONDS,
            ).returncode
            == 0
        )
    except subprocess.TimeoutExpired:
        console.print(
            f"❌ Docker is not responding: `docker image inspect {image}` got no answer in "
            f"{DOCKER_ANSWER_SECONDS} seconds. Restart Docker and try again.",
            style="red",
        )
        raise typer.Exit(code=1)
    except OSError:
        return  # docker could not be run at all: the build reports that itself
    if not found:
        console.print(
            f"⚠️  Base image {image} is not loaded in Docker. Unless it is in a registry the "
            "build can pull from, load it first: docker load < reflowfy-base-<version>.tar.gz "
            "(from the release), or set REFLOWFY_BASE_IMAGE.",
            style="yellow",
        )


#: What loading a project logs, for the services' startup logs.
_LOADING_LOGGERS = ("core.pipeline_discovery", "core.abstract_pipeline", "core.registry")


def quiet_loading(ctx: typer.Context) -> None:
    """Keep the project's loading out of the output until the command ends.

    The command prints every problem itself, one line each; the log had the same ones
    again, each with a traceback through importlib. LOG_LEVEL=DEBUG keeps them.
    """
    if os.getenv("LOG_LEVEL", "").strip().upper() == "DEBUG":
        return
    for name in _LOADING_LOGGERS:
        log = logging.getLogger(f"reflowfy.{name}")
        ctx.call_on_close(partial(log.setLevel, log.level))
        log.setLevel(logging.CRITICAL)


def masked(params: Dict[str, Any]) -> Dict[str, Any]:
    """``params`` as the CLI may print them: credential-named values and URL passwords hidden.

    ``reflowfy test -p api_token=…`` used to echo the token on the Params line, the
    ``--param`` line, the -v ``runtime_params`` dump and ``--json`` (CI logs keep them).
    """
    from reflowfy.core.secrets import redact_config

    return dict(redact_config(params))


def masked_value(name: str, value: Any) -> Any:
    """One parameter's value as the CLI may print it (see :func:`masked`)."""
    return masked({name: value})[name]
