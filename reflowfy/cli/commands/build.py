"""Build and push Docker images to a private registry."""

from pathlib import Path
from typing import Optional

import typer
from python_on_whales import DockerClient
from python_on_whales.exceptions import DockerException

from reflowfy.cli.project import DEFAULT_PROJECT, IMAGES, image_repository, require_registry
from reflowfy.cli.utils import (
    base_image as reflowfy_base_image,
)
from reflowfy.cli.utils import (
    check_uv_project,
    console,
    get_dockerfiles_path,
    require_tool,
    warn_if_base_image_missing,
)

docker = DockerClient()


def _build_images(
    registry: str,
    project: str,
    push: bool,
    no_cache: bool = False,
    custom_tag: Optional[str] = None,
) -> None:
    """Helper to build and optionally push images."""
    from rich.panel import Panel

    cache_msg = " (no-cache)" if no_cache else ""
    console.print(
        Panel(f"Building images for registry: [bold cyan]{registry}[/bold cyan]{cache_msg}")
    )

    build_context = Path(".")
    check_uv_project(build_context)
    require_tool("docker", "build the images")
    reflowfy_base = reflowfy_base_image(build_context)
    warn_if_base_image_missing(reflowfy_base)

    if not (build_context / "src" / "pipelines").exists():
        console.print("⚠️  No 'src/pipelines/' folder found in current directory.", style="yellow")
        console.print(
            "   Make sure you're in your project root or run 'reflowfy init' first.", style="yellow"
        )

    for dockerfile_name, image_name in IMAGES.items():
        base_image = image_repository(registry, project, dockerfile_name)
        if custom_tag:
            tags = [f"{base_image}:{custom_tag}"]
        else:
            tags = [f"{base_image}:latest"]
            try:
                import reflowfy

                version = reflowfy.__version__
                tags.append(f"{base_image}:{version}")
            except ImportError:
                console.print(
                    "⚠️  Could not import reflowfy to get version for tagging.", style="yellow"
                )

        dockerfile = f"Dockerfile.{dockerfile_name}"
        dockerfiles_path = get_dockerfiles_path()
        dockerfile_full = dockerfiles_path / dockerfile

        console.print(
            f"📦 Building [bold]{image_name}[/bold] (Dockerfile: {dockerfile_full}, Base: {reflowfy_base})...",
            style="yellow",
        )

        try:
            # load=True guarantees the built image (with all tags) is loaded into
            # the local Docker daemon regardless of the active buildx driver. Without
            # it, the default "docker" driver happens to load the image but the
            # "docker-container" driver does not, leaving the subsequent push loop
            # with no local image to push.
            docker.build(
                str(build_context),
                file=str(dockerfile_full),
                tags=tags,
                cache=not no_cache,
                load=True,
                build_args={"REFLOWFY_BASE_IMAGE": reflowfy_base},
            )
            console.print(f"✅ Built [bold]{', '.join(tags)}[/bold]", style="green")

            if push:
                for tag in tags:
                    console.print(f"🚀 Pushing [bold]{tag}[/bold]...", style="blue")
                    docker.push(tag)
                    console.print(f"✅ Pushed [bold]{tag}[/bold]", style="green")
        except DockerException as e:
            # Its own message points at "the stacktrace", which is not printed: docker's
            # output, with the real reason, is already on the terminal above.
            console.print(
                f"❌ Failed to {'build/push' if push else 'build'} {image_name}: docker exited "
                f"with code {e.return_code}; its error is in the output above"
                + (" (is the registry reachable, and are you logged in?)" if push else ""),
                style="red",
            )
            raise typer.Exit(code=1)
        except Exception as e:
            console.print(f"❌ Failed to build/push {image_name}: {e}", style="red")
            raise typer.Exit(code=1)

    done = "Build & Push Complete!" if push else "Build Complete (not pushed)"
    console.print(Panel(f"🎉 {done}", style="bold green"))


def register(app: typer.Typer) -> None:
    """Register the build command."""

    @app.command()
    def build(
        registry: Optional[str] = typer.Option(
            None, envvar="REGISTRY", help="Private registry URL (e.g. registry.lab.local)"
        ),
        project: Optional[str] = typer.Option(
            None, envvar="PROJECT", help="Project/Namespace name"
        ),
        push: bool = typer.Option(True, help="Push images to registry after building"),
        no_cache: bool = typer.Option(False, "--no-cache", help="Build images without using cache"),
        tag: Optional[str] = typer.Option(
            None,
            "--tag",
            "-t",
            envvar="IMAGE_TAG",  # what `reflowfy deploy` asks for: build the same tag
            help="Specific tag for the image (or IMAGE_TAG; overrides default version tagging)",
        ),
    ) -> None:
        """
        Build the service images and push them to your registry.
        """
        project = project or DEFAULT_PROJECT
        _build_images(require_registry(registry), project, push, no_cache=no_cache, custom_tag=tag)
