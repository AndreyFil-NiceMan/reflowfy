"""Initialize a new Reflowfy project."""

import re
import secrets
import shutil
import subprocess
from pathlib import Path
from typing import Optional

import typer
from rich.markup import escape

from reflowfy.agent import AGENT_CHOICES
from reflowfy.cli.commands.new_cmd import check_name
from reflowfy.cli.commands.skill_cmd import (
    DOCS_URL_HELP,
    check_docs_url,
    report_install,
    shown_mcp_url,
)
from reflowfy.cli.helm_values import VALUES_FILE
from reflowfy.cli.project import cd
from reflowfy.cli.project import template_path as project_template
from reflowfy.cli.utils import console, get_package_path

#: The starter pipeline's name in templates/pipeline_template.py; init writes --name.
_TEMPLATE_PIPELINE_NAME = "simple_test_pipeline"


def _write_new(path: Path, content: str, label: str) -> bool:
    """Write a starter file unless the user already has one there (init may run again
    in an existing project, and must never replace their code). True if written."""
    rel = f"{path.parent.parent.name}/{path.parent.name}/{path.name}"
    if path.exists():
        console.print(f"  ⏭️  Kept existing {label}: {rel}", style="dim")
        return False
    path.write_text(content)
    console.print(f"  ✅ Created {label}: {rel}", style="green")
    return True


def _find_uv() -> Optional[str]:
    """Path to the uv executable, or None. A function so tests can stub it."""
    return shutil.which("uv")


def _project_name(target_dir: Path) -> str:
    """A valid PEP 508 project name derived from the directory name."""
    name = re.sub(r"[^A-Za-z0-9._-]+", "-", target_dir.absolute().name).strip("-._").lower()
    # Not the framework's own name: a project cannot depend on itself, and has no lock.
    return name if name and name != "reflowfy" else "reflowfy-project"


def _write_uv_project(target_dir: Path) -> None:
    """Scaffold pyproject.toml, .dockerignore and .gitignore; existing files are left alone."""
    import reflowfy

    templates = get_package_path() / "templates"
    pyproject = target_dir / "pyproject.toml"
    pyproject_template = templates / "pyproject.toml.template"
    if not pyproject.exists() and pyproject_template.exists():
        pyproject.write_text(
            pyproject_template.read_text()
            .replace("{project_name}", _project_name(target_dir))
            .replace("{reflowfy_version}", reflowfy.__version__)
        )
        console.print("  ✅ Created pyproject.toml", style="green")

    # .gitignore keeps .env (the Kafka password, registry settings) out of the repository.
    for name in (".dockerignore", ".gitignore"):
        ignore = target_dir / name
        ignore_template = templates / f"{name[1:]}.template"
        if not ignore.exists() and ignore_template.exists():
            ignore.write_text(ignore_template.read_text())
            console.print(f"  ✅ Created {name}", style="green")


def _lock(target_dir: Path) -> None:
    """Run `uv lock` so the project builds straight away; warn instead of failing."""
    if not (target_dir / "pyproject.toml").exists() or (target_dir / "uv.lock").exists():
        return
    uv = _find_uv()
    if uv is None:
        console.print(
            "  ⚠️ uv not found — install it and run `uv lock` here; the images need uv.lock",
            style="yellow",
        )
        return
    result = subprocess.run(
        [uv, "lock"], cwd=target_dir, capture_output=True, text=True, check=False
    )
    if result.returncode == 0:
        console.print("  ✅ Created uv.lock", style="green")
    else:
        detail = (result.stderr or result.stdout).strip().splitlines()
        console.print(
            f"  ⚠️ `uv lock` failed ({detail[-1] if detail else 'no output'}) — "
            "fix it and run `uv lock` here; the images need uv.lock",
            style="yellow",
        )


def register(app: typer.Typer) -> None:
    """Register the init command."""

    @app.command()
    def init(
        path: str = typer.Argument(".", help="Directory to initialize (defaults to current)"),
        name: str = typer.Option("my_pipeline", help="Name of your first pipeline"),
        lock: bool = typer.Option(
            True, "--lock/--no-lock", help="Run `uv lock` to create uv.lock (needs uv)"
        ),
        agent: str = typer.Option(
            "both",
            "--agent",
            help="Write the coding-agent context (AGENTS.md and the reflowfy skill) for: "
            "claude, opencode or both. 'none' skips it.",
        ),
        docs_url: Optional[str] = typer.Option(None, "--docs-url", help=DOCS_URL_HELP),
    ) -> None:
        """
        Make a new project with a sample pipeline and its tests.
        """
        from rich.panel import Panel

        check_name(name, "pipeline")
        if agent != "none" and agent not in AGENT_CHOICES:
            console.print(
                f"❌ --agent must be one of: {', '.join([*AGENT_CHOICES, 'none'])}",
                style="red",
                markup=False,
                soft_wrap=True,
            )
            raise typer.Exit(code=2)
        if agent != "none":
            check_docs_url(docs_url)
        target_dir = Path(path)
        target_dir.mkdir(parents=True, exist_ok=True)

        console.print(Panel(f"📦 Initializing Reflowfy project in: {target_dir.absolute()}"))

        # Create all 4 component directories
        for folder in ["pipelines", "sources", "destinations", "transformations", "queries"]:
            folder_dir = target_dir / "src" / folder
            existed = folder_dir.is_dir()
            folder_dir.mkdir(parents=True, exist_ok=True)
            # Create __init__.py for Python package recognition
            init_file = folder_dir / "__init__.py"
            if not init_file.exists():
                init_file.write_text("")
            if existed:
                console.print(f"  ✔ Exists src/{folder}/")
            else:
                console.print(f"  ✅ Created src/{folder}/", style="green")

        # Create sample pipeline
        pipelines_dir = target_dir / "src" / "pipelines"
        sample_pipeline = pipelines_dir / f"{name}.py"
        try:
            template_path = project_template("pipeline_template.py")

            # The pipeline is called what --name says, as the next steps below tell the
            # user to run it (`reflowfy test <name>`).
            content = template_path.read_text().replace(_TEMPLATE_PIPELINE_NAME, name)
            _write_new(sample_pipeline, content, "pipeline")

        except Exception as e:
            console.print(f"⚠️  Could not load pipeline template: {e}", style="yellow")
            class_name = "".join(word.capitalize() for word in name.split("_"))
            _write_new(
                sample_pipeline,
                f'''"""
A simple Reflowfy pipeline.

Auto-registered — no need to call pipeline_registry.register().
"""
from reflowfy import AbstractPipeline

class {class_name}(AbstractPipeline):
    name = "{name}"
    def define_source(self, runtime_params): return []
    def define_destination(self, records, runtime_params): return []
    def define_transformations(self, records, runtime_params): return []
''',
                "pipeline",
            )

        # Tests for the sample pipeline (reflowfy.testing), and where recorded
        # fixtures go. Only for the real template: its test imports its classes.
        tests_dir = target_dir / "tests"
        try:
            test_template = get_package_path() / "templates" / "pipeline_test_template.py.tmpl"
            conftest_template = get_package_path() / "templates" / "conftest_template.py.tmpl"
            (tests_dir / "fixtures").mkdir(parents=True, exist_ok=True)
            conftest = tests_dir / "conftest.py"
            if not conftest.exists():
                conftest.write_text(conftest_template.read_text())
            test_file = tests_dir / f"test_{name}.py"
            if "def filter_active_users" in sample_pipeline.read_text() and not test_file.exists():
                test_file.write_text(
                    test_template.read_text()
                    .replace("__PIPELINE_MODULE__", name)
                    .replace(_TEMPLATE_PIPELINE_NAME, name)
                )
                console.print(f"  ✅ Created tests: tests/test_{name}.py", style="green")
        except Exception as e:
            console.print(f"  ⚠️ Could not create tests: {e}", style="yellow")

        # Create sample source
        source_file = target_dir / "src" / "sources" / "example_source.py"
        try:
            template_path = project_template("source_template.py")
            if template_path.exists():
                _write_new(source_file, template_path.read_text(), "source")
        except Exception as e:
            console.print(f"  ⚠️ Could not create example source: {e}", style="yellow")

        # Create sample destination
        dest_file = target_dir / "src" / "destinations" / "example_destination.py"
        try:
            template_path = project_template("destination_template.py")
            if template_path.exists():
                _write_new(dest_file, template_path.read_text(), "destination")
        except Exception as e:
            console.print(f"  ⚠️ Could not create example destination: {e}", style="yellow")

        # Create sample transformation
        transform_file = target_dir / "src" / "transformations" / "example_transform.py"
        try:
            template_path = project_template("transformation_template.py")
            if template_path.exists():
                _write_new(transform_file, template_path.read_text(), "transformation")
        except Exception as e:
            console.print(f"  ⚠️ Could not create example transformation: {e}", style="yellow")

        # Create sample query templates (SQL + JSON)
        for tpl_name, out_name in [
            ("query_template.sql", "example_query.sql"),
            ("query_template.json", "example_query.json"),
        ]:
            query_file = target_dir / "src" / "queries" / out_name
            try:
                template_path = project_template(tpl_name)
                if template_path.exists():
                    _write_new(query_file, template_path.read_text(), "query")
            except Exception as e:
                console.print(f"  ⚠️ Could not create {out_name}: {e}", style="yellow")

        # Copy Dockerfiles if not present
        try:
            for dockerfile in [
                "Dockerfile.api",
                "Dockerfile.reflow-manager",
                "Dockerfile.worker",
                "docker-compose.yml",
                "otel-collector.yaml",
            ]:
                # The package's own, not this folder's: that may be another project.
                src_file = project_template(dockerfile)
                dest_file = target_dir / dockerfile
                if src_file.exists() and not dest_file.exists():
                    shutil.copy(src_file, dest_file)
                    console.print(f"  ✅ Copied {dockerfile}", style="green")
        except Exception as e:
            console.print(f"  ⚠️ Could not copy Dockerfiles: {e}", style="yellow")

        # uv project: the images install exactly what uv.lock pins.
        try:
            _write_uv_project(target_dir)
        except Exception as e:
            console.print(f"  ⚠️ Could not create pyproject.toml: {e}", style="yellow")
        if lock:
            _lock(target_dir)

        # Generate .env file from template
        try:
            env_template_path = project_template(".env.template")

            env_dest = target_dir / ".env"
            if env_template_path.exists() and not env_dest.exists():
                # Fill POSTGRES_PASSWORD per project. A literal in the committed
                # template would be public knowledge - the same thing the chart's
                # default-password guard rejects.
                content = env_template_path.read_text().replace(
                    "POSTGRES_PASSWORD=", f"POSTGRES_PASSWORD={secrets.token_urlsafe(18)}", 1
                )
                env_dest.write_text(content)
                env_dest.chmod(0o600)
                console.print("  ✅ Created .env (configure your settings here)", style="green")
            elif env_dest.exists():
                console.print("  ⚠️ .env already exists, skipping", style="yellow")
        except Exception as e:
            console.print(f"  ⚠️ Could not create .env: {e}", style="yellow")

        # Chart settings for `reflowfy deploy`, all commented out: the chart's defaults.
        try:
            chart_values = target_dir / VALUES_FILE
            if not chart_values.exists():
                content = project_template("deploy_values.yaml.template").read_text()
                chart_values.parent.mkdir(parents=True, exist_ok=True)
                chart_values.write_text(content)
                console.print(f"  ✅ Created {VALUES_FILE.as_posix()}", style="green")
        except Exception as e:
            console.print(f"  ⚠️ Could not create {VALUES_FILE.as_posix()}: {e}", style="yellow")

        # Say what was really written: with --agent none nothing, and without a docs
        # address no MCP entry (the panel used to claim both regardless).
        if agent == "none":
            agents_note = "Coding agents: none set up (reflowfy skill install adds them)."
        else:
            installed = report_install(target_dir, agent, False, docs_url)
            if installed.docs_mcp:
                agents_note = (
                    "Coding agents: AGENTS.md and the reflowfy skill were written; they read\n"
                    f"the docs over MCP from {shown_mcp_url(installed.docs_url)}."
                )
            else:
                agents_note = (
                    "Coding agents: AGENTS.md and the reflowfy skill were written, but no docs\n"
                    "server is configured: reflowfy skill install --docs-url <address>."
                )

        # A project from before the dev group was scaffolded keeps its own pyproject.toml.
        pyproject = target_dir / "pyproject.toml"
        has_tools = pyproject.exists() and "reflowfy[test]" in pyproject.read_text()
        add_tools = "" if has_tools else ' (needs: uv add --dev "reflowfy\\[test]")'
        # Nothing to change to when the project was made in this folder.
        steps = [] if target_dir.resolve() == Path.cwd() else [escape(cd(path))]
        steps += [
            f"reflowfy test {name} --dry-run   — run the sample; no Docker needed",
            f"Edit src/pipelines/{name}.py, and try it again the same way",
            f"uv run pytest   — run its tests{add_tools}",
            "reflowfy run --build   — run the whole stack in Docker",
        ]
        next_steps = "\n".join(f"  {n}. {step}" for n, step in enumerate(steps, 1))

        console.print(
            Panel(
                f"""
🎉 Project initialized!

Project structure:
  src/pipelines/          — Define your data pipelines here
  src/sources/            — Reusable source configurations (plain functions)
  src/destinations/       — Reusable destination configurations (plain functions)
  src/transformations/    — Shared transformations (@transformation decorator)
  src/queries/            — Reusable query templates for sources (SQL, Elastic, etc.)
  tests/                  — Tests for your pipelines (uv run pytest)

Next steps:
{next_steps}

Later:
  reflowfy new pipeline <name>   — add a pipeline (or source, destination, transformation)
  uv add <package>               — add a dependency; commit pyproject.toml and uv.lock
  What your pipelines read (secret("ORDERS_DB_URL")) goes in .env.pipelines.
  Before a deploy, fill in .env (Kafka, registry, database), and deploy/values.yaml for
  disk, memory, CPU and KEDA. Then run
  reflowfy build and reflowfy deploy (--platform kubernetes for Rancher).

{agents_note}
""",
                style="bold green",
            )
        )
