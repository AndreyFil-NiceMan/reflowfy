"""Initialize a new Reflowfy project."""

import re
import secrets
import shutil
import subprocess
from pathlib import Path
from typing import Dict, Optional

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
from reflowfy.cli.utils import console
from reflowfy.core.text_file import write_file

#: The starter pipeline's name in templates/pipeline_template.py; init writes --name.
_TEMPLATE_PIPELINE_NAME = "simple_test_pipeline"

#: The examples beside the starter pipeline: (template, file, its label).
_EXAMPLES = [
    ("source_template.py", "sources/example_source.py", "source"),
    ("destination_template.py", "destinations/example_destination.py", "destination"),
    ("transformation_template.py", "transformations/example_transform.py", "transformation"),
    ("query_template.sql", "queries/example_query.sql", "query"),
    ("query_template.json", "queries/example_query.json", "query"),
]


def _write_new(path: Path, content: str, label: str) -> bool:
    """Write a starter file unless the user already has one there (init may run again
    in an existing project, and must never replace their code). True if written."""
    rel = f"{path.parent.parent.name}/{path.parent.name}/{path.name}"
    if path.exists():
        console.print(f"  ⏭️  Kept existing {label}: {rel}", style="dim")
        return False
    write_file(path, content)
    console.print(f"  ✅ Created {label}: {rel}", style="green")
    return True


def _write_config(
    path: Path, template: str, replacements: Optional[Dict[str, str]] = None, note: str = ""
) -> bool:
    """Write a project's own copy of a template, unless it has one already. True if written."""
    if path.exists():
        return False
    content = project_template(template).read_text(encoding="utf-8")
    for old, new in (replacements or {}).items():
        content = content.replace(old, new)
    write_file(path, content)
    console.print(f"  ✅ Created {path.name}{note}", style="green")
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

    _write_config(
        target_dir / "pyproject.toml",
        "pyproject.toml.template",
        {
            "{project_name}": _project_name(target_dir),
            "{reflowfy_version}": reflowfy.__version__,
        },
    )
    # .gitignore keeps .env (the Kafka password, registry settings) out of the repository.
    for name in (".dockerignore", ".gitignore"):
        _write_config(target_dir / name, f"{name[1:]}.template")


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


def _write_files(target_dir: Path, name: str) -> None:
    """Write every file of the project that is not there yet. A file that cannot be read from
    the package or written raises: a project with a part missing is not made."""
    for folder in ["pipelines", "sources", "destinations", "transformations", "queries"]:
        folder_dir = target_dir / "src" / folder
        existed = folder_dir.is_dir()
        folder_dir.mkdir(parents=True, exist_ok=True)
        init_file = folder_dir / "__init__.py"
        if not init_file.exists():
            write_file(init_file, "")
        if existed:
            console.print(f"  ✔ Exists src/{folder}/")
        else:
            console.print(f"  ✅ Created src/{folder}/", style="green")

    # The pipeline is called what --name says, as the next steps tell the user to run it
    # (`reflowfy test <name>`).
    sample_pipeline = target_dir / "src" / "pipelines" / f"{name}.py"
    content = project_template("pipeline_template.py").read_text(encoding="utf-8")
    _write_new(sample_pipeline, content.replace(_TEMPLATE_PIPELINE_NAME, name), "pipeline")

    # Tests for the sample pipeline (reflowfy.testing), and where recorded fixtures go.
    tests_dir = target_dir / "tests"
    (tests_dir / "fixtures").mkdir(parents=True, exist_ok=True)
    conftest = tests_dir / "conftest.py"
    if not conftest.exists():
        starter = project_template("conftest_template.py.tmpl")
        write_file(conftest, starter.read_text(encoding="utf-8"))
    test_file = tests_dir / f"test_{name}.py"
    # Only for the real template: its test imports its classes.
    is_template = b"def filter_active_users" in sample_pipeline.read_bytes()
    if is_template and not test_file.exists():
        write_file(
            test_file,
            project_template("pipeline_test_template.py.tmpl")
            .read_text(encoding="utf-8")
            .replace("__PIPELINE_MODULE__", name)
            .replace(_TEMPLATE_PIPELINE_NAME, name),
        )
        console.print(f"  ✅ Created tests: tests/test_{name}.py", style="green")

    for template, file, label in _EXAMPLES:
        content = project_template(template).read_text(encoding="utf-8")
        _write_new(target_dir / "src" / file, content, label)

    for dockerfile in [
        "Dockerfile.api",
        "Dockerfile.reflow-manager",
        "Dockerfile.worker",
        "docker-compose.yml",
        "otel-collector.yaml",
    ]:
        dest_file = target_dir / dockerfile
        if not dest_file.exists():
            # The package's own, not this folder's: that may be another project.
            write_file(dest_file, project_template(dockerfile).read_text(encoding="utf-8"))
            console.print(f"  ✅ Copied {dockerfile}", style="green")

    # uv project: the images install exactly what uv.lock pins.
    _write_uv_project(target_dir)

    env_dest = target_dir / ".env"
    # Fill POSTGRES_PASSWORD per project. A literal in the committed template
    # would be public knowledge - the same thing the chart's default-password
    # guard rejects.
    password = {"POSTGRES_PASSWORD=": f"POSTGRES_PASSWORD={secrets.token_urlsafe(18)}"}
    if _write_config(env_dest, ".env.template", password, " (configure your settings here)"):
        env_dest.chmod(0o600)
    else:
        console.print("  ⚠️ .env already exists, skipping", style="yellow")

    # Chart settings for `reflowfy deploy`, all commented out: the chart's defaults.
    chart_values = target_dir / VALUES_FILE
    if not chart_values.exists():
        content = project_template("deploy_values.yaml.template").read_text(encoding="utf-8")
        chart_values.parent.mkdir(parents=True, exist_ok=True)
        write_file(chart_values, content)
        console.print(f"  ✅ Created {VALUES_FILE.as_posix()}", style="green")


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
        try:
            target_dir.mkdir(parents=True, exist_ok=True)
            console.print(Panel(f"📦 Initializing Reflowfy project in: {target_dir.absolute()}"))
            _write_files(target_dir, name)
            if lock:
                _lock(target_dir)
            installed = (
                None if agent == "none" else report_install(target_dir, agent, False, docs_url)
            )
        except OSError as exc:  # it names the file
            console.print(
                f"❌ Could not make the project: {exc}", style="red", markup=False, soft_wrap=True
            )
            raise typer.Exit(code=1) from None

        # Say what was really written: with --agent none nothing, and without a docs
        # address no MCP entry.
        if installed is None:
            agents_note = "Coding agents: none set up (reflowfy skill install adds them)."
        elif installed.docs_mcp:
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
        has_tools = pyproject.exists() and "reflowfy[test]" in pyproject.read_text(encoding="utf-8")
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
