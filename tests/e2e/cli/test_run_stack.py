"""The everyday loop with Docker up: `reflowfy run --build`, `run -d`, and what a new
project's preview prints and locks."""

import json
import socket
import subprocess
import uuid
from pathlib import Path
from typing import Any

from tests.cli import test_init as init_cases
from tests.cli.authoring_mistakes import pipeline

WORKSPACE = Path(__file__).resolve().parents[3] / "e2e_workspace"

# Two services under the names of the real ones, on ports Docker picks. The image is built
# from nothing but a file, so it needs no registry; the containers run postgres's (local).
COMPOSE = """
name: {name}
services:
  api:
    image: postgres:15-alpine
    command: sleep 300
    ports: ['0:8000']
  {manager}:
    image: postgres:15-alpine
    command: sleep 300
    ports: ['0:8001']
  built:
    build: .
    image: {name}-built
    profiles: [never]
"""


def _docker(*args: str, cwd: Path) -> str:
    done = subprocess.run(["docker", *args], cwd=cwd, capture_output=True, text=True, check=True)
    return done.stdout.strip()


def check_run_build_and_addresses(project: Any) -> None:
    """`run --build -d` twice builds once, and prints the ports Compose published; a service
    that is not in the project has no address."""
    name = f"dx-{uuid.uuid4().hex[:8]}"
    compose = project.path / "docker-compose.yml"
    compose.write_text(COMPOSE.format(name=name, manager="reflow-manager"))
    (project.path / "Dockerfile").write_text("FROM scratch\nCOPY pyproject.toml /\n")
    (project.path / "uv.lock").write_text("version = 1\n")
    env = {"COMPOSE_PROJECT_NAME": name, "COMPOSE_PROFILES": "", "COMPOSE_BAKE": "false"}
    build = {**env, "COMPOSE_PROFILES": "never"}

    def down() -> None:
        subprocess.run(
            ["docker", "compose", "-p", name, "down", "--remove-orphans", "-t", "0"],
            cwd=project.path,
            capture_output=True,
        )

    try:
        # `built` is only in the build: a scratch image has nothing to start.
        images = []
        for _ in range(2):
            built = project.cli("run", "--build", "-d", env=build)
            assert "Build complete" in built.out, str(built)
            images.append(
                _docker("image", "inspect", "-f", "{{.Created}}", f"{name}-built", cwd=project.path)
            )
        assert images[0] == images[1], "the second build did not use the cache"

        (project.path / ".env.pipelines").write_text("ORDERS_TOKEN=s3cret\n")
        up = project.cli("run", "-d", env=env)
        assert up.code == 0, str(up)
        # This compose file has no env_file: the variable's name, never its value.
        said = " ".join(up.text.split())
        assert "The containers do not get ORDERS_TOKEN: put them in .env.pipelines and" in said
        assert "s3cret" not in said
        below = project.path / "src"  # Compose finds the file above, and so does the note
        assert "do not get ORDERS_TOKEN" in " ".join(
            project.cli("run", "-d", cwd=below, env=env).text.split()
        )
        api = _docker("compose", "-p", name, "port", "api", "8000", cwd=project.path)
        manager = _docker("compose", "-p", name, "port", "reflow-manager", "8001", cwd=project.path)
        api_port, manager_port = (a.rpartition(":")[2] for a in (api, manager))
        assert f"API:      http://localhost:{api_port}\n" in up.out, str(up)
        assert f"Swagger:  http://localhost:{api_port}/docs" in up.out
        assert f"Manager:  http://localhost:{manager_port}" in up.out

        down()
        compose.write_text(COMPOSE.format(name=name, manager="other"))
        without = project.cli("run", "-d", env=env)
        assert without.code == 0, str(without)
        assert "API:" in without.out and "Manager:" not in without.out, str(without)
    finally:
        down()
        subprocess.run(["docker", "image", "rm", "-f", f"{name}-built"], capture_output=True)


def test_run_reuses_the_build_cache_and_says_where_the_stack_is(project):
    check_run_build_and_addresses(project)


def check_a_silent_docker_ends_the_build(project: Any) -> None:
    """The real docker client against an address that takes the connection and never answers:
    `build` and `run --build` say so and exit. They used to wait for ever."""
    (project.path / "uv.lock").write_text("version = 1\n")
    with socket.create_server(("127.0.0.1", 0)) as silent:
        env = {"DOCKER_HOST": f"tcp://127.0.0.1:{silent.getsockname()[1]}"}
        for args in (["build", "--registry", "r.local", "--no-push"], ["run", "--build"]):
            done = project.cli(*args, env=env)
            said = " ".join(done.text.split())
            assert done.code == 1 and "Docker is not responding" in said, str(done)
            assert "Traceback" not in said, str(done)


def test_a_docker_that_never_answers_ends_the_build(project):
    check_a_silent_docker_ends_the_build(project)


def test_the_preview_adds_the_jobs_up_and_repeats_no_execution_id(project):
    init_cases.test_the_preview_adds_the_jobs_up_and_repeats_no_execution_id(project)


def test_a_step_that_ran_in_some_jobs_only_says_so(project):
    project.write_pipeline("some_jobs", SOME_JOBS)
    result = project.cli("test", "some_jobs", "--no-input", "--dry-run")
    assert result.code == 0, str(result)
    assert "✓ keep_even_jobs  6 → 4 records" in result.out, str(result)
    assert "this step emptied 1 of 3 jobs" in result.out
    assert "skipped 2: odd job" in result.out
    # Declined in the first job, and still one line in its place.
    assert "– tag  not applied in 1 of 3 jobs" in result.out
    assert result.out.count("✓ tag  2 → 2 records  (±0) in 2 of 3 jobs") == 1, str(result)
    steps = json.loads(project.cli("test", "some_jobs", "--no-input", "--dry-run", "--json").out)[
        "batches"
    ][0]["steps"]
    # The report keeps every job's step.
    assert [s["name"] for s in steps].count("keep_even_jobs") == 3


def test_the_jobs_of_a_preview_do_not_share_a_parameters_list(project):
    """What one job added to it, the next one saw; a worker's job never does."""
    shared = pipeline(
        "shared_list",
        settings="def define_parameters(self): from reflowfy import PipelineParameter; "
        "return [PipelineParameter(name='tags', param_type=list, default=['a'])]",
        define_source="raise AssertionError('define_jobs is used')",
        define_jobs="from reflowfy import job; return [job([{'id': 1}]), job([{'id': 2}])]",
        define_transformations="runtime_params['tags'].append('b'); "
        "print('tags:', runtime_params['tags']); return []",
    )
    shared = shared.replace("def define_jobs(self, records: Any,", "def define_jobs(self,")
    project.write_pipeline("shared_list", shared)
    result = project.cli("test", "shared_list", "--no-input", "--dry-run")
    assert result.code == 0, str(result)
    said = [line for line in result.text.splitlines() if "tags:" in line]
    assert len(said) == 2 and len(set(said)) == 1, str(result)


def test_a_step_that_fails_in_the_last_job_is_shown_after_the_totals(project):
    broken = SOME_JOBS.replace('"tagged": True', '"tagged": record["missing"]')
    project.write_pipeline("some_jobs", broken)
    result = project.cli("test", "some_jobs", "--no-input", "--dry-run")
    assert result.code == 1, str(result)
    assert "✓ keep_even_jobs  6 → 4 records" in result.out, str(result)
    assert "✗ tag  2 records in → failed" in result.out


SOME_JOBS = """
from reflowfy import (
    AbstractPipeline, RuntimeParams, SkipRecord, console_destination, job, transformation,
)


@transformation(per_record=True)
def keep_even_jobs(record, params):
    if record["job"] % 2:
        raise SkipRecord("odd job")
    return record


@transformation(per_record=True)
def tag(record, params):
    return {**record, "tagged": True}


class SomeJobs(AbstractPipeline[RuntimeParams]):
    name = "some_jobs"

    def define_jobs(self, params):
        for number in (0, 1, 2):
            yield job([{"job": number}, {"job": number}])

    def define_source(self, params):
        raise AssertionError("define_jobs plans this pipeline")

    def define_transformations(self, records, params):
        return [keep_even_jobs, tag]

    def should_apply_transformation(self, transformation, params, records):
        return not (transformation.name == "tag" and records and records[0]["job"] == 0)

    def define_destination(self, records, params):
        return console_destination()
"""


def test_the_locked_project_has_the_test_tools_and_the_images_do_not():
    """The workspace is a scaffolded project locked by `uv lock`: its dev group brings
    pytest for `uv run pytest`, and `--no-dev`, as the images sync, leaves it out."""

    def exported(*flags: str) -> str:
        return subprocess.run(
            ["uv", "export", "--frozen", "--no-hashes", "--no-emit-project", *flags],
            cwd=WORKSPACE,
            capture_output=True,
            text=True,
            check=True,
        ).stdout

    assert "pytest-asyncio==" in exported()
    assert "pytest" not in exported("--no-dev")
