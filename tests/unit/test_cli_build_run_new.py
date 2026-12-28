"""`reflowfy build | run | new | init | check | version` and cli/utils.

docker, docker compose and kubectl are never run: the Docker client and
subprocess.run are replaced and the argv they would have received is asserted.
"""

import importlib.util
import os
import stat
import subprocess
import sys
import warnings
from pathlib import Path
from typing import Any, Dict, Iterator, List
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

import reflowfy
from reflowfy import pipeline_registry
from reflowfy.cli import utils
from python_on_whales.exceptions import DockerException

from reflowfy.cli.commands import build as build_mod
from reflowfy.cli.commands import check as check_mod
from reflowfy.cli.commands import run as run_mod
from reflowfy.cli.main import app
from reflowfy.cli.utils import console

runner = CliRunner()


@pytest.fixture(autouse=True)
def _cwd(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    # build / run --build require a locked uv project (see TestUvProjectCheck).
    (tmp_path / "pyproject.toml").write_text("[project]\nname = 'p'\n")
    (tmp_path / "uv.lock").write_text("version = 1\n")
    monkeypatch.setattr(console, "_width", 300)
    for name in ("REGISTRY", "PROJECT", "REFLOWFY_BASE_IMAGE", "IMAGE_TAG"):
        monkeypatch.delenv(name, raising=False)
    # The base image counts as loaded unless a test says otherwise (no real docker).
    monkeypatch.setattr(
        utils, "_run_quietly", lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0)
    )


def cli(*args: str, **kwargs: Any) -> Any:
    return runner.invoke(app, list(args), **kwargs)


# ---------------------------------------------------------------------------
# build
# ---------------------------------------------------------------------------


@pytest.fixture
def docker(monkeypatch, tmp_path) -> MagicMock:
    client = MagicMock()
    monkeypatch.setattr(build_mod, "docker", client)
    monkeypatch.setattr(
        build_mod, "dockerfile_path", lambda service: Path(f"/dockerfiles/Dockerfile.{service}")
    )
    return client


IMAGES = ["reflowfy-api", "reflowfy-reflow-manager", "reflowfy-worker"]
DOCKERFILES = ["Dockerfile.api", "Dockerfile.reflow-manager", "Dockerfile.worker"]


class TestBuild:
    def test_registry_required(self, docker):
        result = cli("build")
        assert result.exit_code == 1
        assert "Registry is required" in result.output
        assert "No .env file found" in result.output
        docker.build.assert_not_called()

    def test_builds_and_pushes_every_image_with_version_tags(self, docker, tmp_path):
        (tmp_path / "src" / "pipelines").mkdir(parents=True)
        result = cli("build", "--registry", "reg.local")
        assert result.exit_code == 0, result.output
        assert "No 'src/pipelines/' folder" not in result.output

        version = reflowfy.__version__
        assert docker.build.call_count == 3
        for call, image, dockerfile in zip(docker.build.call_args_list, IMAGES, DOCKERFILES):
            assert call.args == (".",)
            assert call.kwargs == {
                "file": f"/dockerfiles/{dockerfile}",
                "tags": [
                    f"reg.local/reflowfy/{image}:latest",
                    f"reg.local/reflowfy/{image}:{version}",
                ],
                "cache": True,
                "load": True,
                "build_args": {"REFLOWFY_BASE_IMAGE": "reflowfy-base:latest"},
            }
        pushed = [c.args[0] for c in docker.push.call_args_list]
        assert pushed == [
            f"reg.local/reflowfy/{image}:{tag}" for image in IMAGES for tag in ("latest", version)
        ]
        assert "Build & Push Complete" in result.output

    def test_custom_tag_project_no_cache_no_push_and_base_image(self, docker, monkeypatch):
        monkeypatch.setenv("REFLOWFY_BASE_IMAGE", "base:local")
        result = cli(
            "build", "--registry", "reg", "--project", "p", "-t", "v1", "--no-cache", "--no-push"
        )
        assert result.exit_code == 0, result.output
        first = docker.build.call_args_list[0].kwargs
        assert first["tags"] == ["reg/p/reflowfy-api:v1"]
        assert first["cache"] is False
        assert first["build_args"] == {"REFLOWFY_BASE_IMAGE": "base:local"}
        docker.push.assert_not_called()
        assert "(no-cache)" in result.output

    def test_registry_and_project_from_env(self, docker, monkeypatch):
        monkeypatch.setenv("REGISTRY", "env.reg")
        monkeypatch.setenv("PROJECT", "envp")
        result = cli("build", "--no-push")
        assert result.exit_code == 0, result.output
        assert (
            docker.build.call_args_list[0].kwargs["tags"][0] == "env.reg/envp/reflowfy-api:latest"
        )

    def test_warns_without_src_pipelines(self, docker):
        result = cli("build", "--registry", "reg", "--no-push")
        assert result.exit_code == 0, result.output
        assert "No 'src/pipelines/' folder found" in result.output

    def test_build_failure_exits_and_stops(self, docker):
        docker.build.side_effect = RuntimeError("daemon not running")
        result = cli("build", "--registry", "reg")
        assert result.exit_code == 1
        assert "Failed to build/push reflowfy-api: daemon not running" in result.output
        assert docker.build.call_count == 1
        docker.push.assert_not_called()

    def test_push_failure_exits(self, docker):
        docker.push.side_effect = RuntimeError("unauthorized")
        result = cli("build", "--registry", "reg")
        assert result.exit_code == 1
        assert "unauthorized" in result.output

    def test_image_tag_from_the_environment_is_the_tag_deploy_asks_for(self, docker, monkeypatch):
        monkeypatch.setenv("IMAGE_TAG", "r4env")
        result = cli("build", "--registry", "reg", "--no-push")
        assert result.exit_code == 0, result.output
        assert docker.build.call_args_list[0].kwargs["tags"] == ["reg/reflowfy/reflowfy-api:r4env"]

    def test_a_blank_image_tag_keeps_the_version_tags(self, docker, monkeypatch):
        monkeypatch.setenv("IMAGE_TAG", "")
        result = cli("build", "--registry", "reg", "--no-push")
        assert result.exit_code == 0, result.output
        assert len(docker.build.call_args_list[0].kwargs["tags"]) == 2

    def test_no_push_does_not_claim_a_push(self, docker):
        result = cli("build", "--registry", "reg", "--no-push")
        assert "Build Complete (not pushed)" in result.output
        assert "Push Complete" not in result.output

    def test_a_docker_failure_names_the_exit_code_not_a_missing_stack_trace(self, docker):
        docker.push.side_effect = DockerException(["docker", "push", "x"], 1)
        result = cli("build", "--registry", "reg")
        assert result.exit_code == 1
        assert "docker exited with code 1; its error is in the output above" in result.output
        assert "registry reachable" in result.output
        assert "stacktrace" not in result.output

    def test_a_docker_build_failure_without_push_says_build(self, docker):
        docker.build.side_effect = DockerException(["docker", "build", "."], 2)
        result = cli("build", "--registry", "reg", "--no-push")
        assert result.exit_code == 1
        assert "Failed to build reflowfy-api: docker exited with code 2" in result.output
        assert "registry reachable" not in result.output


# ---------------------------------------------------------------------------
# run / check
# ---------------------------------------------------------------------------


@pytest.fixture
def commands(monkeypatch) -> List[Dict[str, Any]]:
    recorded: List[Dict[str, Any]] = []

    def fake_run(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
        recorded.append({"cmd": list(cmd), **kwargs})
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(run_mod.subprocess, "run", fake_run)
    return recorded


PORTS = [
    ["docker", "compose", "port", "api", "8000"],
    ["docker", "compose", "port", "reflow-manager", "8001"],
]


class TestRun:
    def test_detached_says_where_the_stack_is(self, monkeypatch):
        """The published ports are Compose's: the project may have changed them."""

        def fake(cmd: List[str], **kwargs: Any) -> Any:
            published = {"api": "0.0.0.0:9000\n[::]:9000\n", "reflow-manager": "[::]:9001\n"}
            return subprocess.CompletedProcess(cmd, 0, stdout=published.get(cmd[3]))

        monkeypatch.setattr(run_mod.subprocess, "run", fake)
        result = cli("run", "-d")
        assert result.exit_code == 0, result.output
        assert "API:      http://localhost:9000\n" in result.output
        assert "Swagger:  http://localhost:9000/docs" in result.output
        assert "Manager:  http://localhost:9001" in result.output

    def test_a_port_published_on_one_address_is_shown_with_it(self, monkeypatch):
        monkeypatch.setattr(
            run_mod.subprocess,
            "run",
            lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="10.0.0.5:8000\n"),
        )
        assert "API:      http://10.0.0.5:8000\n" in cli("run", "-d").output

    @pytest.mark.parametrize("code, out", [(1, ""), (0, ":0\n")])
    def test_a_service_that_is_not_there_has_no_address(self, monkeypatch, code, out):
        monkeypatch.setattr(
            run_mod.subprocess,
            "run",
            lambda cmd, **kw: subprocess.CompletedProcess(cmd, code * ("port" in cmd), stdout=out),
        )
        result = cli("run", "-d")
        assert result.exit_code == 0, result.output
        assert "localhost" not in result.output

    def test_up_in_foreground(self, commands):
        result = cli("run")
        assert result.exit_code == 0, result.output
        assert [c["cmd"] for c in commands] == [["docker", "compose", "up"]]

    def test_detach(self, commands):
        result = cli("run", "-d")
        assert result.exit_code == 0, result.output
        assert [c["cmd"] for c in commands] == [["docker", "compose", "up", "-d"], *PORTS]

    def test_build_first_then_up(self, commands):
        result = cli("run", "--build", "--detach")
        assert result.exit_code == 0, result.output
        assert [c["cmd"] for c in commands] == [
            ["docker", "compose", "build"],  # with Docker's cache
            ["docker", "compose", "up", "-d"],
            *PORTS,
        ]
        assert commands[0]["check"] is True
        assert "Build complete" in result.output

    def test_build_failure_does_not_start_the_stack(self, monkeypatch):
        seen: List[List[str]] = []

        def fail(cmd: List[str], **kwargs: Any) -> None:
            seen.append(cmd)
            raise subprocess.CalledProcessError(1, cmd)

        monkeypatch.setattr(run_mod.subprocess, "run", fail)
        result = cli("run", "-b")
        assert result.exit_code == 1
        assert "Build failed" in result.output
        assert seen == [["docker", "compose", "build"]]

    def test_a_failed_up_exits_non_zero(self, monkeypatch):
        """It used to exit 0 whatever docker compose up returned."""
        monkeypatch.setattr(
            run_mod.subprocess, "run", lambda cmd, **kw: subprocess.CompletedProcess(cmd, 17)
        )
        result = cli("run")
        assert result.exit_code == 17
        assert "docker compose up failed (exit 17)" in result.output

    def test_ctrl_c_stops_cleanly(self, monkeypatch):
        def interrupted(cmd: List[str], **kwargs: Any) -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(run_mod.subprocess, "run", interrupted)
        result = cli("run")
        assert result.exit_code == 0, result.output
        assert "Stopping" in result.output


class TestCheck:
    def test_lists_reflowfy_pods(self, monkeypatch):
        seen: List[List[str]] = []

        def run(cmd: List[str], **kw: Any) -> MagicMock:
            seen.append(cmd)
            return MagicMock(returncode=0)

        monkeypatch.setattr(check_mod.subprocess, "run", run)
        result = cli("check")
        assert result.exit_code == 0, result.output
        assert seen == [["kubectl", "get", "pods", "-l", "app.kubernetes.io/instance=reflowfy"]]


class TestVersion:
    @pytest.mark.parametrize("args", [["version"], ["--version"], ["-v"]])
    def test_version(self, args):
        result = cli(*args)
        assert result.exit_code == 0
        assert result.output.strip() == f"reflowfy {reflowfy.__version__}"


# ---------------------------------------------------------------------------
# new
# ---------------------------------------------------------------------------


@pytest.fixture
def isolated_registry() -> Iterator[None]:
    saved = dict(pipeline_registry._pipelines)
    pipeline_registry._pipelines.clear()
    try:
        yield
    finally:
        pipeline_registry._pipelines.clear()
        pipeline_registry._pipelines.update(saved)


def _import(path: Path, module_name: str) -> List[warnings.WarningMessage]:
    spec = importlib.util.spec_from_file_location(module_name, str(path))
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        spec.loader.exec_module(module)
    return list(caught)


class TestNew:
    @pytest.fixture(autouse=True)
    def _project(self, tmp_path) -> None:
        (tmp_path / "src" / "pipelines").mkdir(parents=True)

    def test_a_new_pipeline_goes_where_the_services_look(self, tmp_path, monkeypatch):
        monkeypatch.setenv("PIPELINE_MODULE", "etl.flows")
        (tmp_path / "src" / "etl" / "flows").mkdir(parents=True)

        assert cli("new", "pipeline", "orders").exit_code == 0
        assert cli("new", "source", "orders").exit_code == 0

        assert (tmp_path / "src" / "etl" / "flows" / "orders.py").is_file()
        assert (tmp_path / "src" / "sources" / "orders.py").is_file()

    def test_a_blank_pipeline_module_is_none(self, tmp_path, monkeypatch):
        monkeypatch.setenv("PIPELINE_MODULE", "")
        assert cli("new", "pipeline", "orders").exit_code == 0
        assert (tmp_path / "src" / "pipelines" / "orders.py").is_file()
        assert "PIPELINE_MODULE" not in (tmp_path / "tests" / "test_orders.py").read_text()

    @pytest.mark.parametrize("module", ["etl.flows", None])
    def test_the_starter_test_finds_the_pipeline(self, tmp_path, monkeypatch, module):
        """pytest does not read .env: with PIPELINE_MODULE there, it looked in `pipelines`."""
        folder = tmp_path.joinpath("src", *(module or "pipelines").split("."))
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "__init__.py").touch()  # as `init` makes it
        monkeypatch.delenv("PIPELINE_MODULE", raising=False)
        with monkeypatch.context() as read_from_env:
            if module:
                read_from_env.setenv("PIPELINE_MODULE", module)
            assert cli("new", "pipeline", "orders").exit_code == 0
        assert (folder / "orders.py").is_file()

        # The project before this repository, which has a pipelines/ too.
        path = os.pathsep.join([str(tmp_path / "src"), str(utils.get_package_path().parent)])
        done = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests"],
            cwd=tmp_path,
            env={**os.environ, "PYTHONPATH": path},
            capture_output=True,
            text=True,
        )

        assert "1 xfailed" in done.stdout, done.stdout + done.stderr

    @pytest.mark.parametrize("command", [["new", "pipeline", "orders"], ["init", "--no-lock"]])
    def test_files_are_utf_8_whatever_the_locale(self, tmp_path, command):
        """As on Windows, whose own encoding is not UTF-8: there the text was written in it."""
        env = {**os.environ, "LC_ALL": "C", "PYTHONUTF8": "0", "PYTHONCOERCECLOCALE": "0"}
        env["PYTHONIOENCODING"] = "utf-8"  # what the terminal shows is not the question
        done = subprocess.run(
            [sys.executable, "-m", "reflowfy.cli.main", *command],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )

        assert done.returncode == 0 and "Could not" not in done.stdout, done.stdout + done.stderr
        texts = [p.read_text(encoding="utf-8") for p in tmp_path.rglob("*") if p.is_file()]
        assert any("—" in text for text in texts)

    def test_new_pipeline_writes_a_typed_registering_pipeline(self, tmp_path, isolated_registry):
        result = cli("new", "pipeline", "order_sync")
        assert result.exit_code == 0, result.output
        path = tmp_path / "src" / "pipelines" / "order_sync.py"
        assert "Created pipeline" in result.output
        text = path.read_text()
        assert "class OrderSyncPipelineParams(RuntimeParams, total=False):" in text
        assert "class OrderSyncPipeline(AbstractPipeline[OrderSyncPipelineParams]):" in text

        caught = _import(path, "generated_order_sync")
        assert not [w for w in caught if issubclass(w.category, DeprecationWarning)]
        pipeline = pipeline_registry.get("order_sync")
        assert pipeline is not None
        assert pipeline._params_type is not None
        assert pipeline._params_type.__name__ == "OrderSyncPipelineParams"
        assert pipeline.rate_limit == 3000
        assert (
            "Next: implement define_source and define_destination: they raise "
            "'is not implemented' until you do, so reflowfy test fails."
            in " ".join(result.output.split())  # Rich wraps at the terminal's width
        )
        # The stub hooks fail loudly rather than silently doing nothing.
        with pytest.raises(reflowfy.PipelineError, match="define_source is not implemented"):
            pipeline.define_source({})
        assert list(pipeline.define_transformations([], {})) == []

        # A starter test is written beside it, and left alone on a second run.
        test_file = tmp_path / "tests" / "test_order_sync.py"
        assert "Created test" in result.output
        text = test_file.read_text()
        assert 'run_pipeline("order_sync", records=[{"id": 1, "name": "example"}])' in text
        # xfail only on the stub's own error: a bug in a step still fails the suite.
        assert "@pytest.mark.xfail" not in text
        assert 'if result.error is not None and "is not implemented" in str(result.error):' in text
        compile(text, "test_order_sync.py", "exec")
        test_file.write_text("# mine\n")
        (tmp_path / "src" / "pipelines" / "order_sync.py").unlink()
        assert cli("new", "pipeline", "order_sync").exit_code == 0
        assert test_file.read_text() == "# mine\n"

    def test_new_push_pipeline_writes_a_registering_push_pipeline(
        self, tmp_path, isolated_registry
    ):
        result = cli("new", "pipeline", "order_push", "--push")
        assert result.exit_code == 0, result.output
        path = tmp_path / "src" / "pipelines" / "order_push.py"
        text = path.read_text()
        assert "class OrderPushPipeline(PushPipeline[OrderPushPipelineParams]):" in text
        assert "records_per_job = 100" in text
        assert "Next: implement define_destination: they raise" in result.output
        assert "define_source and" not in result.output

        _import(path, "generated_order_push")
        pipeline = pipeline_registry.get("order_push")
        assert isinstance(pipeline, reflowfy.PushPipeline)
        assert not pipeline.fetches_by_key()  # define_source is only a comment
        with pytest.raises(reflowfy.PipelineError, match="define_destination is not implemented"):
            pipeline.define_destination([], {})

        test_text = (tmp_path / "tests" / "test_order_push.py").read_text()
        assert "`records` is the pushed input" in test_text
        assert 'assert result.sent == [{"id": 1, "name": "example"}]' in test_text
        compile(test_text, "test_order_push.py", "exec")

    @pytest.mark.parametrize("extra", [[], ["--push"]])
    def test_new_pipeline_imports_only_from_the_top_level(self, tmp_path, extra):
        # An agent copies the scaffold's imports; deep ones taught it the wrong paths.
        assert cli("new", "pipeline", "flat_imports", *extra).exit_code == 0
        text = (tmp_path / "src" / "pipelines" / "flat_imports.py").read_text()
        assert "from reflowfy." not in text
        assert "from reflowfy import BaseDestination" in text
        # The reserved keys are optional: the push comment reads one with .get().
        assert 'runtime_params["pushed_records"]' not in text

    def test_pipeline_suffix_is_not_doubled(self, tmp_path):
        assert cli("new", "pipeline", "users_pipeline").exit_code == 0
        text = (tmp_path / "src" / "pipelines" / "users_pipeline.py").read_text()
        assert "class UsersPipeline(AbstractPipeline[UsersPipelineParams])" in text

    @pytest.mark.parametrize(
        "kind, folder, marker",
        [
            ("pipeline", "pipelines", "Created pipeline"),
            ("source", "sources", "Created source"),
            ("destination", "destinations", "Created destination"),
            ("transformation", "transformations", "Created transformation"),
        ],
    )
    def test_refuses_to_overwrite(self, tmp_path, kind, folder, marker):
        first = cli("new", kind, "thing")
        assert first.exit_code == 0, first.output
        assert marker in first.output
        target = tmp_path / "src" / folder / "thing.py"
        target.write_text("# my edits\n")

        second = cli("new", kind, "thing")

        assert second.exit_code == 1
        assert "File already exists" in second.output
        assert target.read_text() == "# my edits\n"

    @pytest.mark.parametrize("kind", ["pipeline", "source", "destination", "transformation"])
    @pytest.mark.parametrize("name", ["Bad-Name", "123x", "class", "with space", ""])
    def test_invalid_names_are_refused(self, tmp_path, kind, name):
        result = cli("new", kind, name)
        assert result.exit_code == 2
        assert f"not a valid {kind} name" in result.output
        assert not list(tmp_path.rglob("*.py"))

    @pytest.mark.parametrize(
        "kind, folder, expected",
        [
            ("source", "sources", "\n\ndef orders_db(**overrides: Any) -> BaseSource:"),
            (
                "destination",
                "destinations",
                "\n\ndef orders_db(**overrides: Any) -> BaseDestination:",
            ),
            (
                "transformation",
                "transformations",
                "@transformation\ndef orders_db(records: Records",
            ),
        ],
    )
    def test_component_files_are_valid_python(self, tmp_path, kind, folder, expected):
        assert cli("new", kind, "orders_db").exit_code == 0
        text = (tmp_path / "src" / folder / "orders_db.py").read_text()
        assert expected in text
        compile(text, f"{folder}/orders_db.py", "exec")


# ---------------------------------------------------------------------------
# init
# ---------------------------------------------------------------------------


class TestInit:
    def test_scaffolds_a_project(self, tmp_path):
        result = cli("init", "proj", "--name", "first")
        assert result.exit_code == 0, result.output
        root = tmp_path / "proj"
        for folder in ("pipelines", "sources", "destinations", "transformations", "queries"):
            assert (root / "src" / folder / "__init__.py").exists()
        assert (root / "src" / "pipelines" / "first.py").exists()
        assert (root / "src" / "sources" / "example_source.py").exists()
        assert (root / "src" / "destinations" / "example_destination.py").exists()
        assert (root / "src" / "transformations" / "example_transform.py").exists()
        assert (root / "src" / "queries" / "example_query.sql").exists()
        assert (root / "Dockerfile.worker").exists()
        assert (root / "docker-compose.yml").exists()
        env = root / ".env"
        assert stat.S_IMODE(env.stat().st_mode) == 0o600
        password_line = next(
            line for line in env.read_text().splitlines() if line.startswith("POSTGRES_PASSWORD=")
        )
        assert len(password_line.split("=", 1)[1]) >= 20
        # The sample is run first; .env's cluster settings wait for a deploy.
        steps = result.output.partition("Next steps:")[2]
        assert "1. cd proj" in steps and "2. reflowfy test first --dry-run" in steps
        assert steps.index("uv run pytest") < steps.index("Later:") < steps.index(".env")
        # Tests for the sample pipeline, and the place recorded fixtures go.
        assert (root / "tests" / "fixtures").is_dir()
        assert "sys.path.insert" in (root / "tests" / "conftest.py").read_text()
        test_text = (root / "tests" / "test_first.py").read_text()
        assert "from pipelines.first import filter_active_users" in test_text
        # The test tools are in the project already: nothing to add before `uv run pytest`.
        assert 'dev = [\n    "reflowfy[test]",\n]' in (root / "pyproject.toml").read_text()
        assert "uv add --dev" not in result.output + test_text

    def test_an_older_sample_gets_no_test_of_the_new_one(self, tmp_path):
        """Its test would import steps the older sample does not have."""
        pipelines = tmp_path / "old" / "src" / "pipelines"
        pipelines.mkdir(parents=True)
        (pipelines / "my_pipeline.py").write_text("class SimpleTestPipeline: ...\n")
        assert cli("init", "old").exit_code == 0
        assert not (tmp_path / "old" / "tests" / "test_my_pipeline.py").exists()

    def test_the_step_to_change_folder_is_quoted(self, tmp_path):
        assert '1. cd "my[proj] x"' in cli("init", "my[proj] x", "--no-lock").output

    def test_an_older_project_is_told_how_to_get_the_test_tools(self, tmp_path):
        (tmp_path / "old").mkdir()
        (tmp_path / "old" / "pyproject.toml").write_text('[project]\nname = "old"\n')
        result = cli("init", "old")
        assert result.exit_code == 0, result.output
        assert 'needs: uv add --dev "reflowfy[test]"' in " ".join(result.output.split())

    def test_rerun_keeps_existing_env_and_files(self, tmp_path):
        assert cli("init", "proj").exit_code == 0
        env = tmp_path / "proj" / ".env"
        env.write_text("MINE=1\n")
        compose = tmp_path / "proj" / "docker-compose.yml"
        compose.write_text("# customised\n")

        result = cli("init", "proj")

        assert result.exit_code == 0, result.output
        assert ".env already exists, skipping" in result.output
        assert env.read_text() == "MINE=1\n"
        assert compose.read_text() == "# customised\n"

    def test_name_names_the_pipeline(self, tmp_path):
        """--name is the registered name too, as the next steps' `reflowfy test <name>` says."""
        assert cli("init", "proj", "--name", "first").exit_code == 0
        text = (tmp_path / "proj" / "src" / "pipelines" / "first.py").read_text()
        assert 'name = "first"' in text and "simple_test_pipeline" not in text
        tests = (tmp_path / "proj" / "tests" / "test_first.py").read_text()
        assert "simple_test_pipeline" not in tests and '"first"' in tests

    def test_invalid_name_is_refused_before_anything_is_written(self, tmp_path):
        result = cli("init", "proj", "--name", "my-pipeline")
        assert result.exit_code == 2
        assert "'my-pipeline' is not a valid pipeline name" in result.output
        assert not (tmp_path / "proj").exists()

    def test_rerun_keeps_the_users_code(self, tmp_path):
        assert cli("init", "proj").exit_code == 0
        src = tmp_path / "proj" / "src"
        edited = [
            src / "pipelines" / "my_pipeline.py",
            src / "sources" / "example_source.py",
            src / "destinations" / "example_destination.py",
            src / "transformations" / "example_transform.py",
            src / "queries" / "example_query.sql",
        ]
        for path in edited:
            path.write_text("# mine\n")

        result = cli("init", "proj")

        assert result.exit_code == 0, result.output
        for label in ("pipeline", "source", "destination", "transformation", "query"):
            assert f"Kept existing {label}" in result.output
        assert all(path.read_text() == "# mine\n" for path in edited)

    def test_rerun_keeps_existing_tests(self, tmp_path):
        assert cli("init", "proj").exit_code == 0
        tests = tmp_path / "proj" / "tests"
        (tests / "conftest.py").write_text("# my conftest\n")
        (tests / "test_my_pipeline.py").write_text("# my test\n")

        result = cli("init", "proj")

        assert result.exit_code == 0 and "Created tests" not in result.output
        assert (tests / "conftest.py").read_text() == "# my conftest\n"
        assert (tests / "test_my_pipeline.py").read_text() == "# my test\n"

    FOLDERS = ("pipelines", "sources", "destinations", "transformations", "queries")

    def test_a_folder_already_there_says_exists(self, tmp_path):
        (tmp_path / "proj" / "src" / "pipelines").mkdir(parents=True)

        first = cli("init", "proj", "--agent", "none")

        assert first.exit_code == 0, first.output
        assert "✔ Exists src/pipelines/" in first.output
        assert "Created src/pipelines/" not in first.output
        for folder in self.FOLDERS[1:]:
            assert f"✅ Created src/{folder}/" in first.output

        again = cli("init", "proj", "--agent", "none")

        assert again.exit_code == 0, again.output
        for folder in self.FOLDERS:
            assert f"✔ Exists src/{folder}/" in again.output
            assert f"Created src/{folder}/" not in again.output

    def test_the_agents_note_without_agents(self, tmp_path, monkeypatch):
        monkeypatch.delenv("REFLOWFY_DOCS_URL", raising=False)
        result = cli("init", "proj", "--agent", "none")
        assert result.exit_code == 0, result.output
        assert "Coding agents: none set up (reflowfy skill install adds them)." in result.output
        assert "AGENTS.md and the reflowfy skill were written" not in result.output
        assert not (tmp_path / "proj" / "AGENTS.md").exists()

    def test_the_agents_note_without_a_docs_server(self, tmp_path, monkeypatch):
        monkeypatch.delenv("REFLOWFY_DOCS_URL", raising=False)
        result = cli("init", "proj", "--agent", "claude")
        assert result.exit_code == 0, result.output
        assert (
            "Coding agents: AGENTS.md and the reflowfy skill were written, but no docs"
            in result.output
        )
        assert "server is configured: reflowfy skill install --docs-url <address>." in result.output
        assert "over MCP from" not in result.output
        assert (tmp_path / "proj" / "AGENTS.md").exists()

    @pytest.mark.parametrize("given", ["http://docs.local:8080", "http://docs.local:8080/mcp"])
    def test_the_agents_note_names_the_docs_server(self, tmp_path, monkeypatch, given):
        monkeypatch.delenv("REFLOWFY_DOCS_URL", raising=False)
        result = cli("init", "proj", "--agent", "claude", "--docs-url", given)
        assert result.exit_code == 0, result.output
        assert "the docs over MCP from http://docs.local:8080/mcp." in result.output
        assert "no docs" not in result.output
        assert "/mcp/mcp" not in result.output


class TestReportInstall:
    def test_it_returns_what_it_did(self, tmp_path, monkeypatch):
        from reflowfy.agent import InstallResult
        from reflowfy.cli.commands.skill_cmd import report_install

        monkeypatch.delenv("REFLOWFY_DOCS_URL", raising=False)
        first = report_install(tmp_path, "claude", False, "http://docs.local:8080")

        assert isinstance(first, InstallResult)
        assert "AGENTS.md" in first.created and "CLAUDE.md" in first.created
        assert (first.docs_url, first.docs_mcp) == ("http://docs.local:8080", True)

        again = report_install(tmp_path, "claude", False)

        assert "AGENTS.md" in again.kept
        assert (again.docs_url, again.docs_mcp) == (None, False)


# ---------------------------------------------------------------------------
# cli/utils.py
# ---------------------------------------------------------------------------


class TestUtils:
    def test_package_path(self):
        assert utils.get_package_path() == Path(reflowfy.__file__).parent

    def test_helm_chart_prefers_local_helm_dir(self, tmp_path):
        chart = tmp_path / "helm" / "reflowfy"
        chart.mkdir(parents=True)
        (chart / "Chart.yaml").write_text("name: reflowfy\n")
        (tmp_path / "reflowfy" / "helm" / "reflowfy").mkdir(parents=True)
        (tmp_path / "reflowfy" / "helm" / "reflowfy" / "Chart.yaml").write_text("x")
        assert utils.get_helm_chart_path() == Path("./helm/reflowfy")

    def test_helm_chart_from_repo_root(self, tmp_path):
        (tmp_path / "helm" / "reflowfy").mkdir(parents=True)  # no Chart.yaml: skipped
        chart = tmp_path / "reflowfy" / "helm" / "reflowfy"
        chart.mkdir(parents=True)
        (chart / "Chart.yaml").write_text("x")
        assert utils.get_helm_chart_path() == Path("reflowfy/helm/reflowfy")

    def test_helm_chart_bundled(self):
        assert utils.get_helm_chart_path() == utils.get_package_path() / "helm" / "reflowfy"

    def test_helm_chart_missing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(utils, "get_package_path", lambda: tmp_path / "pkg")
        with pytest.raises(FileNotFoundError, match="Helm chart not found"):
            utils.get_helm_chart_path()

    @pytest.mark.parametrize("own", ["api", "reflow-manager", "worker"])
    def test_each_image_is_built_from_the_projects_dockerfile_or_the_packages(
        self, tmp_path, monkeypatch, own
    ):
        (tmp_path / f"Dockerfile.{own}").write_text("FROM x\n")
        client = MagicMock()
        monkeypatch.setattr(build_mod, "docker", client)

        assert cli("build", "--registry", "reg.local", "--no-push").exit_code == 0

        templates = utils.get_package_path() / "templates"
        files = [call.kwargs["file"] for call in client.build.call_args_list]
        assert files == [
            name if name == f"Dockerfile.{own}" else str(templates / name) for name in DOCKERFILES
        ]


class TestBaseImage:
    """`run --build` / `build` warn when the base image is not loaded: the build used to
    fail with BuildKit's "pull access denied" and nothing about docker load."""

    def test_the_environment_wins_then_dot_env_then_the_default(self, tmp_path, monkeypatch):
        assert utils.base_image(tmp_path) == "reflowfy-base:latest"
        (tmp_path / ".env").write_text("# c\nOTHER=1\nREFLOWFY_BASE_IMAGE='base:env-file'\n")
        assert utils.base_image(tmp_path) == "base:env-file"
        monkeypatch.setenv("REFLOWFY_BASE_IMAGE", "base:shell")
        assert utils.base_image(tmp_path) == "base:shell"

    @pytest.mark.parametrize(
        "line,image",
        [
            ("REFLOWFY_BASE_IMAGE=base:scaffold  # Base image for the services", "base:scaffold"),
            ('REFLOWFY_BASE_IMAGE="base:quoted#1"  # comment', "base:quoted#1"),
            ("REFLOWFY_BASE_IMAGE=base:tag#not-a-comment", "base:tag#not-a-comment"),
        ],
    )
    def test_a_dot_env_comment_is_not_part_of_the_image(self, tmp_path, monkeypatch, line, image):
        # The scaffolded line carries a comment; with the variable set but blank in the
        # shell, the whole line after "=" was taken as the image name.
        monkeypatch.setenv("REFLOWFY_BASE_IMAGE", "")
        (tmp_path / ".env").write_text(line + "\n")
        assert utils.base_image(tmp_path) == image

    def test_an_empty_value_in_dot_env_means_the_default(self, tmp_path):
        (tmp_path / ".env").write_text("REFLOWFY_BASE_IMAGE=\n")
        assert utils.base_image(tmp_path) == "reflowfy-base:latest"

    def test_run_build_warns_when_the_image_is_not_loaded(self, commands, monkeypatch):
        asked: List[List[str]] = []

        def missing(cmd: List[str], **kwargs: Any) -> subprocess.CompletedProcess:
            asked.append(cmd)
            return subprocess.CompletedProcess(cmd, 1)

        monkeypatch.setattr(utils, "_run_quietly", missing)
        result = cli("run", "--build", "-d")

        assert result.exit_code == 0, result.output
        assert asked == [["docker", "image", "inspect", "reflowfy-base:latest"]]
        assert "Base image reflowfy-base:latest is not loaded" in result.output
        assert "docker load" in result.output

    def test_a_loaded_image_says_nothing(self, commands):
        result = cli("run", "--build", "-d")
        assert "is not loaded" not in result.output

    def test_docker_that_cannot_run_is_left_to_the_build(self, commands, monkeypatch):
        def cannot(cmd: List[str], **kwargs: Any) -> None:
            raise FileNotFoundError("docker")

        monkeypatch.setattr(utils, "_run_quietly", cannot)
        result = cli("run", "--build", "-d")
        assert result.exit_code == 0 and "is not loaded" not in result.output

    @pytest.mark.parametrize("args", [("build", "--registry", "reg"), ("run", "--build")])
    def test_docker_that_never_answers_ends_the_command(self, docker, commands, monkeypatch, args):
        # Both printed their first line and then waited for ever.
        def silent(cmd: List[str], *, timeout: float, **kwargs: Any) -> None:
            raise subprocess.TimeoutExpired(cmd, timeout)

        monkeypatch.setattr(utils, "_run_quietly", silent)
        result = cli(*args)

        assert result.exit_code == 1, result.output
        assert "Docker is not responding" in result.output and "Restart Docker" in result.output
        assert docker.build.call_count == 0 and commands == []

    def test_build_uses_the_image_from_dot_env(self, docker, tmp_path, monkeypatch):
        (tmp_path / ".env").write_text("REFLOWFY_BASE_IMAGE=base:from-env-file\n")
        monkeypatch.setattr(
            utils, "_run_quietly", lambda cmd, **kw: subprocess.CompletedProcess(cmd, 1)
        )
        result = cli("build", "--registry", "reg", "--project", "p", "--no-push")

        assert result.exit_code == 0, result.output
        assert "Base image base:from-env-file is not loaded" in result.output
        build_args = docker.build.call_args_list[0].kwargs["build_args"]
        assert build_args == {"REFLOWFY_BASE_IMAGE": "base:from-env-file"}
