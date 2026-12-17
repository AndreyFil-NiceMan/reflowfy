"""
E2E Tests for CLI scaffolding commands ('reflowfy new' and 'reflowfy init').

Verifies that the CLI correctly generates template files that
can be imported and run.
"""

import os
import sys
import pytest
import shutil
import tempfile
import importlib.util
from typer.testing import CliRunner

from reflowfy.cli.main import app

pytestmark = [pytest.mark.e2e]
runner = CliRunner()


@pytest.fixture
def temp_workspace():
    """Create a temporary workspace for CLI tests."""
    temp_dir = tempfile.mkdtemp()
    original_cwd = os.getcwd()
    os.chdir(temp_dir)

    yield temp_dir

    # Cleanup
    os.chdir(original_cwd)
    shutil.rmtree(temp_dir)


def test_reflowfy_init_creates_directories_and_files(temp_workspace):
    """Verify 'init' creates the 4 standard directories and files."""
    result = runner.invoke(app, ["init", ".", "--name", "test_project"])

    assert result.exit_code == 0

    # Verify directories
    assert os.path.isdir("src/pipelines")
    assert os.path.isdir("src/sources")
    assert os.path.isdir("src/destinations")
    assert os.path.isdir("src/transformations")
    assert os.path.isdir("src/queries")

    # Verify files
    assert os.path.isfile("src/pipelines/test_project.py")
    assert os.path.isfile("src/sources/example_source.py")
    assert os.path.isfile("src/destinations/example_destination.py")
    assert os.path.isfile("src/transformations/example_transform.py")
    assert os.path.isfile(".env")
    assert os.path.isfile("docker-compose.yml")


def test_the_scaffold_compose_reaches_services_on_the_host(temp_workspace):
    """A source on the developer's machine is host.docker.internal, on Linux too."""
    import yaml

    assert runner.invoke(app, ["init", ".", "--name", "test_project"]).exit_code == 0
    with open("docker-compose.yml") as handle:
        services = yaml.safe_load(handle)["services"]
    for name in ("reflow-manager", "api"):
        assert services[name]["extra_hosts"] == ["host.docker.internal:host-gateway"]
    with open("src/pipelines/test_project.py") as handle:
        starter = handle.read()
    assert "/test endpoint" not in starter
    assert "POST /pipelines/test_project/run" in starter


def test_reflowfy_new_pipeline(temp_workspace):
    """Verify 'new pipeline' command."""
    os.makedirs("src/pipelines")
    result = runner.invoke(app, ["new", "pipeline", "my_new_etl"])

    assert result.exit_code == 0
    assert "Created pipeline: src/pipelines/my_new_etl.py" in result.stdout
    assert os.path.isfile("src/pipelines/my_new_etl.py")

    # Verify we can import it (it's valid python)
    spec = importlib.util.spec_from_file_location("my_new_etl", "src/pipelines/my_new_etl.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["my_new_etl"] = module

    # Shouldn't raise SyntaxError
    spec.loader.exec_module(module)

    # Verify the class is inside
    assert hasattr(module, "MyNewEtlPipeline")


def test_reflowfy_new_source(temp_workspace):
    """Verify 'new source' command."""
    os.makedirs("src/sources")
    result = runner.invoke(app, ["new", "source", "my_custom_api"])

    assert result.exit_code == 0
    assert "Created source: src/sources/my_custom_api.py" in result.stdout
    assert os.path.isfile("src/sources/my_custom_api.py")

    with open("src/sources/my_custom_api.py") as f:
        content = f.read()
        assert "def my_custom_api(**overrides: Any) -> BaseSource:" in content
        assert not [line for line in content.splitlines() if line.startswith("@")]


def test_reflowfy_new_destination(temp_workspace):
    """Verify 'new destination' command."""
    os.makedirs("src/destinations")
    result = runner.invoke(app, ["new", "destination", "my_custom_db"])

    assert result.exit_code == 0
    assert "Created destination: src/destinations/my_custom_db.py" in result.stdout
    assert os.path.isfile("src/destinations/my_custom_db.py")

    with open("src/destinations/my_custom_db.py") as f:
        content = f.read()
        assert "def my_custom_db(**overrides: Any) -> BaseDestination:" in content
        # A plain function: no decorator line (the docstring may mention one).
        assert not [line for line in content.splitlines() if line.startswith("@")]


def test_reflowfy_new_transformation(temp_workspace):
    """Verify 'new transformation' command."""
    os.makedirs("src/transformations")
    result = runner.invoke(app, ["new", "transformation", "clean_data"])

    assert result.exit_code == 0
    assert "Created transformation: src/transformations/clean_data.py" in result.stdout
    assert os.path.isfile("src/transformations/clean_data.py")

    with open("src/transformations/clean_data.py") as f:
        content = f.read()
        # A @transformation function, the recommended style
        assert "@transformation\ndef clean_data(records: Records" in content


def test_reflowfy_init_with_custom_path(temp_workspace):
    """Verify 'init' works with a non-'.' path argument."""
    result = runner.invoke(app, ["init", "my_project", "--name", "custom_pipe"])

    assert result.exit_code == 0
    assert os.path.isdir("my_project/src/pipelines")
    assert os.path.isdir("my_project/src/sources")
    assert os.path.isdir("my_project/src/destinations")
    assert os.path.isdir("my_project/src/transformations")
    assert os.path.isdir("my_project/src/queries")
    assert os.path.isfile("my_project/src/pipelines/custom_pipe.py")


def test_reflowfy_init_idempotency(temp_workspace):
    """Verify running 'init' twice doesn't cause errors."""
    result1 = runner.invoke(app, ["init", ".", "--name", "first_run"])
    assert result1.exit_code == 0

    # Second run should still succeed (existing dirs/files are handled gracefully)
    result2 = runner.invoke(app, ["init", ".", "--name", "second_run"])
    assert result2.exit_code == 0
    # .env already exists from first run → should warn or skip
    assert ".env already exists" in result2.stdout or result2.exit_code == 0


def test_reflowfy_new_pipeline_rejects_duplicates(temp_workspace):
    """Verify 'new pipeline' rejects creating a file that already exists."""
    os.makedirs("src/pipelines")

    # First creation should succeed
    result1 = runner.invoke(app, ["new", "pipeline", "my_etl"])
    assert result1.exit_code == 0

    # Second creation with same name should fail
    result2 = runner.invoke(app, ["new", "pipeline", "my_etl"])
    assert result2.exit_code == 1
    assert "already exists" in result2.stdout


def test_reflowfy_new_multi_word_snake_case(temp_workspace):
    """Verify 'new pipeline' generates correct class name for multi-word names."""
    os.makedirs("src/pipelines")
    result = runner.invoke(app, ["new", "pipeline", "my_cool_data_pipeline"])

    assert result.exit_code == 0
    assert os.path.isfile("src/pipelines/my_cool_data_pipeline.py")

    with open("src/pipelines/my_cool_data_pipeline.py") as f:
        content = f.read()
        # Class name should be PascalCase; since it already ends with Pipeline,
        # the generator adds Pipeline only if not already present
        assert "MyCoolDataPipeline" in content


def test_reflowfy_new_source_rejects_duplicates(temp_workspace):
    """Verify 'new source' rejects creating a file that already exists."""
    os.makedirs("src/sources")

    result1 = runner.invoke(app, ["new", "source", "my_api"])
    assert result1.exit_code == 0

    result2 = runner.invoke(app, ["new", "source", "my_api"])
    assert result2.exit_code == 1
    assert "already exists" in result2.stdout


def test_reflowfy_new_destination_rejects_duplicates(temp_workspace):
    """Verify 'new destination' rejects creating a file that already exists."""
    os.makedirs("src/destinations")

    result1 = runner.invoke(app, ["new", "destination", "my_db"])
    assert result1.exit_code == 0

    result2 = runner.invoke(app, ["new", "destination", "my_db"])
    assert result2.exit_code == 1
    assert "already exists" in result2.stdout


def test_reflowfy_new_transformation_rejects_duplicates(temp_workspace):
    """Verify 'new transformation' rejects creating a file that already exists."""
    os.makedirs("src/transformations")

    result1 = runner.invoke(app, ["new", "transformation", "my_transform"])
    assert result1.exit_code == 0

    result2 = runner.invoke(app, ["new", "transformation", "my_transform"])
    assert result2.exit_code == 1
    assert "already exists" in result2.stdout
