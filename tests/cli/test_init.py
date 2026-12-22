"""Plan row 2: `reflowfy init`, and the project it makes working as written."""

import json
import sys

if sys.version_info >= (3, 11):
    import tomllib
else:  # 3.10: tomli is installed there (black, build and pytest need it)
    import tomli as tomllib


def test_creates_the_project(project):
    p = project.path
    for rel in [
        "src/pipelines/my_pipeline.py",
        "src/sources/example_source.py",
        "src/destinations/example_destination.py",
        "src/transformations/example_transform.py",
        "src/queries/example_query.sql",
        "src/queries/example_query.json",
        "tests/conftest.py",
        "tests/test_my_pipeline.py",
        "Dockerfile.api",
        "Dockerfile.worker",
        "Dockerfile.reflow-manager",
        "docker-compose.yml",
        "otel-collector.yaml",
        ".env",
        ".dockerignore",
        ".gitignore",
    ]:
        assert (p / rel).is_file(), rel
    deps = tomllib.loads((p / "pyproject.toml").read_text())["project"]["dependencies"]
    assert any(d.startswith("reflowfy") for d in deps)
    # What `uv run pytest` needs is there from the start.
    groups = tomllib.loads((p / "pyproject.toml").read_text())["dependency-groups"]
    assert groups["dev"] == ["reflowfy[test]"]
    # --no-lock: no uv.lock and no attempt to make one.
    assert not (p / "uv.lock").exists()


def test_starter_tests_pass(project):
    result = project.pytest()
    assert result.code == 0, str(result)
    assert "passed" in result.out and "failed" not in result.out


def test_starter_pipeline_runs_by_name_as_next_steps_say(project):
    result = project.cli("test", "my_pipeline", "--no-input")
    assert result.code == 0, str(result)
    assert "Test complete" in result.out


def test_the_preview_adds_the_jobs_up_and_repeats_no_execution_id(project):
    starter = project.path / "src/pipelines/my_pipeline.py"
    text = starter.read_text().replace("return record if", "log.info('seen'); return record if")
    starter.write_text(
        text.replace(
            "SAMPLE_DATA =",
            "from reflowfy import get_logger\n\nlog = get_logger(__name__)\nSAMPLE_DATA =",
            1,
        )
    )
    short = project.cli("test", "my_pipeline", "--no-input", "--dry-run")
    assert short.code == 0, str(short)
    assert "Fetched 100 records in 10 jobs" in short.out
    assert short.out.count("✓ my_pipeline_filter_active_users  100 → ") == 1, str(short)
    assert short.out.count("✓ my_pipeline_uppercase_names") == 1
    logged = [line for line in short.out.splitlines() if " - INFO - " in line]
    assert logged and not any(
        "execution" in line or "pipeline_name=" in line for line in logged
    ), logged

    each = project.cli("test", "my_pipeline", "--no-input", "--dry-run", "-v")
    assert each.out.count("✓ my_pipeline_filter_active_users  10 → ") == 10, str(each)
    assert "Job 10/10" in each.out


def test_starter_pipeline_runs_by_path(project):
    result = project.cli("test", "src/pipelines/my_pipeline.py", "--no-input")
    assert result.code == 0, str(result)
    assert "Test complete" in result.out


def test_text_logs_even_though_the_env_file_says_json(project):
    """.env is written for the services (LOG_JSON=true); the CLI reads it, but a
    preview in the terminal stays text unless the shell asks for JSON."""
    assert "LOG_JSON=true" in (project.path / ".env").read_text()
    result = project.cli("test", "my_pipeline", "--no-input", "-v")
    assert result.code == 0, str(result)
    assert not any(line.lstrip().startswith('{"@timestamp"') for line in result.text.splitlines())

    shell = project.cli("test", "my_pipeline", "--no-input", "-v", env={"LOG_JSON": "true"})
    assert any(line.startswith('{"@timestamp"') for line in shell.text.splitlines()), str(shell)


def test_name_option_names_the_pipeline_and_its_tests(cli_anywhere, tmp_path):
    result = cli_anywhere("init", "named", "--name", "orders_sync", "--no-lock")
    assert result.code == 0, str(result)
    proj = tmp_path / "named"
    assert 'name = "orders_sync"' in (proj / "src/pipelines/orders_sync.py").read_text()
    assert (proj / "tests/test_orders_sync.py").is_file()

    run = cli_anywhere("test", "orders_sync", "--no-input", "--dry-run", cwd=proj)
    assert run.code == 0, str(run)


def test_invalid_name_is_refused(cli_anywhere, tmp_path):
    result = cli_anywhere("init", "bad", "--name", "orders-sync", "--no-lock")
    assert result.code == 2, str(result)
    assert "not a valid pipeline name" in result.text
    assert not (tmp_path / "bad").exists()


def test_running_it_again_keeps_the_users_files(project):
    pipeline = project.path / "src/pipelines/my_pipeline.py"
    query = project.path / "src/queries/example_query.json"
    env = project.path / ".env"
    pipeline.write_text(pipeline.read_text() + "\n# my edit\n")
    query.write_text(json.dumps({"mine": True}))
    env_before = env.read_text()

    result = project.cli("init", ".", "--no-lock")
    assert result.code == 0, str(result)
    assert "Kept existing pipeline" in result.out
    assert pipeline.read_text().endswith("# my edit\n")
    assert json.loads(query.read_text()) == {"mine": True}
    assert env.read_text() == env_before
    assert project.cli("test", "my_pipeline", "--no-input", "--dry-run").code == 0


def test_panel_names_no_removed_decorators(cli_anywhere):
    result = cli_anywhere("init", "p", "--no-lock")
    assert result.code == 0
    assert "@source" not in result.out and "@destination decorator" not in result.out


def test_a_second_sample_in_one_project_loads(project):
    """Its steps had the first sample's names, so the second file did not import."""
    assert project.cli("init", ".", "--name", "second", "--no-lock").code == 0
    valid = project.cli("validate")
    assert valid.code == 0, str(valid)
    assert "my_pipeline" in valid.out and "second" in valid.out
    assert project.pytest("tests").code == 0
