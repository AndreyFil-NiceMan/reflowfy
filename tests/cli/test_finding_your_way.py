"""The CLI says where to go: in the wrong folder, with no name, with a mistyped one."""

import pytest


def flat(result) -> str:
    return " ".join(result.text.split())


@pytest.mark.parametrize("folder", ["..", "src/pipelines"])
def test_the_wrong_folder_is_said_and_nothing_is_written(project, folder):
    wrong = (project.path / folder).resolve()
    root = project.path.name if folder == ".." else str(project.path)
    before = sorted(project.path.rglob("*.py"))
    for args, code in (
        (["new", "pipeline", "orders"], 1),
        (["test", "my_pipeline", "--no-input"], 1),
        (["test"], 2),
        (["validate"], 1),
    ):
        result = project.cli(*args, cwd=wrong)
        assert result.code == code, str(result)
        assert "not the root of a Reflowfy project. Run: cd " in flat(result), str(result)
        assert root in result.text.replace("\n", ""), str(result)
    assert sorted(project.path.rglob("*.py")) == before
    assert not (wrong / "src").exists() and not (wrong / "tests").exists()


def test_a_folder_with_no_project_points_to_init(cli_anywhere):
    result = cli_anywhere("new", "pipeline", "orders")
    assert result.code == 1, str(result)
    assert "not a Reflowfy project. Make one with: reflowfy init" in flat(result)


def test_a_mistyped_name_and_no_name(project):
    typo = project.cli("test", "my_pipelin", "--no-input")
    assert typo.code == 1, str(typo)
    assert "did you mean 'my_pipeline'?" in flat(typo)

    listed = project.cli("test")
    assert listed.code == 2, str(listed)
    assert "Which pipeline? Run: reflowfy test <name>" in listed.out
    assert "\n  my_pipeline\n" in listed.out

    as_json = project.cli("test", "--json")
    assert as_json.code == 2 and as_json.out == "", str(as_json)
    assert "my_pipeline" in as_json.err


def test_a_broken_file_is_said_beside_the_names(project):
    project.write_pipeline("broken", "import not_a_module_xyz\n")
    result = project.cli("test")
    assert result.code == 1, str(result)
    assert "\n  my_pipeline\n" in result.out and "not_a_module_xyz" in flat(result)


def test_alone_it_shows_the_help(cli_anywhere):
    alone = cli_anywhere()
    assert "Missing command" not in alone.text, str(alone)
    names = ["init", "new", "test", "validate", "run", "build", "deploy", "check"]
    at = [alone.text.index(f"│ {name} ") for name in names]
    assert at == sorted(at), str(alone)


def test_the_next_steps_after_init_run_as_printed(cli_anywhere, tmp_path):
    made = cli_anywhere("init", "shop", "--no-lock", "--agent", "none")
    assert made.code == 0, str(made)
    assert "1. cd shop" in made.out
    assert "2. reflowfy test my_pipeline --dry-run" in made.out
    first = cli_anywhere("test", "my_pipeline", "--dry-run", "--no-input", cwd=tmp_path / "shop")
    assert first.code == 0, str(first)
    assert (
        "✓ my_pipeline_filter_active_users" in first.out
        and "✓ my_pipeline_uppercase_names" in first.out
    )

    here = cli_anywhere("init", ".", "--no-lock", "--agent", "none", cwd=tmp_path / "shop")
    assert "1. reflowfy test my_pipeline --dry-run" in here.out, str(here)


def test_new_in_a_project_without_src_writes_beside_its_pipelines(project):
    """A new src/pipelines there would hide the pipelines/ the services load."""
    for folder in ("pipelines", "sources", "destinations", "transformations", "queries"):
        (project.path / "src" / folder).rename(project.path / folder)
    (project.path / "src").rmdir()
    made = project.cli("new", "pipeline", "orders")
    assert made.code == 0, str(made)
    assert (project.path / "pipelines/orders.py").is_file()
    assert not (project.path / "src").exists()
    loaded = project.cli("validate")
    assert "✓ my_pipeline" in loaded.out and "✓ orders" in loaded.out, str(loaded)
