"""The first steps in a new project, on the machine that runs the stack: the wrong folder,
a mistyped or missing name, the help, and the sample as `init` says to run it."""

import pytest

from tests.cli import test_finding_your_way as cases


@pytest.mark.parametrize("folder", ["..", "src/pipelines"])
def test_the_wrong_folder_is_said_and_nothing_is_written(project, folder):
    cases.test_the_wrong_folder_is_said_and_nothing_is_written(project, folder)


def test_a_folder_with_no_project_points_to_init(cli_anywhere):
    cases.test_a_folder_with_no_project_points_to_init(cli_anywhere)


def test_a_mistyped_name_and_no_name(project):
    cases.test_a_mistyped_name_and_no_name(project)


def test_a_broken_file_is_said_beside_the_names(project):
    cases.test_a_broken_file_is_said_beside_the_names(project)
    assert "-v shows the traceback." in project.cli("test").text
    validated = project.cli("validate")
    assert validated.code == 1 and "LOG_LEVEL=DEBUG shows the tracebacks." in validated.text


def test_alone_it_shows_the_help(cli_anywhere):
    cases.test_alone_it_shows_the_help(cli_anywhere)


def test_the_next_steps_after_init_run_as_printed(cli_anywhere, tmp_path):
    cases.test_the_next_steps_after_init_run_as_printed(cli_anywhere, tmp_path)


def test_new_in_a_project_without_src_writes_beside_its_pipelines(project):
    cases.test_new_in_a_project_without_src_writes_beside_its_pipelines(project)


def test_the_sample_step_marks_records_with_the_run(project):
    """The shared example transformation `init` writes, used as its docstring says."""
    sample = project.path / "src/pipelines/my_pipeline.py"
    text = sample.read_text().replace(
        "from reflowfy.sources.mock",
        "from transformations.example_transform import example_transform\n"
        "from reflowfy.sources.mock",
        1,
    )
    sample.write_text(text.replace("uppercase_names]", "uppercase_names, example_transform]"))
    result = project.cli("test", "my_pipeline", "--no-input", "--dry-run", "--json")
    assert result.code == 0, str(result)
    batch = result.json["batches"][0]
    assert {s["name"] for s in batch["steps"]} == {
        "my_pipeline_filter_active_users",
        "my_pipeline_uppercase_names",
        "example_transform",
    }
    assert "Tagging" in result.err
