"""A fixture saved by its name, on the machine that runs the stack."""

from tests.cli import test_fixtures as cases


def test_a_name_is_kept_where_the_pipeline_is(project):
    cases.test_a_name_is_kept_where_the_pipeline_is(project)


def test_the_fixtures_of_a_pipeline_called_build_are_run(project):
    cases.test_the_fixtures_of_a_pipeline_called_build_are_run(project)


def test_what_is_no_name_is_refused_and_a_name_needs_the_project(project, tmp_path):
    project.write_pipeline("fixtured", cases.PIPELINE)
    cases.test_what_is_no_name_is_refused_and_a_name_needs_the_project(project, tmp_path)


def test_update_fixture_needs_a_fixture(project):
    project.write_pipeline("fixtured", cases.PIPELINE)
    cases.test_update_fixture_needs_a_fixture(project)


def test_a_path_is_used_as_it_is(project):
    project.write_pipeline("fixtured", cases.PIPELINE)
    cases.test_save_then_replay_offline(project)
