"""A fixture saved by its name, on the machine that runs the stack."""

from tests.cli import test_fixtures as cases


def test_a_name_is_kept_where_the_pipeline_is(project):
    cases.test_a_name_is_kept_where_the_pipeline_is(project)
