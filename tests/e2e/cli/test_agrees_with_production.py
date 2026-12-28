"""`validate` and `test` refuse what production refuses, on the machine that runs the stack."""

import pytest

from tests.cli import test_agrees_with_production as cases


@pytest.mark.parametrize(
    "case",
    [
        cases.test_validate_names_the_pipeline_whose_parameters_cannot_be_read,
        cases.test_a_run_the_pipeline_refuses_is_refused_here_too,
        cases.test_a_dry_run_refuses_a_record_rate_its_destination_cannot_follow,
    ],
)
def test_validate_and_test_refuse_it(project, case):
    case(project)
