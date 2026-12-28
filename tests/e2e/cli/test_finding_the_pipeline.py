"""`reflowfy test` from the project's root, on the machine that runs the stack."""

from tests.cli import test_finding_the_pipeline as cases

proj = cases.proj


def test_from_the_root_as_from_inside_src(proj):
    cases.test_from_the_root_as_from_inside_src(proj)
