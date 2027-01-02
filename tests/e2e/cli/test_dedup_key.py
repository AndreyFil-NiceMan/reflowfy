"""The cases of tests/cli/test_dedup_key.py, where the gate measures the CLI."""

from tests.cli import test_dedup_key as cases


def test_a_dedup_key_is_checked_before_anything_is_sent(project):
    cases.test_a_dedup_key_no_record_has_fails_the_test(project)
    cases.test_a_dedup_key_under_data_passes(project)
