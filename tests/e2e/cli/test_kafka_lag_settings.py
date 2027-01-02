"""The cases of tests/cli/test_kafka_lag_settings.py, where the gate measures the CLI."""

from tests.cli import test_kafka_lag_settings as cases


def test_a_half_set_lag_check_is_refused_or_told(project):
    cases.test_a_lag_check_without_a_group_is_refused(project)
    cases.test_a_group_without_the_lag_check_is_told(project)
