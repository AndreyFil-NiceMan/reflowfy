"""A Kafka destination whose lag check is half set: the two settings only work together."""

from tests.cli.authoring_mistakes import pipeline
from tests.cli.test_authoring_mistakes import flat


def kafka(settings: str) -> str:
    send = (
        "from reflowfy import kafka_destination; "
        f"return kafka_destination('127.0.0.1:1', 'out', {settings})"
    )
    return pipeline("orders", define_destination=send)


def test_a_lag_check_without_a_group_is_refused(project):
    project.write_pipeline("orders", kafka("lag_health_check_enabled=True"))

    refused = project.cli("test", "orders", "--no-input", "--dry-run")
    assert refused.code == 1, str(refused)
    assert "lag_health_check_enabled=True needs consumer_group_id" in flat(refused)


def test_a_group_without_the_lag_check_is_told(project):
    project.write_pipeline("orders", kafka("consumer_group_id='billing'"))

    told = project.cli("test", "orders", "--no-input", "--dry-run")
    assert told.code == 0, str(told)
    assert "the lag of consumer group 'billing' on topic 'out' is not checked" in flat(told)
