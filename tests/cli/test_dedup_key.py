"""`reflowfy test` on a pipeline whose `dedup_key` its records do not have: every job failed."""

from tests.cli.authoring_mistakes import pipeline
from tests.cli.test_authoring_mistakes import flat


def keyed(field: str) -> str:
    return pipeline(
        "orders", settings=f"enable_duplicate_records = False\n    dedup_key = '{field}'"
    )


def test_a_dedup_key_no_record_has_fails_the_test(project):
    project.write_pipeline("orders", keyed("order_id"))

    for dry in ([], ["--dry-run"]):
        refused = project.cli("test", "orders", "--no-input", *dry)
        assert refused.code == 1, str(refused)
        assert "dedup_key 'order_id': a record has no field 'order_id'" in flat(refused)


def test_a_dedup_key_under_data_passes(project):
    project.write_pipeline("orders", keyed("id"))  # the source wraps each record in `data`

    assert project.cli("test", "orders", "--no-input", "--dry-run").code == 0
