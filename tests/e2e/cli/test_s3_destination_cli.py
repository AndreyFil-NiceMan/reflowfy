"""``reflowfy test`` writing through ``s3_destination`` to the stack's S3 server."""

from tests.e2e.cli.conftest import live_env
from tests.e2e.destinations import s3_objects

bucket = s3_objects.bucket
new_bucket = s3_objects.new_bucket

PIPELINE = """
import os
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, mock_source, s3_destination


class ToS3(AbstractPipeline[RuntimeParams]):
    name = "cli_to_s3"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": i} for i in range(6)], batch_size=2)

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return s3_destination(
            bucket=os.environ["BUCKET"],
            prefix="preview",
            endpoint_url=os.environ["S3_ENDPOINT"],
            aws_access_key_id="e2e",
            aws_secret_access_key="e2e",
        )
"""


def test_reflowfy_test_writes_one_object_per_job(project, bucket: s3_objects.Bucket) -> None:
    project.write_pipeline("cli_to_s3", PIPELINE)
    env = {**live_env(), "BUCKET": bucket.name, "S3_ENDPOINT": s3_objects.ENDPOINT}

    dry = project.cli("test", "cli_to_s3", "--no-input", "--dry-run", env=env)
    assert dry.code == 0, dry
    assert bucket.objects() == {}

    result = project.cli("test", "cli_to_s3", "--no-input", "--json", env=env)
    assert result.code == 0, result
    assert result.json["ok"] is True
    objects = bucket.objects("preview/")
    assert len(objects) == 3 and s3_objects.ids(objects) == list(range(6))
