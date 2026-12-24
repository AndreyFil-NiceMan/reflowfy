"""``reflowfy test`` writing through ``s3_destination`` to the stack's S3 server: what an
author sees of an object written, and of each mistake that keeps one from being written."""

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Tuple

from tests.e2e.cli.conftest import live_env
from tests.e2e.cli.cov_a_s3 import serve
from tests.e2e.destinations import s3_objects

bucket = s3_objects.bucket
new_bucket = s3_objects.new_bucket

PIPELINE = """
import os
from typing import Any, Dict, List

from botocore.config import Config

from reflowfy import (
    AbstractPipeline,
    Records,
    RuntimeParams,
    mock_source,
    s3_destination,
    transformation,
)

# The records a job sends (None: as the source gave them) and the destination's settings.
RECORDS, SETTINGS = eval(os.environ.get("CASE", "(None, {})"))


@transformation("case_records")
def case_records(records: Records, runtime_params: RuntimeParams) -> Any:
    return records if RECORDS is None else RECORDS


class ToS3(AbstractPipeline[RuntimeParams]):
    name = "cli_to_s3"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        rows = [{"id": i} for i in range(6)]
        return mock_source(rows, batch_size=2 if RECORDS is None else 6)

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [case_records]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        settings: Dict[str, Any] = {
            "bucket": os.environ["BUCKET"],
            "endpoint_url": os.environ["S3_ENDPOINT"],
            "aws_access_key_id": "e2e",
            "aws_secret_access_key": "e2e",
            "config": Config(retries={"total_max_attempts": 1}),
            **SETTINGS,
        }
        return s3_destination(**settings)
"""

PER_RECORD = {"per_record": True, "key": "{k}"}


def _preview(project: Any, bucket: s3_objects.Bucket, records: Any, settings: Any, *args: str):
    env = {
        **live_env(),
        "BUCKET": bucket.name,
        "S3_ENDPOINT": s3_objects.ENDPOINT,
        "CASE": repr((records, settings)),
        "TRANSFORM_CONCURRENCY": "1",
        "COLUMNS": "1000",
    }
    return project.cli("test", "cli_to_s3", "--no-input", *args, env=env)


def test_reflowfy_test_writes_one_object_per_job(project, bucket: s3_objects.Bucket) -> None:
    project.write_pipeline("cli_to_s3", PIPELINE)
    settings = {"prefix": "preview"}

    dry = _preview(project, bucket, None, settings, "--dry-run")
    assert dry.code == 0, dry
    assert bucket.objects() == {}

    result = _preview(project, bucket, None, settings, "--json")
    assert result.code == 0, result
    assert result.json["ok"] is True
    objects = bucket.objects("preview/")
    assert len(objects) == 3 and s3_objects.ids(objects) == list(range(6))


def test_text_and_bytes_are_written_as_they_are(project, bucket: s3_objects.Bucket) -> None:
    project.write_pipeline("cli_to_s3", PIPELINE)
    records = [{"k": "a.txt", "body": "héllo"}, {"k": "b.bin", "body": b"\x00\x01"}]

    result = _preview(project, bucket, records, {**PER_RECORD, "body_field": "body"})
    assert result.code == 0, result
    assert bucket.objects() == {"a.txt": "héllo".encode(), "b.bin": b"\x00\x01"}


CASES = [
    # settings that cannot work
    (None, {"bucket": ""}, "bucket must be a non-empty str"),
    (None, {"content_type": "xml"}, "'xml' is not one of json, jsonl, csv"),
    (None, {"compression_type": "zip"}, "compression_type must be 'gzip' or None"),
    (None, {"key": "a"}, "key= needs per_record=True"),
    (None, {"extra_args": {"Key": "a"}}, "extra_args cannot hold Key"),
    (None, {"buket": "a"}, "unknown setting buket"),
    (None, {"per_record": True, "key": "a"}, "needs key= with a {field} placeholder"),
    (None, {**PER_RECORD, "prefix": "a"}, "takes the whole key=, not prefix="),
    (None, {**PER_RECORD, "content_type": "csv"}, "writes each record as JSON"),
    # records that cannot be written: the good one before them is not either
    ([{"k": "a"}, {"k": None}], PER_RECORD, "is None on record 2 of 2"),
    ([{"k": "a"}, {"k": ""}], PER_RECORD, "is empty on record 2 of 2"),
    ([{"k": "a"}, {"k": "x" * 1100}], PER_RECORD, "record 2 of 2 is 1100 bytes"),
    ([{"k": "a"}, {"k": b"x"}], {}, "record 2 of 2 is not JSON serializable"),
    ([{"k": "a"}, 7], {"content_type": "csv"}, "record 2 of 2 is a int"),
    ([{"k": "a"}, {"k": [b"x"]}], {"content_type": "csv"}, "record 2 of 2 is not CSV"),
    ([{}, {}], {"content_type": "csv"}, "a csv needs at least one column"),
    # S3 refuses the write
    (
        [{"k": "a"}, {"k": "b"}],
        {**PER_RECORD, "extra_args": {"StorageClass": "NONE"}},
        "could not write record 1 of 2: InvalidStorageClass (HTTP 400), not retried",
    ),
]


def test_each_mistake_is_named_and_writes_nothing(project, bucket: s3_objects.Bucket) -> None:
    project.write_pipeline("cli_to_s3", PIPELINE)

    def run(case: Tuple[Any, Any, str]) -> Any:
        return _preview(project, bucket, case[0], case[1])

    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(run, CASES))
    for (_, settings, message), result in zip(CASES, results, strict=True):
        assert result.code == 1, (settings, result)
        assert message in " ".join(result.text.split()), (settings, result)
    assert bucket.objects() == {}


def test_a_server_error_is_tried_again_and_starts_no_other_write(project, bucket) -> None:
    project.write_pipeline("cli_to_s3", PIPELINE)
    records = [{"k": "a"}, {"k": "b"}]

    server = serve({bucket.name: {}})  # has the bucket, and answers every PUT with a 501
    endpoint, store = next(server)
    try:
        result = _preview(project, bucket, records, {**PER_RECORD, "endpoint_url": endpoint})
    finally:
        server.close()
    assert result.code == 1, result
    assert "could not write record 1 of 2" in " ".join(result.text.split()), result
    assert "not retried" not in result.text
    assert [r.split("?")[0] for r in store.requests if r.startswith("PUT")] == [
        f"PUT /{bucket.name}/a"
    ] * 3


def test_credentials_that_may_not_look_at_the_bucket_still_write(project, bucket) -> None:
    project.write_pipeline("cli_to_s3", PIPELINE)

    server = serve({bucket.name: {}}, write_only=True)
    endpoint, store = next(server)
    try:
        settings = {**PER_RECORD, "endpoint_url": endpoint}
        result = _preview(project, bucket, [{"k": "a"}], settings)
    finally:
        server.close()
    assert result.code == 0, result
    assert f"HEAD /{bucket.name}" in store.requests
    assert store.buckets == {bucket.name: {"a": b'{"k":"a"}'}}
