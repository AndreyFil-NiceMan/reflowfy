"""Review-32 group C: what an S3 JSON object's body means.

With ``content_type="json"`` an object whose body is empty *or only whitespace* (a
``_SUCCESS`` marker, a placeholder) is no records, logged as ``s3_object_empty``; a ``{}``
body is a real JSON object, so it is one record. Against a real boto3 client wired to
botocore's Stubber, as ``tests/unit/sources/test_s3_source_stubbed.py`` does.
"""

import io
import logging
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Tuple

import boto3
import pytest
from botocore import UNSIGNED
from botocore.config import Config
from botocore.response import StreamingBody
from botocore.stub import ANY, Stubber

from reflowfy.sources.s3 import S3Source, s3_source

_WHEN = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


@pytest.fixture
def stubbed() -> Iterator[Tuple[Any, Stubber]]:
    client = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))
    with Stubber(client) as stub:
        yield client, stub
        stub.assert_no_pending_responses()


def _source(client: Any) -> S3Source:
    src = s3_source(bucket="bkt")
    src._client = client  # the Stubber-wrapped client instead of a real one
    return src


def _objects(stub: Stubber, objects: Dict[str, bytes]) -> None:
    """One listing page of ``objects``, then a ``get_object`` answer for each, in order."""
    contents = [
        {"Key": k, "Size": len(v), "LastModified": _WHEN, "ETag": f'"{k}"'}
        for k, v in objects.items()
    ]
    stub.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "KeyCount": len(contents), "Contents": contents},
        {"Bucket": "bkt", "Prefix": "", "MaxKeys": ANY},
    )
    for key, payload in objects.items():
        stub.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(payload), len(payload))},
            {"Bucket": "bkt", "Key": key},
        )


def _empty_lines(caplog: pytest.LogCaptureFixture) -> List[str]:
    return [
        r.__dict__["key"] for r in caplog.records if r.__dict__.get("event") == "s3_object_empty"
    ]


def test_a_zero_byte_json_body_is_no_records(stubbed, caplog: pytest.LogCaptureFixture) -> None:
    client, stub = stubbed
    _objects(stub, {"_SUCCESS": b"", "a.json": b'{"n": 1}'})

    with caplog.at_level(logging.INFO, logger="reflowfy.sources.s3"):
        records = _source(client).fetch({})

    assert [r["data"] for r in records] == [{"n": 1}]
    assert _empty_lines(caplog) == ["_SUCCESS"]


def test_a_whitespace_only_json_body_is_no_records(
    stubbed, caplog: pytest.LogCaptureFixture
) -> None:
    # json.loads("  \n") raised "Expecting value" and failed the whole job.
    client, stub = stubbed
    _objects(stub, {"_SUCCESS": b"  \n\t \r\n", "a.json": b'[{"n": 1}, {"n": 2}]'})

    with caplog.at_level(logging.INFO, logger="reflowfy.sources.s3"):
        records = _source(client).fetch({})

    assert [r["data"] for r in records] == [{"n": 1}, {"n": 2}]
    assert _empty_lines(caplog) == ["_SUCCESS"]


def test_an_empty_json_object_body_is_one_record(stubbed, caplog: pytest.LogCaptureFixture) -> None:
    # Only a body with nothing but whitespace is "no records": {} is a value.
    client, stub = stubbed
    _objects(stub, {"a.json": b"{}", "b.json": b" { } \n"})

    with caplog.at_level(logging.INFO, logger="reflowfy.sources.s3"):
        records = _source(client).fetch({})

    assert records == [{"data": {}}, {"data": {}}]
    assert _empty_lines(caplog) == []


def test_the_explicit_keys_of_a_job_read_a_whitespace_body_as_no_records(
    stubbed, caplog: pytest.LogCaptureFixture
) -> None:
    # A worker's slice names its keys (split()); the same rule applies there.
    client, stub = stubbed
    for key, payload in (("_SUCCESS", b"\n"), ("a.json", b"{}")):
        stub.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(payload), len(payload))},
            {"Bucket": "bkt", "Key": key},
        )
    src = S3Source.from_config({**_source(client).config, "keys": ["_SUCCESS", "a.json"]})
    src._client = client

    with caplog.at_level(logging.INFO, logger="reflowfy.sources.s3"):
        records = src.fetch({})

    assert records == [{"data": {}}]
    assert _empty_lines(caplog) == ["_SUCCESS"]
