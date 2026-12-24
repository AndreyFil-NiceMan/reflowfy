"""The stack's S3 server (``e2e-s3``, moto) as the ``s3_destination`` tests read it."""

import gzip
import json
import os
import uuid
from typing import Any, Dict, Iterator, List

import boto3
import pytest

ENDPOINT = os.getenv("E2E_S3_ENDPOINT", "http://localhost:5005")


class Bucket:
    def __init__(self, name: str) -> None:
        self.name = name
        self.client: Any = boto3.client(
            "s3",
            region_name="us-east-1",
            endpoint_url=ENDPOINT,
            aws_access_key_id="e2e",
            aws_secret_access_key="e2e",
        )

    def create(self) -> None:
        self.client.create_bucket(Bucket=self.name)

    def objects(self, prefix: str = "") -> Dict[str, bytes]:
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.name, Prefix=prefix
        )
        keys = [item["Key"] for page in pages for item in page.get("Contents", [])]
        return {
            key: self.client.get_object(Bucket=self.name, Key=key)["Body"].read() for key in keys
        }

    def delete(self) -> None:
        try:
            keys = self.objects()
        except self.client.exceptions.NoSuchBucket:
            return
        for key in keys:
            self.client.delete_object(Bucket=self.name, Key=key)
        self.client.delete_bucket(Bucket=self.name)


@pytest.fixture
def new_bucket() -> Iterator[Bucket]:
    """A name no bucket has: the test creates it, or not."""
    bucket = Bucket(f"s3-dest-{uuid.uuid4().hex[:12]}")
    yield bucket
    bucket.delete()


@pytest.fixture
def bucket(new_bucket: Bucket) -> Bucket:
    new_bucket.create()
    return new_bucket


def rows(key: str, body: bytes) -> List[Any]:
    """The records an object of a job holds."""
    if key.endswith(".gz"):
        body, key = gzip.decompress(body), key[: -len(".gz")]
    if key.endswith(".jsonl"):
        return [json.loads(line) for line in body.splitlines()]
    found: List[Any] = json.loads(body)
    return found


def ids(objects: Dict[str, bytes]) -> List[int]:
    return sorted(row["data"]["id"] for key, body in objects.items() for row in rows(key, body))
