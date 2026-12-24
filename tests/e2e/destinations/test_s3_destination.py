"""
E2E tests for ``s3_destination`` against the stack's S3 server (``e2e-s3``, moto).

Each test runs ``e2e_s3_destination`` into a bucket of its own and reads it back.
"""

import csv
import io
import json
import os
import time
from typing import Any, Dict, Iterator

import httpx
import pytest

from reflowfy import s3_source
from tests.e2e.destinations.s3_objects import ENDPOINT, Bucket, ids, rows
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
PIPELINE = "e2e_s3_destination"
MAX_WAIT = 120


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


def _run(
    manager: httpx.Client,
    bucket: Bucket,
    layout: str = "json",
    limit: Any = None,
    pipeline: str = PIPELINE,
    **params: Any,
) -> Dict[str, Any]:
    """Run the pipeline into ``bucket`` to its end; its stats, with its ``jobs``."""
    body: Dict[str, Any] = {
        "pipeline_name": pipeline,
        "runtime_params": {"run": "r", "bucket": bucket.name, "layout": layout, **params},
    }
    if limit is not None:
        body["record_rate_limit"] = limit
    answer = manager.post("/run", json=body)
    assert answer.status_code == 202, answer.text
    execution = answer.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution}/stats").json()
        if stats.get("state") in ("completed", "failed"):
            break
        time.sleep(POLL_INTERVAL)
    stats["jobs"] = manager.get(f"/executions/{execution}/jobs").json()
    return stats


@pytest.mark.parametrize("layout", ["json", "jsonl"])
def test_each_job_is_one_object_named_after_it(
    manager: httpx.Client, bucket: Bucket, layout: str
) -> None:
    stats = _run(manager, bucket, layout)

    assert stats["state"] == "completed", stats
    objects = bucket.objects("r/")
    assert ids(objects) == list(range(30))
    assert sorted(len(rows(key, body)) for key, body in objects.items()) == [10, 10, 10]
    jobs = {job["job_id"] for job in stats["jobs"]}
    assert {key.removeprefix("r/")[:36] for key in objects} == jobs
    assert {job["stats"]["destination_type"] for job in stats["jobs"]} == {"S3Destination"}
    head = bucket.client.head_object(Bucket=bucket.name, Key=next(iter(objects)))
    assert head["Metadata"] == {"written-by": "reflowfy"}


def test_s3_source_reads_what_was_written(manager: httpx.Client, bucket: Bucket) -> None:
    assert _run(manager, bucket)["state"] == "completed"

    source = s3_source(
        bucket=bucket.name,
        prefix="r/",
        endpoint_url=ENDPOINT,
        aws_access_key_id="e2e",
        aws_secret_access_key="e2e",
    )
    assert sorted(r["data"]["data"]["id"] for r in source.fetch({})) == list(range(30))


def test_csv(manager: httpx.Client, bucket: Bucket) -> None:
    assert _run(manager, bucket, "csv", jobs=1)["state"] == "completed"

    [(key, body)] = bucket.objects().items()
    assert key.endswith(".csv")
    found = list(csv.DictReader(io.StringIO(body.decode())))
    assert found == [{"id": str(i), "region": "eu" if i % 2 else "us"} for i in range(10)]


def test_a_placeholder_in_the_prefix_partitions_each_job(
    manager: httpx.Client, bucket: Bucket
) -> None:
    assert _run(manager, bucket, "by_region")["state"] == "completed"

    objects = bucket.objects()
    assert len(objects) == 6 and ids(objects) == list(range(30))
    for key, body in objects.items():
        region = key.split("/")[1].removeprefix("region=")
        assert {row["data"]["region"] for row in rows(key, body)} == {region}, key


def test_an_object_per_record_at_its_own_key(manager: httpx.Client, bucket: Bucket) -> None:
    for _ in range(2):  # run again, it replaces them
        assert _run(manager, bucket, "per_record")["state"] == "completed"

    objects = {key: json.loads(body) for key, body in bucket.objects().items()}
    assert objects == {
        f"r/{i}.json": {"id": i, "region": "eu" if i % 2 else "us"} for i in range(30)
    }


def test_of_a_jobs_records_with_one_key_the_last_stays(
    manager: httpx.Client, bucket: Bucket
) -> None:
    assert _run(manager, bucket, "one_key", jobs=1)["state"] == "completed"

    objects = {key: json.loads(body)["data"]["id"] for key, body in bucket.objects().items()}
    assert objects == {"r/eu/latest.json": 9, "r/us/latest.json": 8}


def test_a_bucket_that_does_not_exist_fails_the_run_naming_it(
    manager: httpx.Client, new_bucket: Bucket
) -> None:
    stats = _run(manager, new_bucket, jobs=1)

    assert stats["state"] == "failed", stats
    [job] = stats["jobs"]
    assert f"S3 destination {new_bucket.name}" in job["error_message"], job
    assert "404" in job["error_message"], job


def test_a_record_that_cannot_be_written_fails_its_job_with_nothing_written(
    manager: httpx.Client, bucket: Bucket
) -> None:
    stats = _run(manager, bucket, "not_json", jobs=1)

    assert stats["state"] == "failed", stats
    assert "record 10 of 10 is not JSON serializable" in stats["jobs"][0]["error_message"], stats
    assert bucket.objects() == {}


def test_a_parked_jobs_equal_slices_are_all_kept(manager: httpx.Client, bucket: Bucket) -> None:
    # 20 equal records in one job at 60 a minute: two slices of 10 s (the stack parks after
    # 10), each an object of its own though their content is the same.
    stats = _run(manager, bucket, limit=60, jobs=1, size=20, same=True)

    assert stats["state"] == "completed", stats
    assert stats["jobs"][0]["stats"]["record_rate_parks"] == 1, stats
    objects = bucket.objects()
    assert len(objects) == 2 and len(set(objects.values())) == 1, list(objects)
    assert ids(objects) == [0] * 20


def test_with_dedup_only_records_not_in_the_bucket_yet_are_written(
    manager: httpx.Client, bucket: Bucket
) -> None:
    dedup = f"{PIPELINE}_dedup"
    assert _run(manager, bucket, pipeline=dedup, jobs=1)["state"] == "completed"
    first = bucket.objects()

    stats = _run(manager, bucket, pipeline=dedup, jobs=2)
    assert stats["state"] == "completed", stats
    assert sorted(job["state"] for job in stats["jobs"]) == ["completed", "deduplicated"]
    second = {key: body for key, body in bucket.objects().items() if key not in first}
    assert ids(first) == list(range(10)) and ids(second) == list(range(10, 20))
