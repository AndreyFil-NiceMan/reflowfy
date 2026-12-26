"""``s3_destination`` over Kafka and a pool of workers.

Pipeline: ``pipelines/dist_s3_destination_pipelines.py``, into a bucket of the test's own on
the stack's ``e2e-s3`` (moto; ``E2E_S3_ENDPOINT`` / ``E2E_S3_INTERNAL_ENDPOINT``).

1. every job of a run is one object, and every record is in exactly one of them;
2. a run whose bucket does not exist fails, and once it does ``/retry-failed`` writes every
   record once;
3. a parked job's slices, sent by whichever worker is free, are all kept, equal or not.
"""

import os
from typing import Any, Callable, Dict

import pytest

from tests.e2e.destinations.s3_objects import Bucket, ids, rows
from tests.e2e_distributed.helpers import Manager

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_s3_destination"


@pytest.fixture
def s3_params(params: Params) -> Params:
    def make(**extra: Any) -> Dict[str, Any]:
        endpoint = os.getenv("E2E_S3_INTERNAL_ENDPOINT", "http://reflofy-e2e-s3:5000")
        return params(endpoint=endpoint, **extra)

    return make


def test_every_record_of_many_jobs_is_in_exactly_one_object(
    manager: Manager, bucket: Bucket, s3_params: Params
) -> None:
    execution = manager.run(PIPELINE, s3_params(bucket=bucket.name, jobs=40, size=25))
    stats = manager.wait(execution)

    assert stats["state"] == "completed", (stats, manager.errors(execution))
    objects = bucket.objects()
    assert ids(objects) == list(range(1000))
    names = {key.rsplit("/", 1)[1][:36] for key in objects}
    assert names == {job["job_id"] for job in manager.jobs(execution)} and len(objects) == 40


def test_a_missing_bucket_fails_the_run_and_a_retry_writes_it_once(
    manager: Manager, new_bucket: Bucket, s3_params: Params
) -> None:
    execution = manager.run(PIPELINE, s3_params(bucket=new_bucket.name, jobs=3, size=10))
    assert manager.wait(execution)["state"] == "failed"
    assert all(new_bucket.name in job["error_message"] for job in manager.jobs(execution))

    new_bucket.create()
    # Forced: a history not synced yet is a 409, and no part of this test.
    answer = manager.post(f"/executions/{execution}/retry-failed", params={"force": "true"})
    assert answer.status_code == 200, answer.text
    assert manager.wait(execution)["state"] == "completed", manager.errors(execution)
    assert ids(new_bucket.objects()) == list(range(30))


def test_a_parked_jobs_equal_slices_are_all_kept_on_workers(
    manager: Manager, bucket: Bucket, s3_params: Params
) -> None:
    execution = manager.run(
        PIPELINE,
        s3_params(bucket=bucket.name, jobs=1, size=20, same=True),
        record_rate_limit=60,
    )
    assert manager.wait(execution)["state"] == "completed", manager.errors(execution)

    [job] = manager.jobs(execution)
    assert job["stats"]["record_rate_parks"] == 1, job
    objects = bucket.objects()
    assert [len(rows(key, body)) for key, body in objects.items()] == [10, 10]
