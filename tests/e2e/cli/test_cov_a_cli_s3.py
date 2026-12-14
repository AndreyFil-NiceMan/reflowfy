"""`reflowfy test` reading S3 through boto3, from an S3-compatible server the test runs.

The E2E stack has no S3; ``cov_a_s3.serve`` answers the three calls the source makes
(ListObjectsV2, GetObject, HeadBucket). The source plans one job per page of keys and
reads each job's objects, as on a worker.
"""

from typing import Iterator, Tuple

import pytest

from tests.e2e.cli import cov_a_project as P
from tests.e2e.cli.conftest import live_env
from tests.e2e.cli.cov_a_s3 import S3Store, serve

BUCKET = {
    "data/a.json": b'[{"id": 1}, {"id": 2}]',
    "data/b.json": b'{"id": 3}',
    "data/c.csv": b"id,name\n4,x\n5,y\n",
    "data/notes.txt": b"hello",
    "other/d.json": b'{"id": 9}',
}


@pytest.fixture(scope="module")
def s3() -> Iterator[Tuple[str, S3Store]]:
    yield from serve({"cov-a-bucket": dict(BUCKET)})


def preview(project, endpoint: str, *args: str):
    return project.cli(
        "test",
        *args,
        "--no-input",
        "--dry-run",
        "--json",
        env={**live_env(), "S3_ENDPOINT": endpoint},
    )


@pytest.mark.parametrize(
    "case,extra,fetched,jobs",
    [
        ("json_pages", (), 3, 2),
        ("csv", (), 2, 1),
        ("text", (), 1, 1),
        ("metadata", (), 4, 2),
        ("templated", ("-p", "folder=other"), 1, 1),
        ("json_pages", ("--limit", "1"), 1, 1),
    ],
)
def test_s3_cases(project, s3, case, extra, fetched, jobs):
    project.write_pipeline("cov_a_s3", P.S3_SOURCES)
    result = preview(project, s3[0], "cov_a_s3", "-p", f"case={case}", *extra)
    assert result.code == 0, str(result)
    batches = result.json["batches"]
    assert sum(b["records_fetched"] for b in batches) == fetched, str(result)
    assert sum(b["jobs"] for b in batches) == jobs, str(result)


def test_s3_binary_and_a_missing_bucket(project, s3):
    project.write_pipeline("cov_a_s3", P.S3_SOURCES)
    binary = project.cli(
        "test",
        "cov_a_s3",
        "--no-input",
        "--dry-run",
        "-p",
        "case=binary",
        env={**live_env(), "S3_ENDPOINT": s3[0]},
    )
    assert binary.code == 0, str(binary)
    missing = preview(project, s3[0], "cov_a_s3", "-p", "case=no_bucket")
    assert missing.code == 1 and "NoSuchBucket" in " ".join(missing.text.split()), str(missing)


def test_s3_fetched_without_a_plan(project, s3):
    """A step that fetches S3 itself: listing, limits, metadata, errors, health."""
    project.write_pipeline("cov_a_s3", P.S3_SOURCES)
    result = project.cli(
        "test", "cov_a_s3_inside", "--no-input", env={**live_env(), "S3_ENDPOINT": s3[0]}
    )
    assert result.code == 0, str(result)
    out = " ".join(result.out.split())
    for expected in (
        '"whole": 3',
        '"meta": [ "data/a.json", "data/b.json" ]',
        '"csv": 2',
        '"missing": "SourceError"',
        '"no_bucket": "SourceError"',
        '"keys_only": 1',
        '"by_keys": 1',
        '"healthy": true',
        '"unhealthy": false',
    ):
        assert expected in out, out
