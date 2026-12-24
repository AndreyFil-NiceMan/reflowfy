"""
``s3_destination``, in each way it writes.

``jobs`` jobs of ``size`` records (ids counted across jobs) go under ``<run>/`` of the
bucket, as ``layout`` says:

- ``json`` / ``jsonl`` / ``csv``: one object per job;
- ``by_region``: gzipped jsonl, one object per job and region;
- ``per_record``: each record's ``data`` at ``<run>/<id>.json``;
- ``one_key``: every record at the same key, so only a job's last one stays;
- ``not_json``: per record, and the last one of each job cannot be written.

``same`` makes all records equal, so that only their places in the job tell them apart.
"""

import os
from typing import Any, Dict, Iterator, List

from typing_extensions import Annotated, Literal, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    job,
    transformation,
)

S3_ENDPOINT = os.getenv("E2E_S3_INTERNAL_ENDPOINT", "http://reflofy-e2e-s3:5000")

LAYOUTS: Dict[str, Dict[str, Any]] = {
    "json": {},
    "jsonl": {"content_type": "jsonl"},
    "csv": {"content_type": "csv", "body_field": "data"},
    "by_region": {"content_type": "jsonl", "compression_type": "gzip"},
    "per_record": {"per_record": True, "key": "{run}/{data.id}.json", "body_field": "data"},
    "one_key": {"per_record": True, "key": "{run}/{data.region}/latest.json"},
}
LAYOUTS["not_json"] = LAYOUTS["per_record"]


class S3DestParams(RuntimeParams, total=False):
    """Parameters for :class:`E2ES3DestinationPipeline`."""

    run: Annotated[Required[str], Param("The first part of every key")]
    layout: Annotated[
        NotRequired[
            Literal["json", "jsonl", "csv", "by_region", "per_record", "one_key", "not_json"]
        ],
        Param("How the records are written", default="json"),
    ]
    bucket: Annotated[NotRequired[str], Param("Bucket", default="reflowfy-e2e")]
    endpoint: Annotated[NotRequired[str], Param("S3 as the services see it", default=S3_ENDPOINT)]
    jobs: Annotated[NotRequired[int], Param("Jobs to plan", default=3)]
    size: Annotated[NotRequired[int], Param("Records per job", default=10)]
    same: Annotated[NotRequired[bool], Param("Every record equal", default=False)]


@transformation("e2e_s3_shape")
def e2e_s3_shape(records: Records, runtime_params: S3DestParams) -> Records:
    shaped: Records = []
    for record in records:
        number = record["id"]
        data: Dict[str, Any] = {"id": number, "region": "eu" if number % 2 else "us"}
        shaped.append({"run": runtime_params["run"], "data": data})
    if runtime_params.get("same"):
        shaped = [{"run": runtime_params["run"], "data": {"id": 0}} for _ in shaped]
    if runtime_params.get("layout") == "not_json":
        shaped[-1]["data"]["tags"] = {"a set"}
    return shaped


class E2ES3DestinationPipeline(AbstractPipeline[S3DestParams]):
    name = "e2e_s3_destination"

    def define_jobs(self, runtime_params: S3DestParams) -> Iterator[Any]:
        size = runtime_params.get("size", 10)
        for n in range(runtime_params.get("jobs", 3)):
            yield job([{"id": i} for i in range(n * size, (n + 1) * size)])

    def define_transformations(
        self, records: List[Any], runtime_params: S3DestParams
    ) -> Transformations:
        return [e2e_s3_shape]

    def define_destination(
        self, records: List[Any], runtime_params: S3DestParams
    ) -> BaseDestination:
        # Imported here: boto3 is optional, and the stack's services may not have it.
        from reflowfy import s3_destination

        layout = runtime_params.get("layout", "json")
        settings = dict(LAYOUTS[layout])
        if not settings.get("per_record"):
            by_region = "/region={data.region}" if layout == "by_region" else ""
            settings["prefix"] = f"{runtime_params['run']}{by_region}"
        return s3_destination(
            bucket=runtime_params.get("bucket", "reflowfy-e2e"),
            endpoint_url=runtime_params.get("endpoint", S3_ENDPOINT),
            aws_access_key_id="e2e",
            aws_secret_access_key="e2e",
            extra_args={"Metadata": {"written-by": "reflowfy"}},
            **settings,
        )


class E2ES3DedupPipeline(E2ES3DestinationPipeline):
    """The same, and a record already written is left out."""

    name = "e2e_s3_destination_dedup"
    enable_duplicate_records = False
