"""``s3_destination`` on workers (``test_s3_destination.py``).

    dist_s3_destination     ``jobs`` jobs of ``size`` records, ids counted across jobs, each
                            job one JSON object under ``<run>/`` of ``bucket``. ``same``
                            makes all records equal.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Iterator, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, BaseDestination, Param, RuntimeParams, Transformations, job


class DistS3Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: NotRequired[str]  # every distributed test passes it; not used here
    bucket: Required[str]
    endpoint: Annotated[
        NotRequired[str],
        Param("S3 as the workers see it", default="http://reflofy-e2e-s3:5000"),
    ]
    jobs: Annotated[NotRequired[int], Param("Jobs to plan", default=1)]
    size: Annotated[NotRequired[int], Param("Records per job", default=10)]
    same: Annotated[NotRequired[bool], Param("Every record equal", default=False)]


class DistS3Destination(AbstractPipeline[DistS3Params]):
    name = "dist_s3_destination"

    def define_jobs(self, runtime_params: DistS3Params) -> Iterator[Any]:
        size = runtime_params.get("size", 10)
        for n in range(runtime_params.get("jobs", 1)):
            first = n * size
            yield job(
                [
                    {"data": {"id": 0 if runtime_params.get("same") else first + i}}
                    for i in range(size)
                ]
            )

    def define_transformations(
        self, records: List[Any], runtime_params: DistS3Params
    ) -> Transformations:
        return []

    def define_destination(
        self, records: List[Any], runtime_params: DistS3Params
    ) -> BaseDestination:
        # Imported here: boto3 is optional, and the stack's services may not have it.
        from reflowfy import s3_destination

        return s3_destination(
            bucket=runtime_params["bucket"],
            prefix=runtime_params["run"],
            endpoint_url=runtime_params.get("endpoint"),
            aws_access_key_id="e2e",
            aws_secret_access_key="e2e",
        )
