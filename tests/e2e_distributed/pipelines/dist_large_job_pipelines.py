"""Distributed E2E pipelines for jobs larger than a Kafka message may be.

Same conventions as ``dist_pipelines.py``. Each job sends its records' ids to the sink,
with the characters it got and what its hooks saw of the job's context.
"""

from typing import Any

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    JobRetryConfig,
    Param,
    PushPipeline,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    api_destination,
    transformation,
)

SINK = "http://e2e-sink:8080"


class LargeJobParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


@transformation
def dist_large_measure(records: Records, runtime_params: LargeJobParams) -> Records:
    return [{"id": r["id"], "chars": len(r["pad"])} for r in records]


class DistLargeJob(PushPipeline[LargeJobParams]):
    name = "dist_large_job"
    records_per_job = 50

    def define_transformations(
        self, records: Records, runtime_params: LargeJobParams
    ) -> Transformations:
        return [dist_large_measure]

    def define_destination(self, records: Records, runtime_params: LargeJobParams) -> Any:
        return api_destination(
            url=f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params.get('run', '')}",
            body={
                "records": [{"id": r["id"]} for r in records],
                "chars": sum(r["chars"] for r in records),
                "pushed": len(runtime_params.get("pushed_records") or []),
                "total_batches": runtime_params.get("total_batches"),
                "retry_count": runtime_params.get("retry_count"),
            },
            retry_config=RetryConfig(max_attempts=1),
        )


class DistLargeJobRetried(DistLargeJob):
    name = "dist_large_job_retried"
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=1)
