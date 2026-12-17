"""Distributed E2E pipelines for the manager's edge paths (``test_cov_b_manager.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it, records are generated (``id = 1..total``) and delivered to the
sink's ledger. Copied into a project with ``sync_pipelines.sh``.

dist_cov_b_hooks
    every end-of-run hook raises, naming what its summary said: the test reads it back
    from the execution's ``hooks.error`` (the hook ran, with that summary, and its
    failure did not change the execution's state)
dist_cov_b_required
    has a required ``needed`` parameter: a DLQ job scheduled without it is accepted and
    fails when it is started (the DLQ's retry/archive path)
"""

import time
from typing import Any, Iterator

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    ExecutionSummary,
    Param,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    api_destination,
    chunk,
    job,
    transformation,
)

SINK = "http://e2e-sink:8080"


class CovBParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    total: Annotated[NotRequired[int], Param("Records to generate", default=6)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=2)]
    slow_s: Annotated[NotRequired[float], Param("Seconds each job sleeps", default=0.0)]
    fail: Annotated[NotRequired[bool], Param("Every job raises", default=False)]


@transformation("dist_cov_b_behave")
def dist_cov_b_behave(records: Records, runtime_params: CovBParams) -> Records:
    if runtime_params.get("fail"):
        raise RuntimeError("dist_cov_b asked to fail")
    if runtime_params.get("slow_s"):
        time.sleep(float(runtime_params.get("slow_s", 0.0)))
    return records


class DistCovBHooks(AbstractPipeline[CovBParams]):
    name = "dist_cov_b_hooks"
    description = "Distributed E2E: lifecycle hooks that raise"

    def define_jobs(self, runtime_params: CovBParams) -> Iterator[Any]:
        records = [{"id": i} for i in range(1, runtime_params.get("total", 6) + 1)]
        for part in chunk(records, runtime_params.get("per_job", 2)):
            yield job(part)

    def define_transformations(
        self, records: Records, runtime_params: CovBParams
    ) -> Transformations:
        return [dist_cov_b_behave()]

    def define_destination(self, records: Records, runtime_params: CovBParams) -> BaseDestination:
        sink = runtime_params.get("sink_url", SINK)
        return api_destination(
            url=f"{sink}/ingest/{runtime_params['run']}",
            body={"records": [{"id": r["id"]} for r in records]},
            retry_config=RetryConfig(max_attempts=1),
        )

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: CovBParams) -> None:
        raise RuntimeError(
            f"dist_cov_b complete hook: {summary.jobs_completed} jobs, "
            f"{summary.records_out} records"
        )

    def on_execution_failed(self, summary: ExecutionSummary, runtime_params: CovBParams) -> None:
        raise ValueError(f"dist_cov_b failed hook: {summary.jobs_failed} failed")

    def on_execution_cancelled(self, summary: ExecutionSummary, runtime_params: CovBParams) -> None:
        raise SystemExit("dist_cov_b cancelled hook")


class CovBRequiredParams(RuntimeParams, total=False):
    needed: Annotated[Required[str], Param("A required parameter")]
    run: Annotated[NotRequired[str], Param("Sink channel", default="dist-cov-b-required")]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


class DistCovBRequired(AbstractPipeline[CovBRequiredParams]):
    name = "dist_cov_b_required"
    description = "Distributed E2E: a required parameter (DLQ retry/archive path)"

    def define_jobs(self, runtime_params: CovBRequiredParams) -> Iterator[Any]:
        yield job([{"id": runtime_params["needed"]}])

    def define_transformations(
        self, records: Records, runtime_params: CovBRequiredParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: CovBRequiredParams
    ) -> BaseDestination:
        sink = runtime_params.get("sink_url", SINK)
        run = runtime_params.get("run", "dist-cov-b-required")
        return api_destination(
            url=f"{sink}/ingest/{run}",
            body={"records": [{"id": r["id"]} for r in records]},
            retry_config=RetryConfig(max_attempts=1),
        )
