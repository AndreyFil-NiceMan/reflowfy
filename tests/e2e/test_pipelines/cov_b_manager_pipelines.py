"""E2E pipelines for the manager's edge paths (tests/e2e/test_cov_b_manager_routes.py).

``e2e_cov_b_hooks`` generates ``total`` records in jobs of ``per_job``, writes them to
the console, and has end-of-run hooks that raise: the test reads what each hook raised
from the execution's ``hooks.error`` (``/executions/{id}/stats``), which proves the hook
ran, with which summary, and that its failure did not change the execution's state.

``e2e_cov_b_required`` has a required parameter (``needed``): a DLQ job scheduled
without it is accepted (the DLQ checks the pipeline, not the params) and fails when it
is started, which is the DLQ's retry/archive path.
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
    RuntimeParams,
    Transformations,
    chunk,
    job,
    transformation,
)
from reflowfy.destinations.console import console_destination


class CovBHookParams(RuntimeParams, total=False):
    total: Annotated[NotRequired[int], Param("Records to generate", default=3)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=1)]
    slow_s: Annotated[NotRequired[float], Param("Seconds each job sleeps", default=0.0)]
    fail: Annotated[NotRequired[bool], Param("Every job raises", default=False)]


@transformation("e2e_cov_b_behave")
def e2e_cov_b_behave(records: Records, runtime_params: CovBHookParams) -> Records:
    if runtime_params.get("fail"):
        raise RuntimeError("cov_b asked to fail")
    if runtime_params.get("slow_s"):
        time.sleep(float(runtime_params.get("slow_s", 0.0)))
    return records


def _jobs(runtime_params: CovBHookParams) -> Iterator[Any]:
    records = [{"id": i} for i in range(1, runtime_params.get("total", 3) + 1)]
    for part in chunk(records, runtime_params.get("per_job", 1)):
        yield job(part)


class E2ECovBHooks(AbstractPipeline[CovBHookParams]):
    name = "e2e_cov_b_hooks"
    description = "Manager edge paths: lifecycle hooks that raise"

    def define_jobs(self, runtime_params: CovBHookParams) -> Iterator[Any]:
        return _jobs(runtime_params)

    def define_transformations(
        self, records: Records, runtime_params: CovBHookParams
    ) -> Transformations:
        return [e2e_cov_b_behave()]

    def define_destination(
        self, records: Records, runtime_params: CovBHookParams
    ) -> BaseDestination:
        return console_destination(max_records_display=1)

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: CovBHookParams
    ) -> None:
        raise RuntimeError(
            f"cov_b complete hook: {summary.jobs_completed} jobs, {summary.records_out} records"
        )

    def on_execution_failed(
        self, summary: ExecutionSummary, runtime_params: CovBHookParams
    ) -> None:
        raise ValueError(
            f"cov_b failed hook: {summary.jobs_failed} failed, first error "
            f"{summary.first_errors[0] if summary.first_errors else None!r}"
        )

    def on_execution_cancelled(
        self, summary: ExecutionSummary, runtime_params: CovBHookParams
    ) -> None:
        raise SystemExit(f"cov_b cancelled hook: {summary.jobs_cancelled} cancelled")


class CovBRequiredParams(RuntimeParams, total=False):
    needed: Annotated[Required[str], Param("A required parameter")]


class E2ECovBRequired(AbstractPipeline[CovBRequiredParams]):
    name = "e2e_cov_b_required"
    description = "Manager edge paths: a required parameter"

    def define_jobs(self, runtime_params: CovBRequiredParams) -> Iterator[Any]:
        yield job([{"id": 1, "needed": runtime_params["needed"]}])

    def define_transformations(
        self, records: Records, runtime_params: CovBRequiredParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: CovBRequiredParams
    ) -> BaseDestination:
        return console_destination(max_records_display=1)


class E2ECovBRequiredBatch(E2ECovBRequired):
    """The same pipeline under another name, for the one test that dispatches every
    pending DLQ job of its pipeline at once."""

    name = "e2e_cov_b_required_batch"
