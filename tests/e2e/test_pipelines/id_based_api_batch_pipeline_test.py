"""
PushPipeline E2E Test Pipeline — Batch POST API source.

Pipeline that uses PushPipeline with records_per_job=10 to fetch user data
from the mock API's POST /users/batch endpoint. Every 10 IDs are grouped
into a single POST request so define_source is called once per batch.
"""

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    BaseDestination,
    PushPipeline,
    Param,
    Records,
    RuntimeParams,
    Transformations,
)
from tests.e2e.test_pipelines.destinations import e2e_console
from tests.e2e.test_pipelines.sources import e2e_id_based_api
from tests.e2e.test_pipelines.transformations import (
    api_batch_add_metadata,
    api_batch_filter_active,
)


class IdBasedApiBatchParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EIdBasedAPIBatchPipelineTest`."""

    batch_size: Annotated[
        NotRequired[int],
        Param("Records per SourceJob (controls job count per ID-batch)", default=5),
    ]


class E2EIdBasedAPIBatchPipelineTest(PushPipeline[IdBasedApiBatchParams]):
    """
    E2E test pipeline for PushPipeline + IDBasedAPISource in batch POST mode.

    - records_per_job=10: groups every 10 IDs into one POST /users/batch call
    - Two transformations: metadata stamp + active-user filter
    - Console destination
    """

    name = "e2e_id_based_api_batch_pipeline_test"
    rate_limit = 1200  # jobs per minute
    records_per_job = 10

    def define_source(self, runtime_params):
        pushed_records = runtime_params.get("pushed_records", [])
        return e2e_id_based_api(
            endpoint_template="/users/batch",
            ids=pushed_records,
            method="POST",
            batch_size=runtime_params.get("batch_size", 5),
            body={"ids": pushed_records},
            response_key="users",
        )

    def define_destination(
        self, records: Records, runtime_params: IdBasedApiBatchParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=5)

    def define_transformations(
        self, records: Records, runtime_params: IdBasedApiBatchParams
    ) -> Transformations:
        return [
            api_batch_add_metadata(),
            api_batch_filter_active(),
        ]
