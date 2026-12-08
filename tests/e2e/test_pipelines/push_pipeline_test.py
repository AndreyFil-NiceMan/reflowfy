"""
PushPipeline E2E Test Pipelines.

Two pipelines for testing the PushPipeline feature:
- E2EPushPipelineTest:         records_per_job=1, per-ID source resolution
- E2EPushBatchPipelineTest: records_per_job=2, two IDs per source call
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
from tests.e2e.test_pipelines.destinations import e2e_console, e2e_http
from tests.e2e.test_pipelines.sources import e2e_mock
from tests.e2e.test_pipelines.transformations import (
    id_pipeline_add_metadata,
    id_pipeline_enrich,
)


class PushTestParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EPushPipelineTest`."""

    records_per_id: Annotated[
        NotRequired[int], Param("Number of mock records to generate per ID", default=10)
    ]


class E2EPushPipelineTest(PushPipeline[PushTestParams]):
    """
    E2E test pipeline for PushPipeline feature.

    Each ID generates mock data and processes it independently.
    Tests per-ID source resolution, per-ID transformations, and shared destination.
    """

    name = "e2e_push_pipeline_test"
    rate_limit = 3000  # jobs per minute
    records_per_job = 1  # one job per pushed ID

    def define_source(self, runtime_params):
        pushed_records = runtime_params.get("pushed_records", [])
        records_per_id = runtime_params.get("records_per_id", 10)
        data = [
            {
                "id": f"{key}_record_{i}",
                "entity_id": key,
                "value": f"data_for_{key}_{i}",
                "index": i,
            }
            for key in pushed_records
            for i in range(records_per_id)
        ]
        return e2e_mock(data=data, batch_size=5)

    def define_destination(
        self, records: Records, runtime_params: PushTestParams
    ) -> BaseDestination:
        return e2e_http(body={"records": records})

    def define_transformations(
        self, records: Records, runtime_params: PushTestParams
    ) -> Transformations:
        return [
            id_pipeline_add_metadata(),
            id_pipeline_enrich(),
        ]


class PushBatchTestParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EPushBatchPipelineTest`."""

    records_per_id: Annotated[
        NotRequired[int], Param("Number of mock records to generate per ID", default=5)
    ]


class E2EPushBatchPipelineTest(PushPipeline[PushBatchTestParams]):
    """
    E2E test pipeline for records_per_job > 1.

    Uses records_per_job=2 so every source resolution receives 2 IDs at once.
    """

    name = "e2e_push_batch_pipeline_test"
    rate_limit = 3000  # jobs per minute
    records_per_job = 2

    def define_source(self, runtime_params):
        pushed_records = runtime_params.get("pushed_records", [])
        records_per_id = runtime_params.get("records_per_id", 5)
        data = [
            {
                "id": f"{key}_record_{i}",
                "entity_id": key,
                "batch_ids": pushed_records,
            }
            for key in pushed_records
            for i in range(records_per_id)
        ]
        return e2e_mock(data=data, batch_size=5)

    def define_destination(
        self, records: Records, runtime_params: PushBatchTestParams
    ) -> BaseDestination:
        return e2e_console(pretty_print=False, max_records_display=3)

    def define_transformations(
        self, records: Records, runtime_params: PushBatchTestParams
    ) -> Transformations:
        return [
            id_pipeline_add_metadata(),
            id_pipeline_enrich(),
        ]
