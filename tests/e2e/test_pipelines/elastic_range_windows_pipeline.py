"""
Elasticsearch range-window Test Pipeline.

``window_mode="range"`` cuts the index into value ranges of the first sort key and
each job opens its own PIT. Sorting by ``user_id`` — a random integer from 1 to 100
over the 500 seeded docs, so about five documents share every value — makes equal
values straddle the window boundaries, which is where a range window could lose or
repeat documents. Every doc must reach the mock webhook exactly once.

The params pick the index, the sort field and ``docs_per_job``, so the test also runs
it on a keyword field (windows planned by the scan) and on a skewed date index (the
histogram plan splits its dense bucket again).
"""

import os
from typing import Annotated, Any, Dict

from typing_extensions import NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    Transformations,
)
from reflowfy.destinations.api import api_destination
from tests.e2e.test_pipelines.sources import e2e_elastic

INDEX_NAME = "e2e-test-events"
MOCK_HTTP_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook")


class RangeWindowsParams(RuntimeParams, total=False):
    index: Annotated[NotRequired[str], Param("Index to read", default=INDEX_NAME)]
    sort_field: Annotated[NotRequired[str], Param("First sort key", default="user_id")]
    docs_per_job: Annotated[NotRequired[int], Param("Target docs per job", default=60)]
    order: Annotated[NotRequired[str], Param("Sort order: asc | desc", default="asc")]


class E2EElasticRangeWindowsPipeline(AbstractPipeline[RangeWindowsParams]):
    """E2E pipeline exercising window_mode="range" with heavily tied sort values."""

    name = "e2e_elastic_range_windows_test"
    rate_limit = 6000  # jobs per minute

    def define_source(self, runtime_params: RangeWindowsParams):
        query: Dict[str, Any] = {
            "query": {"match_all": {}},
            "sort": [
                {runtime_params.get("sort_field", "user_id"): runtime_params.get("order", "asc")}
            ],
        }
        return e2e_elastic(
            index=runtime_params.get("index", INDEX_NAME),
            base_query=query,
            size=40,
            docs_per_job=runtime_params.get("docs_per_job", 60),
            window_mode="range",
        )

    def define_destination(
        self, records: Records, runtime_params: RangeWindowsParams
    ) -> BaseDestination:
        return api_destination(
            url=MOCK_HTTP_URL,
            method="POST",
            auth_type="bearer",
            auth_token="test-webhook-token",
            health_check_enabled=False,
            body={"records": records},
        )

    def define_transformations(
        self, records: Records, runtime_params: RangeWindowsParams
    ) -> Transformations:
        return []
