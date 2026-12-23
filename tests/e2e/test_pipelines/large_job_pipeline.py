"""E2E pipeline for a job of several MB (tests/e2e/test_large_job_messages.py).

A push run whose records are large. Each job POSTs its records' ids and the characters
it got to the mock's ``/gaps/{run}/large_job``. ``fail_first=N`` makes the mock refuse
the first N requests; the destination does not retry, so those jobs fail.
"""

import os
from typing import Any, Dict

from typing_extensions import NotRequired

from reflowfy import (
    PushPipeline,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    api_destination,
)

MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]


class LargeJobParams(RuntimeParams, total=False):
    run: NotRequired[str]
    fail_first: NotRequired[int]


class E2ELargeJob(PushPipeline[LargeJobParams]):
    name = "e2e_large_job"
    records_per_job = 50

    def define_transformations(
        self, records: Records, runtime_params: LargeJobParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: LargeJobParams) -> Any:
        query: Dict[str, str] = {}
        if runtime_params.get("fail_first"):
            query["fail_first"] = str(runtime_params.get("fail_first"))
        return api_destination(
            url=f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'none')}/large_job",
            params=query or None,
            body={
                "ids": [r["id"] for r in records],
                "chars": sum(len(r["pad"]) for r in records),
                "total_batches": runtime_params.get("total_batches"),
            },
            retry_config=RetryConfig(max_attempts=1),
        )
