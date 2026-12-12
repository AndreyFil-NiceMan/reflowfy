"""E2E pipeline for a large push run (tests/e2e/test_large_push.py).

Every job POSTs what it saw — its record count, its first id, its batch number and the
plan's ``total_batches`` — to the mock API's ``/gaps/{run}/large_push``, so the test can
check that every record arrived once and that ``total_batches`` (added to each job's
message when it is sent, no longer written into every saved job) is right.

``fail_first=N`` makes the mock answer the first N requests with a 503, and the
destination does not retry, so the first N jobs fail: ``/retry-failed`` then re-runs them
on a new dispatch loop, which has to read the plan's batch count itself.
"""

import os
from typing import Any, Dict, List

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


class LargePushParams(RuntimeParams, total=False):
    """``run``: the test's key for the mock's per-run log; ``fail_first``: see above."""

    run: NotRequired[str]
    fail_first: NotRequired[int]


class E2ELargePush(PushPipeline[LargePushParams]):
    name = "e2e_large_push"
    records_per_job = 20  # 30 000 records: 1 500 jobs, over two checkpoint batches

    def define_transformations(
        self, records: Records, runtime_params: LargePushParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: LargePushParams) -> Any:
        ids: List[Any] = [r.get("id") for r in records]
        query: Dict[str, str] = {}
        if runtime_params.get("fail_first"):
            query["fail_first"] = str(runtime_params.get("fail_first"))
        return api_destination(
            url=f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'none')}/large_push",
            params=query or None,
            body={
                "count": len(records),
                "first": ids[0] if ids else None,
                "batch_number": runtime_params.get("batch_number"),
                "total_batches": runtime_params.get("total_batches"),
            },
            retry_config=RetryConfig(max_attempts=1),
        )
