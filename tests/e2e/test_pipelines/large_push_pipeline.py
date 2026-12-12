"""E2E pipeline for a large push run (tests/e2e/test_large_push.py).

Every job POSTs what it saw — its record count, its first id, its batch number and the
plan's ``total_batches`` — to the mock API's ``/gaps/{run}/large_push``, so the test can
check that every record arrived once and that ``total_batches`` (added to each job's
message when it is sent, no longer written into every saved job) is right.

``fail_first=N`` makes the mock answer the first N requests with a 503, and the
destination does not retry, so the first N jobs fail: ``/retry-failed`` then re-runs them
on a new dispatch loop, which has to read the plan's batch count itself.

``E2ELargePushHooked`` adds an end-of-run hook: its execution keeps the pushed records
(``executions.pushed_records``) and the hook reports what it got to ``…/large_push_hook``.
The plain pipeline's execution stores only their count.
"""

import os

import httpx
from typing import Any, Dict, List

from typing_extensions import NotRequired

from reflowfy import (
    ExecutionSummary,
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


class E2ELargePushHooked(E2ELargePush):
    name = "e2e_large_push_hooked"

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: LargePushParams
    ) -> None:
        records: List[Dict[str, Any]] = runtime_params.get("records") or []
        httpx.post(
            f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'none')}/large_push_hook",
            json={"count": len(records), "ids": [r.get("id") for r in records[:3]]},
            timeout=10,
        ).raise_for_status()
