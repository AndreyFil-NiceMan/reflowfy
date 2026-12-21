"""Consume one manager-issued dispatch budget, then request claim-fenced refills."""

import time
from typing import Optional

import httpx

from reflowfy.core.api_auth import BUDGET_PATH, scheduler_token
from reflowfy.core.exceptions import PipelineError
from reflowfy.execution.record_rate import LEASE_MAX
from reflowfy.store.rate_budget import redeem
from reflowfy.store.token_bucket import Grant
from reflowfy.worker.job_stats import JobStats


class BudgetClient:
    def __init__(self, client: httpx.AsyncClient, stats: JobStats) -> None:
        self.client = client
        self.stats = stats

    async def __call__(self, key: str, want: int) -> Optional[Grant]:
        stats = self.stats
        count = redeem(stats.reservation, stats.saved_reservation, stats.revision)
        stats.reservation = None
        if count:
            stats.preallocated = count
            return Grant(count, stats.scheduled_rate / 60, revision=stats.revision)
        token = scheduler_token()
        response = await self.client.post(
            BUDGET_PATH,
            headers={"Authorization": f"Bearer {token}"} if token else {},
            json={
                "execution_id": stats.run_id,
                "job_id": stats.budget_job_id,
                "claim": stats.claim_token,
                "want": min(LEASE_MAX, want),
            },
        )
        if response.status_code == 409:
            return None
        if response.is_client_error and response.status_code not in (408, 429):
            raise PipelineError(
                f"Rate scheduler rejected the request (HTTP {response.status_code})"
            )
        response.raise_for_status()
        data = response.json()
        stats.revision = int(data["revision"])
        stats.scheduled_rate = float(data["rate"]) * 60
        stats.refills += 1
        return Grant(
            int(data["count"]),
            float(data["rate"]),
            float(data["remaining"]),
            time.monotonic(),
            stats.revision,
        )
