"""Consume one manager-issued dispatch budget, then request claim-fenced refills."""

import time
from typing import Optional

import httpx

from reflowfy.core.api_auth import BUDGET_PATH, scheduler_token
from reflowfy.core.exceptions import PipelineError
from reflowfy.execution.record_rate import LEASE_MAX
from reflowfy.store.rate_budget import redeem
from reflowfy.store.token_bucket import Grant


class JobBudget:
    """One delivery's record-rate budget from the manager's rate scheduler: what came with
    its message, what its claim read, and what it asked for since."""

    def __init__(self, execution_id: str, job_id: str, reservation: Optional[str] = None) -> None:
        self.execution_id = execution_id
        self.job_id = job_id
        self.reservation = reservation
        self.saved_reservation: Optional[str] = None
        self.rate = 0.0  # records/min; 0: no limit now
        self.revision = 0
        self.preallocated = 0
        self.refills = 0


class BudgetClient:
    def __init__(
        self, client: httpx.AsyncClient, budget: JobBudget, claim_token: Optional[str]
    ) -> None:
        self.client = client
        self.budget = budget
        self.claim_token = claim_token

    async def __call__(self, key: str, want: int) -> Optional[Grant]:
        budget = self.budget
        count = redeem(budget.reservation, budget.saved_reservation, budget.revision)
        budget.reservation = None
        if count:
            budget.preallocated = count
            return Grant(count, budget.rate / 60, revision=budget.revision)
        token = scheduler_token()
        response = await self.client.post(
            BUDGET_PATH,
            headers={"Authorization": f"Bearer {token}"} if token else {},
            json={
                "execution_id": budget.execution_id,
                "job_id": budget.job_id,
                "claim": self.claim_token,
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
        budget.revision = int(data["revision"])
        budget.rate = float(data["rate"]) * 60
        budget.refills += 1
        return Grant(
            int(data["count"]),
            float(data["rate"]),
            float(data["remaining"]),
            time.monotonic(),
            budget.revision,
        )
