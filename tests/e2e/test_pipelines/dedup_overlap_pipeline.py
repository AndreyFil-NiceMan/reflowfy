"""E2E pipeline for runs that overlap while the first one is still sending.

One job of ids ``first`` to ``last``, sent by a destination that waits ``hold_s`` seconds
and then POSTs them to the mock API's ``/gaps/<run>/overlap`` log, or fails when ``fail`` is
set. ``hold_s`` and ``fail`` are kept out of the destination's identity, so two runs with
the same ``run`` key carry the same records to the same place.
"""

import asyncio
import os
from typing import Any, Dict, Iterable, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    PermanentDestinationError,
    RuntimeParams,
    Transformations,
    job,
)

MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook").removesuffix("/webhook")


class DedupOverlapParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]
    first: Annotated[NotRequired[int], Param("First id", default=1)]
    last: Annotated[NotRequired[int], Param("Last id", default=4)]
    hold_s: Annotated[NotRequired[float], Param("Seconds the send takes", default=0.0)]
    fail: Annotated[NotRequired[bool], Param("Fail instead of sending", default=False)]


class HeldPost(BaseDestination):
    """Holds, then sends everything in one request, or nothing."""

    def __init__(self, url: str, hold_s: float, fail: bool) -> None:
        super().__init__({"url": url})
        self.hold_s, self.fail = hold_s, fail

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        await asyncio.sleep(self.hold_s)
        if self.fail:
            raise PermanentDestinationError("held_post", "injected failure")
        async with httpx.AsyncClient(timeout=30) as client:
            (await client.post(self.config["url"], json={"records": records})).raise_for_status()

    async def health_check(self) -> bool:
        return True


class E2EDedupOverlapPipeline(AbstractPipeline[DedupOverlapParams]):
    """Overlapping runs, each record sent once whichever run fails."""

    name = "e2e_dedup_overlap"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: DedupOverlapParams) -> Iterable[Any]:
        ids = range(runtime_params.get("first", 1), runtime_params.get("last", 4) + 1)
        yield job([{"id": i} for i in ids])

    def define_transformations(
        self, records: List[Any], runtime_params: DedupOverlapParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: List[Any], runtime_params: DedupOverlapParams
    ) -> BaseDestination:
        return HeldPost(
            f"{MOCK_BASE}/gaps/{runtime_params['run']}/overlap",
            runtime_params.get("hold_s", 0.0),
            runtime_params.get("fail", False),
        )
