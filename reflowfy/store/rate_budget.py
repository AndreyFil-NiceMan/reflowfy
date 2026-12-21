"""Short-lived, single-claim record budgets carried by Kafka."""

import time
import uuid
from datetime import datetime
from typing import Optional


def version(changed: Optional[datetime]) -> int:
    return 0 if changed is None else (changed - datetime(1970, 1, 1)) // datetime.resolution


def reserve(count: int, revision: int, ttl: float = 1) -> str:
    # Fits jobs.claimed_by (64 characters). A claim atomically replaces this marker.
    expiry = int((time.time() + min(ttl, 60)) * 1000)
    return f"b:{uuid.uuid4().hex[:16]}:{revision}:{expiry}:{count}"


def redeem(marker: Optional[str], saved: Optional[str], revision: int) -> int:
    """Only the reservation persisted for this specific unstarted job can be spent."""
    if not marker or marker != saved or not marker.startswith("b:"):
        return 0
    _, _, epoch, expiry, count = marker.split(":")
    if int(epoch) != revision or int(expiry) <= time.time() * 1000:
        return 0
    return int(count)
