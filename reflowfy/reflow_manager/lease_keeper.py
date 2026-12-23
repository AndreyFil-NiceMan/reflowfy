"""Renewing an execution's lease from a thread, while its owner is busy."""

import logging
import threading
from typing import Any, Optional, Set

from sqlalchemy.orm import Session

from reflowfy.reflow_manager.execution import ExecutionManager

logger = logging.getLogger(__name__)

RENEW_SECONDS = 10.0

# Executions this process is planning right now. Nobody here fails one of them however old
# its lease looks: it goes stale while the database is unreachable.
live_plans: Set[str] = set()


def renew_every(lease_seconds: float, longest: float = RENEW_SECONDS) -> float:
    """Seconds between renewals: at least three in one lease."""
    return min(longest, lease_seconds / 3)


class LeaseKeeper:
    """Keeps ``owner``'s lease on one execution fresh until :meth:`stop`.

    From a thread with sessions of its own: planning blocks its thread for as long as the
    source enumerates, and the local dispatch loop runs one job at a time for as long as
    the job takes. A lease that went stale meanwhile let another loop take the run over
    and run the same job beside it.
    """

    label = "Dispatch lease"
    error_event = "driver_heartbeat_error"

    def __init__(
        self, bind: Any, execution_id: str, owner: str, interval: float = RENEW_SECONDS
    ) -> None:
        self._bind = bind
        self._execution_id = execution_id
        self._owner = owner
        self._interval = interval
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Start renewing (once: a caller that retries may ask again)."""
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._beat, name=f"lease-{self._execution_id[:8]}", daemon=True
        )
        self._thread.start()

    def _renew(self, manager: ExecutionManager) -> None:
        manager.heartbeat_driver(self._execution_id, self._owner)

    def _beat(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                with Session(bind=self._bind) as session:
                    self._renew(ExecutionManager(session))
            except Exception:
                logger.warning(
                    "%s heartbeat failed; will retry",
                    self.label,
                    exc_info=True,
                    extra={"event": self.error_event, "execution_id": self._execution_id},
                )

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
