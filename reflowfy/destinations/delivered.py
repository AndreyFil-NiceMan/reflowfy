"""Which records of one send are already written, so a retry does not write them again.

A destination's send and its retries (``BaseDestination._send_retrying``) share one
set of positions in the records list. A destination that writes record by record
(per-record API requests, Kafka messages) marks each one as it is acknowledged and,
on a retry, sends only the rest. Outside a retrying send nothing is tracked.
"""

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Generator, List, Optional, Set

from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

_written: ContextVar[Optional[Set[int]]] = ContextVar("reflowfy_records_written", default=None)


@contextmanager
def one_send() -> Generator[None, None, None]:
    """One send and its retries: a record written in it is not written again."""
    token = _written.set(set())
    try:
        yield
    finally:
        _written.reset(token)


def mark_written(position: int) -> None:
    """Record that the record at ``position`` was acknowledged."""
    written = _written.get()
    if written is not None:
        written.add(position)


def still_to_send(total: int, destination: str) -> List[int]:
    """Positions of the ``total`` records not yet written in this send, in order.

    Logs ``destination_retry_resumed`` when a retry leaves some out.
    """
    written = _written.get()
    if not written:
        return list(range(total))
    rest = [position for position in range(total) if position not in written]
    logger.info(
        "%s retry sends %d of %d records (%d already written)",
        destination,
        len(rest),
        total,
        total - len(rest),
        extra={
            "event": "destination_retry_resumed",
            "destination": destination,
            "records_resent": len(rest),
            "records_already_written": total - len(rest),
        },
    )
    return rest
