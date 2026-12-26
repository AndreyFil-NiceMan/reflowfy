"""Which records of one send are already written, so a retry does not write them again.

A destination's send and its retries (``BaseDestination._send_retrying``) share one
set of positions in the records list. A destination that writes record by record
(per-record API requests, Kafka messages) marks each one as it is acknowledged and,
on a retry, sends only the rest. Outside a retrying send nothing is tracked.

The positions belong to the destination whose retrying send opened the scope. Another
destination sending inside it (a custom destination whose ``send`` writes through a
Kafka and then an API destination) neither reads nor marks them: its records list is
not the same list, and the second write used to find every position marked by the
first and send nothing.
"""

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Generator, List, Optional, Set, Tuple

from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

_written: ContextVar[Optional[Tuple[object, Set[int]]]] = ContextVar(
    "reflowfy_records_written", default=None
)


@contextmanager
def one_send(owner: object) -> Generator[Set[int], None, None]:
    """One send of ``owner`` and its retries: a record written in it is not written again.

    Yields the positions marked so far.
    """
    written: Set[int] = set()
    token = _written.set((owner, written))
    try:
        yield written
    finally:
        _written.reset(token)


def _positions(owner: object) -> Optional[Set[int]]:
    scope = _written.get()
    if scope is None or scope[0] is not owner:
        return None
    return scope[1]


def in_one_send(owner: object) -> bool:
    """Whether this runs inside ``owner``'s retrying send, not a bare ``send()``."""
    return _positions(owner) is not None


def mark_written(owner: object, position: int) -> None:
    """Record that ``owner`` had the record at ``position`` acknowledged."""
    written = _positions(owner)
    if written is not None:
        written.add(position)


def still_to_send(owner: object, total: int, destination: str) -> List[int]:
    """Positions of the ``total`` records ``owner`` has not yet written in this send.

    Logs ``destination_retry_resumed`` when a retry leaves some out.
    """
    written = _positions(owner)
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
