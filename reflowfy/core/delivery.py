"""Which job the records being sent belong to, for a destination that names what it writes.

Its ``metadata`` is the job's runtime params, and they hold no job id: a pipeline may have
a parameter of that name. The worker (and ``reflowfy test``) enters :func:`delivering`
around a job's send.
"""

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Generator, NamedTuple, Optional


class Delivery(NamedTuple):
    job_id: str
    #: Records of the job sent before these: not 0 only for one resumed after parking
    #: (``worker/parking.py``). It tells two of its slices apart when their records are equal.
    position: int = 0


_current: ContextVar[Optional[Delivery]] = ContextVar("reflowfy_delivery", default=None)


def current_delivery() -> Optional[Delivery]:
    """The delivery this runs in; None for a send outside a job."""
    return _current.get()


@contextmanager
def delivering(job_id: str, position: int = 0) -> Generator[None, None, None]:
    token = _current.set(Delivery(job_id, position))
    try:
        yield
    finally:
        _current.reset(token)
