"""The lease on an execution's row: what its owner is called, and when it is stale.

``executions.driver_id`` names who drives, plans or recovers the run, and
``driver_heartbeat_at`` says when it last said so, by the database's clock: managers
compare each other's heartbeats, and one whose own clock ran ahead by more than the lease
took every live run over.
"""

import os
import socket
import uuid

from sqlalchemy import or_
from sqlalchemy.sql.elements import ColumnElement

from reflowfy.store.db_clock import utc_in
from reflowfy.store.models import Execution

# What each role's owner starts with. Managers of two versions run side by side during an
# upgrade and free each other's leases by these names, so they never change.
_PREFIXES = {"dispatch": "", "plan": "plan:", "recover": "recover:"}


def new_owner(role: str) -> str:
    """A name for a new holder of ``role`` in this process: ``<prefix><host>:<pid>:<random>``."""
    return f"{_PREFIXES[role]}{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def held_on_host(hostname: str) -> ColumnElement[bool]:
    """The lease belongs to a process on ``hostname``, whatever its role."""
    return or_(
        *(Execution.driver_id.like(f"{prefix}{hostname}:%") for prefix in _PREFIXES.values())
    )


def heartbeat_stale(lease_seconds: float) -> ColumnElement[bool]:
    """The holder has not renewed its lease for ``lease_seconds``."""
    return Execution.driver_heartbeat_at < utc_in(-lease_seconds)
