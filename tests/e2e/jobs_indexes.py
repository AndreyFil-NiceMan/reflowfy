"""The dispatch loop's indexes on ``jobs``, on a deployment from before them (local and
distributed): the manager that starts next builds them."""

import time
from typing import Any, Callable, Dict

from reflowfy.reflow_manager.database import INDEXES

NAMES = [name for name in INDEXES if name.startswith("ix_jobs_")]


def _valid(engine: Any) -> Dict[str, str]:
    """The definition of each of them that is there and valid."""
    from sqlalchemy import text

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT c.relname, pg_get_indexdef(i.indexrelid) FROM pg_class c"
                " JOIN pg_index i ON i.indexrelid = c.oid"
                " WHERE i.indisvalid AND c.relname = ANY(:names)"
            ),
            {"names": NAMES},
        )
        return {name: definition for name, definition in rows}


def _all_valid(engine: Any, within: float = 60.0) -> Dict[str, str]:
    deadline = time.monotonic() + within
    while len(found := _valid(engine)) < len(NAMES):
        assert time.monotonic() < deadline, f"not built: {sorted(set(NAMES) - set(found))}"
        time.sleep(0.5)
    return found


def assert_the_next_manager_builds_them(engine: Any, restart_manager: Callable[[], None]) -> None:
    """Drops them, as an upgrade finds the table, and starts a manager: they are all there
    again, defined as on a new table."""
    from sqlalchemy import text

    assert len(NAMES) == 5
    before = _all_valid(engine)
    with engine.begin() as conn:
        for name in NAMES:
            conn.execute(text(f"DROP INDEX {name}"))
    assert _valid(engine) == {}
    restart_manager()
    assert _all_valid(engine) == before
