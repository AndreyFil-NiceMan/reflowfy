"""Hold a worker's refused claim open, so a test can act before its next statement.

A job of a paused execution is refused by the claim's UPDATE and handed back by a second
statement. What another request commits between the two (a ``/resume``) used to strand the
job, and by timing alone a test hardly ever lands there. A statement trigger on ``jobs``
makes the refused claim wait for an advisory lock this module holds.
"""

import random
import time
from contextlib import contextmanager
from typing import Callable, Iterator

from sqlalchemy import create_engine, text

LOCK_CLASS = 737301  # any number of ours; the second half of the key is the test's own


@contextmanager
def refused_claims_held(
    database_url: str, run: str, *, local: bool = False
) -> Iterator[Callable[[float], bool]]:
    """Refused claims wait at their first statement while the execution whose runtime
    parameter ``run`` is ``run`` is paused. Yields ``wait(timeout)``, which returns True
    once a claim waits. With ``local`` (the dispatch loop claims the jobs) it returns False
    when the loop saw the pause before it claimed another job, as on a busy manager, slow
    to pause: start another run then. Leaving the block lets every claim go on."""
    assert "'" not in run  # DDL takes no bound values
    key = random.randrange(1, 2**31)
    name = f"e2e_hold_claim_{key}"
    engine = create_engine(database_url, isolation_level="AUTOCOMMIT")
    waiting = text(
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
        f"AND classid = {LOCK_CLASS} AND objid = {key}"
    )

    # The loop gives its lease back when it stops: not while a claim of its job waits.
    stopped = text(
        "SELECT count(*) FROM executions WHERE state = 'paused' AND driver_id IS NULL "
        "AND runtime_params->>'run' = :run"
    )

    def wait(timeout: float = 60) -> bool:
        deadline = time.monotonic() + timeout
        while not db.execute(waiting).scalar_one():
            if local and db.execute(stopped, {"run": run}).scalar_one():
                return False
            assert time.monotonic() < deadline, f"no claim was refused within {timeout}s"
            time.sleep(0.05)
        return True

    with engine.connect() as db:
        db.execute(text(f"SELECT pg_advisory_lock({LOCK_CLASS}, {key})"))
        try:
            # A refused claim is the claim's UPDATE (the one that counts an attempt) that
            # changed no row; a statement trigger fires for it all the same.
            db.execute(text(f"""
                CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  IF current_query() LIKE '%attempts=(jobs.attempts%'
                     AND NOT EXISTS (SELECT 1 FROM changed)
                     AND EXISTS (SELECT 1 FROM executions WHERE state = 'paused'
                                 AND runtime_params->>'run' = '{run}') THEN
                    PERFORM pg_advisory_xact_lock_shared({LOCK_CLASS}, {key});
                  END IF;
                  RETURN NULL;
                END $$"""))
            db.execute(
                text(
                    f"CREATE TRIGGER {name} AFTER UPDATE ON jobs REFERENCING NEW TABLE AS changed "
                    f"FOR EACH STATEMENT EXECUTE FUNCTION {name}()"
                )
            )
            yield wait
        finally:
            db.execute(text(f"SELECT pg_advisory_unlock({LOCK_CLASS}, {key})"))
            db.execute(text(f"DROP FUNCTION IF EXISTS {name}() CASCADE"))
    engine.dispose()
