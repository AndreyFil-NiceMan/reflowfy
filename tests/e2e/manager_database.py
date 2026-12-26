"""What the manager does to its PostgreSQL, measured by the e2e and distributed suites."""

from typing import List

from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.orm import Session


def bucket_writes(engine: Engine) -> int:
    """How many times a token bucket was written, by any run, as Postgres counts it."""
    with engine.connect() as db:
        return db.execute(
            text("SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'rate_limit_state'")
        ).scalar_one()


def queries_to_list(database_url: str, pipeline: str, limit: int) -> List[str]:
    """The statements ``GET /executions`` runs for ``limit`` executions of ``pipeline``: the
    route's own code, in this process, on the stack's database."""
    from reflowfy.reflow_manager import app as manager_app
    from reflowfy.reflow_manager.factory import make_manager

    statements: List[str] = []
    engine = create_engine(database_url)
    event.listen(
        engine, "before_cursor_execute", lambda c, cur, sql, p, ctx, many: statements.append(sql)
    )
    try:
        with Session(engine) as db:
            manager = make_manager(db)
            statements.clear()
            rows = manager_app.list_executions(
                pipeline=pipeline,
                state=None,
                triggered_by=None,
                since=None,
                until=None,
                active_since=None,
                limit=limit,
                offset=0,
                before=None,
                latest=False,
                manager=manager,
            )
        assert len(rows) == limit
        return statements
    finally:
        engine.dispose()
