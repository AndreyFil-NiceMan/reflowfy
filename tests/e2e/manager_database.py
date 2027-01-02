"""What the manager does to its PostgreSQL, measured by the e2e and distributed suites."""

import uuid
from contextlib import contextmanager
from typing import Callable, Iterator, List

from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.orm import Session


def bucket_writes(engine: Engine) -> int:
    """How many times a token bucket was written, by any run, as Postgres counts it."""
    with engine.connect() as db:
        return db.execute(
            text("SELECT n_tup_upd FROM pg_stat_user_tables WHERE relname = 'rate_limit_state'")
        ).scalar_one()


@contextmanager
def noted_bucket_writes(engine: Engine) -> Iterator[Callable[[str], int]]:
    """Counts the writes to the token buckets of one run while other tests run theirs: a
    trigger notes each one. Yields the count of an execution's buckets."""
    name = f"bucket_writes_{uuid.uuid4().hex[:8]}"
    with engine.begin() as db:
        db.execute(text(f"CREATE TABLE {name} (bucket text)"))
        db.execute(
            text(
                f"CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN"
                f" INSERT INTO {name} VALUES (NEW.pipeline_name); RETURN NULL; END $$"
            )
        )
        db.execute(
            text(
                f"CREATE TRIGGER {name} AFTER UPDATE ON rate_limit_state"
                f" FOR EACH ROW EXECUTE FUNCTION {name}()"
            )
        )

    def of_run(execution_id: str) -> int:
        with engine.connect() as db:
            return db.execute(
                text(f"SELECT count(*) FROM {name} WHERE bucket LIKE :key"),
                {"key": f"%:{execution_id}%"},
            ).scalar_one()

    try:
        yield of_run
    finally:
        with engine.begin() as db:
            db.execute(text(f"DROP TRIGGER {name} ON rate_limit_state"))
            db.execute(text(f"DROP FUNCTION {name}()"))
            db.execute(text(f"DROP TABLE {name}"))


def queries_to_list(database_url: str, pipeline: str, limit: int) -> List[str]:
    """The statements ``GET /executions`` runs for ``limit`` executions of ``pipeline``: the
    route's own code, in this process, on the stack's database."""
    from reflowfy.contracts.run_list import RunFilters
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
                filters=RunFilters(pipelines=(pipeline,)),
                since=None,
                until=None,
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
