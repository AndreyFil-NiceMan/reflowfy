"""Stand-ins for the manager's parts, shared by the tests of its run path."""

from typing import Any

from sqlalchemy import Engine, event
from sqlalchemy.orm import Session

from reflowfy.reflow_manager.dispatcher import BaseDispatcher
from reflowfy.reflow_manager.rate_limiter import RateLimiter


class FakeDispatcher(BaseDispatcher):
    """A dispatcher that sends nothing, with the real rate limiter. Override
    ``dispatch_jobs_batch`` to play the workers."""

    mode = "distributed"

    def __init__(self, db: Session) -> None:
        super().__init__(RateLimiter(db))
        self.db = db

    async def dispatch_jobs_batch(self, jobs: Any, pipeline_name: str, *_: Any, **__: Any) -> int:
        return 0

    async def close(self) -> None:
        pass


def with_real_savepoints(engine: Engine) -> Engine:
    """sqlite3 opens no transaction for a savepoint, so its release was a commit."""

    @event.listens_for(engine, "begin")
    def begin(connection: Any) -> None:
        if not connection.connection.driver_connection.in_transaction:
            connection.exec_driver_sql("BEGIN")

    return engine
