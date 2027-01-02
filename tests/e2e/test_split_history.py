"""The sync on a ``CLICKHOUSE_URL`` that reaches two real ClickHouse servers
(``two_clickhouses``). It runs in this process, on a Postgres database of the test's own: the
stack's manager copies to the stack's server, and holds the lease of its database."""

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, List

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.analytics import schema
from reflowfy.analytics.client import connect
from reflowfy.analytics.settings import AnalyticsSettings
from reflowfy.reflow_manager import analytics_sync
from reflowfy.reflow_manager.analytics_sync import AnalyticsSync
from reflowfy.store.models import Base, Execution
from tests.e2e.clickhouse_history import CLICKHOUSE_PASSWORD
from tests.e2e.test_reflow_manager import DATABASE_URL
from tests.e2e.two_clickhouses import split_address


@pytest.fixture
def sessions(check_reflow_manager: Any) -> Iterator["sessionmaker[Session]"]:
    """Sessions on a new Postgres database of the stack's server."""
    name = f"split_{uuid.uuid4().hex[:8]}"
    server = create_engine(DATABASE_URL, isolation_level="AUTOCOMMIT")
    with server.connect() as connection:
        connection.execute(text(f"CREATE DATABASE {name}"))
    engine = create_engine(make_url(DATABASE_URL).set(database=name))
    try:
        Base.metadata.create_all(engine)
        yield sessionmaker(engine)
    finally:
        engine.dispose()
        with server.connect() as connection:
            connection.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))
        server.dispose()


def _ended(sessions: "sessionmaker[Session]", run: str) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    with sessions() as db:
        db.add(
            Execution(
                execution_id=run,
                pipeline_name="split",
                state="completed",
                total_jobs=0,
                created_at=now - timedelta(seconds=1),
                completed_at=now,
                triggered_by="api",
                runtime_params={},
            )
        )
        db.commit()


def test_nothing_is_copied_to_an_address_that_reaches_two_servers(
    sessions: "sessionmaker[Session]", monkeypatch: Any, caplog: Any
) -> None:
    caplog.set_level(logging.INFO, logger=analytics_sync.__name__)
    monkeypatch.setattr(analytics_sync, "FAILURE_LOG_SECONDS", 0)  # every failure is logged
    database = f"split_{uuid.uuid4().hex[:8]}"
    with split_address() as (balancer, servers):

        def settings(url: str) -> AnalyticsSettings:
            return AnalyticsSettings(
                enabled=True,
                url=url,
                password=CLICKHOUSE_PASSWORD,
                database=database,
            )

        clients = [connect(settings(url)) for url in servers]

        def copied() -> List[List[str]]:
            """The runs each of the two servers holds."""
            sql = f"SELECT execution_id FROM {database}.executions ORDER BY execution_id"
            return [[str(row[0]) for row in client.query_rows(sql, {})] for client in clients]

        def problem() -> Any:
            with sessions() as db:
                status = analytics_sync.sync_status(db, settings(balancer.url))
                assert analytics_sync.address_split(db) == (
                    status["last_error_type"] == "HistorySplit"
                )
                return status["last_error_type"]

        try:
            for client, url in zip(clients, servers):
                schema.init(client, settings(url))
            sync = AnalyticsSync(settings(balancer.url), session_factory=sessions, owner="split")

            _ended(sessions, "first")
            sync.tick()
            assert (copied(), problem()) == ([[], []], "HistorySplit")
            assert "reaches ClickHouse servers that do not hold the same rows" in caplog.text

            # A look that cannot finish does not clear it. The client's own connection is let in.
            balancer.restart(servers, refused=range(1, 100))
            sync.tick()
            assert (copied(), problem()) == ([[], []], "HistorySplit")
            assert "a look since could not finish" in caplog.text

            balancer.restart(servers[1:])  # the address is mended: one server
            sync.tick()
            assert (copied(), problem()) == ([[], ["first"]], None)

            # Split again while it copies: seen at the next look, before anything is sent.
            monkeypatch.setattr(analytics_sync, "SPLIT_LOOK_SECONDS", 0)
            balancer.restart(servers)
            _ended(sessions, "second")
            sync.tick()
            assert (copied(), problem()) == ([[], ["first"]], "HistorySplit")

            # Never seen split, an address that could not be checked is not called so.
            balancer.restart(servers, refused=range(1, 100))
            AnalyticsSync(settings(balancer.url), session_factory=sessions, owner="split").tick()
            assert "analytics_split_unchecked" in [getattr(r, "event", "") for r in caplog.records]
            assert problem() not in (None, "HistorySplit")
        finally:
            for client in clients:
                client.command(f"DROP DATABASE IF EXISTS {database}")
                client.close()
