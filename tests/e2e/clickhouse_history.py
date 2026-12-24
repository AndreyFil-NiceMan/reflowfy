"""Reading the e2e ClickHouse (``E2E_CLICKHOUSE_URL``, the tables `reflowfy analytics init`
made) from the tests: a query, and a wait for the sync to have copied what a test made."""

import json
import os
import time
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, Iterable, Iterator, List, Optional

import httpx
from sqlalchemy import create_engine, text

from tests.e2e.polling import POLL_INTERVAL

CLICKHOUSE_URL = os.getenv("E2E_CLICKHOUSE_URL", "http://localhost:8124")
CLICKHOUSE_PASSWORD = os.getenv("E2E_CLICKHOUSE_PASSWORD", "e2e")
DATABASE = "reflowfy"
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL") or os.getenv(
    "ELASTICSEARCH_URL", "http://localhost:9201"
)


def query(sql: str, **params: Any) -> List[Dict[str, Any]]:
    """Rows of ``sql`` (``{name:Type}`` placeholders bound from ``params``)."""
    response = httpx.post(
        CLICKHOUSE_URL,
        params={"default_format": "JSONEachRow", **{f"param_{k}": v for k, v in params.items()}},
        content=sql,
        auth=("default", CLICKHOUSE_PASSWORD),
        timeout=30,
    )
    assert response.status_code == 200, response.text
    return [json.loads(line) for line in response.text.splitlines() if line]


def wait_until_up(timeout: float = 120) -> None:
    """Until ClickHouse answers ``/ping`` (after a test started it again: it resets
    connections while it starts)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{CLICKHOUSE_URL}/ping", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"ClickHouse at {CLICKHOUSE_URL} did not come back")


def wait_until_copied(
    ids: Iterable[str],
    table: str = "executions",
    column: str = "execution_id",
    timeout: float = 60,
) -> None:
    """Until ``table`` in ClickHouse holds every one of ``ids`` (the sync copies an ended
    run within about a second: ``ANALYTICS_SYNC_INTERVAL_SECONDS`` is 1 in the e2e stack).
    """
    wanted = sorted(set(ids))
    deadline = time.time() + timeout
    found: List[str] = []
    while time.time() < deadline:
        found = sorted(
            str(r[column])
            for r in query(
                f"SELECT DISTINCT {column} FROM {DATABASE}.{table} "
                f"WHERE has({{ids:Array(String)}}, {column})",
                ids="[" + ",".join(f"'{i}'" for i in wanted) + "]",
            )
        )
        if found == wanted:
            return
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"not copied to {table}: {sorted(set(wanted) - set(found))}")


def wait_for_watermark(
    database_url: str, stream: str, at_least: datetime, timeout: float = 60
) -> None:
    """Until the sync's ``stream`` watermark (``analytics_sync_state``) is at or past
    ``at_least``: what the retention sweep's hold asks of a row. A row behind it is
    history or never will be (stamped before rows already copied); a row past it is held.
    """
    engine = create_engine(database_url)
    deadline = time.time() + timeout
    mark: Optional[datetime] = None
    try:
        while time.time() < deadline:
            with engine.connect() as connection:
                mark = connection.execute(
                    text("SELECT watermark_ts FROM analytics_sync_state WHERE stream = :s"),
                    {"s": stream},
                ).scalar_one_or_none()
            if mark is not None and mark >= at_least:
                return
            time.sleep(POLL_INTERVAL)
    finally:
        engine.dispose()
    raise AssertionError(f"the {stream} watermark ({mark}) did not reach {at_least}")


SYNC_STATE_COLUMNS = (
    "watermark_ts",
    "watermark_id",
    "pending_ids",
    "pending_to_ts",
    "pending_to_id",
    "pending_token",
)


@contextmanager
def sync_behind_by(database_url: str, hours: int) -> Iterator[None]:
    """As if the sync had copied nothing for ``hours``: every stream's watermark moved
    back that far and its pending batch dropped, so runs that ended since are not in
    ClickHouse as far as the manager knows. Use it with ClickHouse stopped (nothing is
    copied meanwhile). On exit the rows are put back as found, pending batch included:
    the sync goes on where it was, and does not copy every run since again."""
    from sqlalchemy.orm import Session

    from reflowfy.store.models import AnalyticsSyncState

    engine = create_engine(database_url)
    saved: Dict[str, Dict[str, Any]] = {}
    try:
        with Session(engine) as session:
            states = session.query(AnalyticsSyncState).filter(AnalyticsSyncState.stream != "lease")
            saved = {s.stream: {c: getattr(s, c) for c in SYNC_STATE_COLUMNS} for s in states}
            moved_to = session.execute(
                text("SELECT now() AT TIME ZONE 'utc' - make_interval(hours => :h)"),
                {"h": hours},
            ).scalar_one()
            for state in states:
                state.watermark_ts, state.watermark_id = moved_to, ""
                state.pending_ids = state.pending_to_ts = state.pending_to_id = None
                state.pending_token = None
            session.commit()
        yield
    finally:
        with Session(engine) as session:
            for state in session.query(AnalyticsSyncState).filter(
                AnalyticsSyncState.stream.in_(list(saved))
            ):
                for column, value in saved[state.stream].items():
                    setattr(state, column, value)
            session.commit()
        engine.dispose()


def shipped(event: str, since: str, timeout: float = 60) -> Dict[str, Any]:
    """The first ``event`` line the services shipped to Elasticsearch since ``since``."""
    body = {
        "query": {
            "bool": {
                "filter": [
                    {"match_phrase": {"event.action": event}},
                    {"range": {"@timestamp": {"gte": since}}},
                ]
            }
        },
        "size": 1,
    }
    deadline = time.time() + timeout
    while time.time() < deadline:
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        response = httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200 and response.json()["hits"]["hits"]:
            return dict(response.json()["hits"]["hits"][0]["_source"])
        time.sleep(1)
    raise AssertionError(f"no {event} line shipped since {since}")
