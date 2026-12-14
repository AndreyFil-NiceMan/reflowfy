"""Data the cov_a CLI tests read: an Elasticsearch index and a Postgres table of their own.

Created by the tests themselves, so they do not depend on the stack's seed data, which
other suites reset. Idempotent and never dropped: test modules running side by side
(xdist) may seed at the same time, and the data is the same every time.
"""

import httpx
from sqlalchemy import create_engine, text

from tests.e2e.cli.conftest import ELASTICSEARCH, SQL

ES_INDEX = "cov_a_docs"
ES_DOCS = 60
SQL_TABLE = "cov_a_events"
SQL_ROWS = 40


def seed_elasticsearch() -> None:
    """``cov_a_docs``: seq 1..60, group = seq % 3 (keyword), refreshed."""
    with httpx.Client(base_url=ELASTICSEARCH, timeout=30) as es:
        count = es.get(f"/{ES_INDEX}/_count")
        if count.status_code == 200 and count.json()["count"] == ES_DOCS:
            return
        created = es.put(
            f"/{ES_INDEX}",
            json={
                "settings": {"number_of_shards": 2, "number_of_replicas": 0},
                "mappings": {
                    "properties": {
                        "seq": {"type": "integer"},
                        "group": {"type": "keyword"},
                        "email": {"type": "keyword"},
                    }
                },
            },
        )
        if created.status_code != 200 and "resource_already_exists" not in created.text:
            created.raise_for_status()
        lines = []
        for seq in range(1, ES_DOCS + 1):
            lines.append(f'{{"index": {{"_id": "{seq}"}}}}')
            lines.append(
                f'{{"seq": {seq}, "group": "g{seq % 3}", "email": "user{seq}@example.com"}}'
            )
        bulk = es.post(
            f"/{ES_INDEX}/_bulk?refresh=true",
            content="\n".join(lines) + "\n",
            headers={"Content-Type": "application/x-ndjson"},
        )
        bulk.raise_for_status()
        assert not bulk.json()["errors"], bulk.text


def seed_sql() -> None:
    """``cov_a_events``: id 1..40, kind 'a' (odd) / 'b' (even), created on day id."""
    engine = create_engine(SQL)
    try:
        with engine.begin() as conn:
            # One seeder at a time, across processes (CREATE TABLE IF NOT EXISTS races).
            conn.execute(text("SELECT pg_advisory_xact_lock(7461001)"))
            conn.execute(
                text(
                    f"CREATE TABLE IF NOT EXISTS {SQL_TABLE} (id INTEGER PRIMARY KEY, "
                    "kind TEXT NOT NULL, amount INTEGER NOT NULL, created TIMESTAMP NOT NULL)"
                )
            )
            conn.execute(
                text(
                    f"INSERT INTO {SQL_TABLE} (id, kind, amount, created) "
                    "SELECT i, CASE WHEN i % 2 = 1 THEN 'a' ELSE 'b' END, i * 10, "
                    "TIMESTAMP '2026-01-01' + (i || ' days')::interval "
                    f"FROM generate_series(1, {SQL_ROWS}) AS i ON CONFLICT (id) DO NOTHING"
                )
            )
    finally:
        engine.dispose()
