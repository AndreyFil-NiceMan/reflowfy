"""Built-in sources over Kafka and real workers: planned by the manager, fetched by workers.

Every id the source returns must reach the sink exactly once, so each case checks the
plan (how many jobs) and the workers' fetch of every slice against the real service:
Elasticsearch (sliced scroll, search_after, composite pages, descending range windows),
Postgres (id-range windows over bound values) and the stack's mock API (per-ID POST with
a templated or raw body, batch modes, failures). Plus user sources whose config cannot
reach a worker, refused at planning.
"""

import os
import uuid
from typing import Any, Callable, Dict, Iterable, Iterator

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once, job_states

PIPELINE = "dist_cov_a_sources"
ES_URL = os.getenv("E2E_DIST_ES_URL", "http://localhost:9201")
ES_INTERNAL_URL = os.getenv("E2E_DIST_ES_INTERNAL_URL", "http://es:9200")
DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
MOCK_API_URL = os.getenv("E2E_DIST_MOCK_API_URL", "http://localhost:8092")
MOCK_API_INTERNAL_URL = os.getenv(
    "E2E_DIST_MOCK_API_INTERNAL_URL", "http://reflofy-e2e-mock-api:8092"
)
# One index and table per test process (the suite runs under xdist).
SUFFIX = uuid.uuid4().hex[:8]
INDEX = f"cov_a_dist_docs_{SUFFIX}"
TABLE = f"cov_a_dist_events_{SUFFIX}"

Params = Callable[..., Dict[str, Any]]


def _reachable(url: str) -> bool:
    try:
        httpx.get(url, timeout=5)
    except httpx.HTTPError:
        return False
    return True


@pytest.fixture(scope="module")
def es_index() -> Iterator[None]:
    """``cov_a_dist_docs``: seq 1..300, group g0..g2."""
    if os.getenv("E2E_DIST_ES") != "1":
        pytest.skip("set E2E_DIST_ES=1 (needs Elasticsearch)")
    with httpx.Client(base_url=ES_URL, timeout=60) as es:
        es.delete(f"/{INDEX}")
        es.put(
            f"/{INDEX}",
            json={
                "settings": {"number_of_shards": 2, "number_of_replicas": 0},
                "mappings": {
                    "properties": {"seq": {"type": "integer"}, "group": {"type": "keyword"}}
                },
            },
        ).raise_for_status()
        lines = []
        for seq in range(1, 301):
            lines += [
                f'{{"index": {{"_id": "{seq}"}}}}',
                f'{{"seq": {seq}, "group": "g{seq % 3}"}}',
            ]
        es.post(
            f"/{INDEX}/_bulk?refresh=true",
            content="\n".join(lines) + "\n",
            headers={"Content-Type": "application/x-ndjson"},
        ).raise_for_status()
    yield
    httpx.delete(f"{ES_URL}/{INDEX}", timeout=30)


@pytest.fixture(scope="module")
def sql_table() -> Iterator[None]:
    """``cov_a_dist_events``: id 1..120, kind a (odd) / b (even)."""
    if not DATABASE_URL:
        pytest.skip("set E2E_DIST_DATABASE_URL (the deployment's Postgres as the tests reach it)")
    from sqlalchemy import create_engine, text

    engine = create_engine(DATABASE_URL)
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {TABLE}"))
        conn.execute(text(f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, kind TEXT NOT NULL)"))
        conn.execute(
            text(
                f"INSERT INTO {TABLE} SELECT i, CASE WHEN i % 2 = 1 THEN 'a' ELSE 'b' END "
                "FROM generate_series(1, 120) AS i"
            )
        )
    yield
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {TABLE}"))
    engine.dispose()


@pytest.fixture(scope="module")
def mock_api() -> None:
    if not _reachable(f"{MOCK_API_URL}/health"):
        pytest.skip(f"no mock API at {MOCK_API_URL} (E2E_DIST_MOCK_API_URL)")


def delivered(
    manager: Manager, sink: Sink, channel: str, params: Dict[str, Any], expected: Iterable[Any]
) -> Dict[str, Any]:
    execution = manager.run(PIPELINE, params)
    stats = manager.wait(execution, timeout=300)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, expected)
    assert job_states(manager, execution) == {"completed": stats["total_jobs"]}
    return stats


@pytest.mark.needs_es
@pytest.mark.parametrize(
    "case,jobs,expected",
    [
        ("scroll", 1, range(1, 301)),
        ("slices", 3, range(1, 301)),
        ("search_after", 1, range(101, 301)),
        ("composite", 3, ["g0", "g1", "g2"]),
        ("range_desc", 3, range(1, 301)),
    ],
)
def test_elasticsearch(
    es_index: None, manager: Manager, sink: Sink, channel: str, params: Params, case, jobs, expected
):
    run = params(kind="es", case=case, es_url=ES_INTERNAL_URL, index=INDEX)
    stats = delivered(manager, sink, channel, run, list(expected))
    assert stats["total_jobs"] == jobs, stats


@pytest.mark.parametrize(
    "case,extra,jobs,expected",
    [
        ("windows", {}, 5, range(1, 121, 2)),
        ("windows", {"kind_filter": "b"}, 5, range(2, 121, 2)),
        ("in_list", {}, 1, [3, 30, 60]),
        ("hand_bind", {}, 2, [7, 8, 9]),
    ],
)
def test_sql(
    sql_table: None,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    case,
    extra,
    jobs,
    expected,
):
    run = params(kind="sql", case=case, sql_url=SQL_INTERNAL_URL, table=TABLE, **extra)
    stats = delivered(manager, sink, channel, run, list(expected))
    assert stats["total_jobs"] == jobs, stats


@pytest.mark.parametrize(
    "case,jobs,expected",
    [
        ("per_id_post", 3, range(1, 7)),
        ("per_id_raw_body", 1, [7, 8]),
        ("batch_raw_body", 1, [11, 12, 13]),
        ("batch_get", 1, [1, 2, 3, 4]),
    ],
)
def test_api(
    mock_api: None, manager: Manager, sink: Sink, channel: str, params: Params, case, jobs, expected
):
    run = params(kind="api", case=case, api_url=MOCK_API_INTERNAL_URL)
    stats = delivered(manager, sink, channel, run, list(expected))
    assert stats["total_jobs"] == jobs, stats


@pytest.mark.parametrize(
    "case,message", [("per_id_500", "HTTP 500"), ("batch_unreachable", "Request failed")]
)
def test_api_failures_fail_the_jobs(
    mock_api: None, manager: Manager, sink: Sink, channel: str, params: Params, case, message
):
    """A source that cannot read fails its job on the worker; nothing is delivered."""
    execution = manager.run(PIPELINE, params(kind="api", case=case, api_url=MOCK_API_INTERNAL_URL))
    stats = manager.wait(execution, timeout=300)
    assert stats["state"] == "failed", stats
    assert sink.ids(channel) == []
    errors = [job.get("error_message") or "" for job in manager.jobs(execution)]
    assert any(message in error for error in errors), errors


@pytest.mark.parametrize(
    "case,message",
    [
        ("not_json", "its config is not JSON"),
        ("changes", "does not round-trip"),
        ("unbuildable", "cannot be rebuilt on a worker from its config"),
        ("unregistered", "is not registered"),
    ],
)
def test_a_source_a_worker_cannot_rebuild_fails_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params, case, message
):
    execution = manager.run("dist_cov_a_custom", params(case=case))
    stats = manager.wait(execution, timeout=120)
    assert stats["state"] == "failed", stats
    assert message in str(stats.get("error_message") or stats), stats
    assert stats["total_jobs"] == 0 and sink.ids(channel) == []


def test_a_literal_password_is_planned_and_delivered(
    sql_table: None, manager: Manager, sink: Sink, channel: str, params: Params
):
    """A literal credential in a source config still runs (the manager warns about it)."""
    execution = manager.run("dist_cov_a_custom", params(sql_url=SQL_INTERNAL_URL, table=TABLE))
    stats = manager.wait(execution, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(1, 6))
