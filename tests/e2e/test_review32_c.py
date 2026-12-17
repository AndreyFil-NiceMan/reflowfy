"""E2E: review-32 group C on a running stack.

Pipelines: ``tests/e2e/test_pipelines/review32_c_pipelines.py`` (and, for S3,
``e2e_r10_s3_content`` in ``round10_fixes_pipelines.py``).

1. ``sql_source(time_column=...)``: the column is not used, and the manager logs
   ``sql_time_column_unused`` (a warning naming it) while planning the run; the run
   still reads its rows;
2. ``elastic_source(max_slices=0)`` fails the run at planning (it planned one job for the
   whole query); a ``window_mode="range"`` run sorted by a keyword field is planned by the
   scan, which no longer plans an empty job after the field's last value;
3. S3 with ``content_type="json"``: an object whose body is only whitespace is no records
   (``s3_object_empty``), not a failed job; a ``{}`` body is one record.

The manager's logs are read from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round7_fixes.py`` does.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
PIPELINES = ("e2e_r32c_sql_time_column", "e2e_r32c_elastic")
# The stack's e2e-s3 server (moto), as the tests reach it and as the services do.
S3_ENDPOINT = os.getenv("E2E_S3_ENDPOINT", "http://localhost:5005")
S3_INTERNAL_ENDPOINT = os.getenv("E2E_S3_INTERNAL_ENDPOINT", "http://reflofy-e2e-s3:5000")
S3_BUCKET = os.getenv("E2E_S3_BUCKET", "reflowfy-e2e")
S3_KEY_ID = os.getenv("E2E_S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET = os.getenv("E2E_S3_SECRET_ACCESS_KEY", "minioadmin")


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        response = manager.get(f"/executions/{execution_id}/stats")
        assert response.status_code == 200, response.text
        stats = dict(response.json())
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {MAX_WAIT}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _log_line(event: str, execution_id: str, timeout: float = 40) -> Dict[str, Any]:
    """The first log line with ``event.action == event`` for the execution, as shipped to
    the stack's Elasticsearch (the handler ships in batches, so it is polled)."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {ELASTICSEARCH_URL}"
    return dict(hits[0]["_source"])


def test_this_groups_pipelines_load_with_no_problem() -> None:
    with httpx.Client(base_url=API_URL, timeout=60.0) as api:
        body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}
    assert set(PIPELINES) <= names, sorted(names)
    problems = [
        p for p in body.get("problems", []) if "review32_c" in str(p) or "e2e_r32c" in str(p)
    ]
    assert problems == [], problems


# ---------------------------------------------------------------------------
# 1. sql_source: an unused time_column is logged
# ---------------------------------------------------------------------------


class TestSqlTimeColumn:
    def test_an_unused_time_column_is_logged_while_planning_and_the_rows_arrive(
        self, manager: httpx.Client, check_postgres: None
    ) -> None:
        run = _run_key("r32csqltime")
        # Logged once per process and column: a column name of this run's own.
        column = f"r32c_unused_{uuid.uuid4().hex[:8]}"

        execution_id = _start(manager, "e2e_r32c_sql_time_column", {"run": run, "time_col": column})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert len(_gaps(run, "sqltime")) == 3
        line = _log_line("sql_time_column_unused", execution_id)
        assert f"time_column='{column}' is not used and splits nothing" in line["message"], line
        assert "use id_column=" in line["message"], line
        assert line["log.level"] == "warning", line
        assert line["logger"] == "reflowfy.sources.sql", line


# ---------------------------------------------------------------------------
# 2. elastic_source: max_slices below 1; the scan's last window
# ---------------------------------------------------------------------------


@pytest.fixture
def es_index(check_elasticsearch: None) -> Iterator[str]:
    """An index of its own: ``n`` 0..39 (long) and ``k`` "a" (20 docs) / "b" (20 docs),
    a keyword, so a range run sorted by ``k`` is planned by the scan."""
    from elasticsearch import Elasticsearch, helpers

    index = f"e2e-r32c-{uuid.uuid4().hex[:8]}"
    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    try:
        es.indices.create(
            index=index,
            mappings={"properties": {"n": {"type": "long"}, "k": {"type": "keyword"}}},
            settings={"number_of_shards": 1, "number_of_replicas": 0},
        )
        docs = ({"n": n, "k": "a" if n < 20 else "b"} for n in range(40))
        helpers.bulk(es, ({"_index": index, "_source": d} for d in docs), refresh=True)
        yield index
        es.options(ignore_status=404).indices.delete(index=index)
    finally:
        es.close()


class TestElasticPlanning:
    def test_max_slices_zero_fails_the_run_at_planning(
        self, manager: httpx.Client, es_index: str
    ) -> None:
        run = _run_key("r32cslices")

        execution_id = _start(
            manager,
            "e2e_r32c_elastic",
            {"run": run, "index": es_index, "scenario": "max_slices", "max_slices": 0},
        )
        stats = _wait(manager, execution_id)

        # It planned one job for the whole query, with no word.
        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert "elastic_source: max_slices must be an int >= 1, got 0" in message, stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "es") == []

    def test_the_scan_plans_no_empty_job_after_the_last_value(
        self, manager: httpx.Client, es_index: str
    ) -> None:
        run = _run_key("r32cscan")

        execution_id = _start(
            manager, "e2e_r32c_elastic", {"run": run, "index": es_index, "scenario": "scan"}
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        # Edges "a" and "b": the window after "b", the last value, was a third job
        # that read nothing.
        assert stats["total_jobs"] == 2, stats
        jobs = _jobs(manager, execution_id)
        assert sorted(j["stats"]["records_input"] for j in jobs) == [20, 20], jobs
        sent = [r["body"]["data"]["n"] for r in _gaps(run, "es")]
        assert sorted(sent) == list(range(40)), sent
        line = _log_line("range_windows_planned", execution_id)
        assert (line["method"], line["windows"]) == ("scan", 2), line


# ---------------------------------------------------------------------------
# 3. S3: a whitespace-only body is no records; a {} body is one record
# ---------------------------------------------------------------------------


@pytest.fixture
def s3_objects() -> Iterator[Any]:
    """Puts objects in ``E2E_S3_BUCKET`` (created when missing); deletes them after."""
    import boto3

    client: Any = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id=S3_KEY_ID,
        aws_secret_access_key=S3_SECRET,
        endpoint_url=S3_ENDPOINT,
    )
    try:
        client.head_bucket(Bucket=S3_BUCKET)
    except Exception:
        client.create_bucket(Bucket=S3_BUCKET)
    keys: List[str] = []

    def put(key: str, body: bytes) -> None:
        client.put_object(Bucket=S3_BUCKET, Key=key, Body=body)
        keys.append(key)

    yield put
    for key in keys:
        client.delete_object(Bucket=S3_BUCKET, Key=key)


def test_an_s3_whitespace_body_is_no_records_and_an_empty_object_is_one(
    manager: httpx.Client, s3_objects: Any
) -> None:
    run = _run_key("r32cs3")
    prefix = f"r32c/{run}/"
    s3_objects(f"{prefix}a.json", b'[{"id": 2}]')
    s3_objects(f"{prefix}b.json", b"{}")
    s3_objects(f"{prefix}_SUCCESS", b"  \n\t \r\n")

    execution_id = _start(
        manager,
        "e2e_r10_s3_content",
        {
            "run": run,
            "s3_endpoint": S3_INTERNAL_ENDPOINT,
            "s3_bucket": S3_BUCKET,
            "s3_prefix": prefix,
            "s3_key_id": S3_KEY_ID,
            "s3_secret": S3_SECRET,
        },
    )
    stats = _wait(manager, execution_id)

    # The whitespace-only marker failed the job with "Expecting value".
    assert stats["state"] == "completed", stats
    (job,) = _jobs(manager, execution_id)
    assert job["stats"]["records_input"] == 2, job
    bodies = sorted((r["body"] for r in _gaps(run, "s3")), key=lambda b: len(b["data"]))
    assert bodies == [{"data": {}}, {"data": {"id": 2}}], bodies
