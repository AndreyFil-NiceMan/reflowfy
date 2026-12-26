"""Review-32 group C over Kafka and real workers.

Pipelines: ``pipelines/dist_review32_c_pipelines.py``.

1. ``sql_source(time_column=...)``: the manager logs ``sql_time_column_unused`` while
   planning, and the workers still deliver the rows once;
2. ``sql_source`` templates refused at planning on the manager, nothing reaching a
   worker: a dict bound as one value, an ``id_column`` with a table prefix (``e.id``),
   and a ``{{ x | ident }}`` value that is not an identifier, whose error does not show
   the value. A ``bytea`` value tagged on a job (a ``memoryview``) reaches the worker as
   its bytes, not as ``<memory at 0x…>``;
3. ``elastic_source``: ``size=0`` and ``max_slices=0`` fail the run at planning (refused
   before Elasticsearch is asked); with ``E2E_DIST_ES=1``, a ``window_mode="range"`` run sorted by a keyword field is planned by the
   scan, which plans no empty job after the field's last value, and the workers deliver
   every document once;
4. S3 (the stack's ``e2e-s3``, moto, or ``E2E_S3_ENDPOINT``): an object whose body is
   only whitespace is no records on the worker, and a ``{}`` body is one record.

1 and 3 read the manager's logs from the stack's Elasticsearch (``E2E_DIST_LOGS_ES_URL``,
index ``reflowfy-logs-*``).
"""

import base64
import os
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once, job_states

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")
ES_URL = os.getenv("E2E_DIST_ES_URL", "http://localhost:9201")
ES_INTERNAL_URL = os.getenv("E2E_DIST_ES_INTERNAL_URL", "http://es:9200")
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
S3_ENDPOINT = os.getenv("E2E_S3_ENDPOINT", "http://localhost:5005")
S3_INTERNAL_ENDPOINT = os.getenv("E2E_S3_INTERNAL_ENDPOINT", "http://reflofy-e2e-s3:5000")
S3_BUCKET = os.getenv("E2E_S3_BUCKET", "reflowfy-e2e")
S3_KEY_ID = os.getenv("E2E_S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET = os.getenv("E2E_S3_SECRET_ACCESS_KEY", "minioadmin")
TABLE = "test_events"
TERMINAL = ("completed", "failed", "cancelled")
PIPELINES = ("dist_r32c_sql", "dist_r32c_bytes", "dist_r32c_elastic", "dist_r32c_s3")

Params = Callable[..., Dict[str, Any]]


def _planning_failed(manager: Manager, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a pipeline whose planning must fail on the manager; its stats."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "failed", stats
    assert manager.jobs(execution) == [], "a job was planned"
    return stats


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
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        response = httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {LOGS_ES_URL}"
    return dict(hits[0]["_source"])


def test_this_groups_pipelines_load_with_no_problem() -> None:
    with httpx.Client(base_url=API_URL, timeout=60.0) as api:
        try:
            body = api.get("/pipelines").json()
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
    names = {p["name"] for p in body["pipelines"]}
    assert set(PIPELINES) <= names, sorted(set(PIPELINES) - names)
    problems = [p for p in body["problems"] if "review32_c" in p or "dist_r32c" in p]
    assert problems == [], problems


# --------------------------------------------------------------------------------
# 1. sql_source: an unused time_column is logged
# --------------------------------------------------------------------------------


def test_an_unused_sql_time_column_is_logged_and_the_rows_arrive_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # Logged once per process and column: a column name of this run's own.
    column = f"r32c_unused_{uuid.uuid4().hex[:8]}"

    execution = manager.run(
        "dist_r32c_sql",
        params(sql_url=SQL_INTERNAL_URL, table=TABLE, scenario="time_column", time_col=column),
    )
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    rows = sink.ids(channel)
    assert len(rows) == 3, rows
    assert_exactly_once(sink, channel, rows)
    line = _log_line("sql_time_column_unused", execution)
    assert f"time_column='{column}' is not used and splits nothing" in line["message"], line
    assert "use id_column=" in line["message"], line
    assert line["log.level"] == "warning", line


# --------------------------------------------------------------------------------
# 2. sql_source templates refused at planning; a bytea job param
# --------------------------------------------------------------------------------


def test_an_sql_dict_value_is_refused_at_planning_without_showing_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    stats = _planning_failed(
        manager,
        "dist_r32c_sql",
        params(
            sql_url=SQL_INTERNAL_URL,
            table=TABLE,
            scenario="dict_value",
            where={"status": "r32c-hidden"},
        ),
    )

    message = stats.get("error_message") or ""
    assert "is a dict, which no database binds as one value" in message, stats
    assert "r32c-hidden" not in message, stats
    assert sink.ids(channel) == []


def test_an_sql_id_column_with_a_table_prefix_is_refused_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    stats = _planning_failed(
        manager,
        "dist_r32c_sql",
        params(sql_url=SQL_INTERNAL_URL, table=TABLE, scenario="id_prefix"),
    )

    message = stats.get("error_message") or ""
    assert "id_column 'e.id' must be the column's name as the query returns it" in message
    assert "(id_column='id'" in message, stats
    assert sink.ids(channel) == []


def test_the_sql_ident_error_does_not_show_the_value(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    value = f"no such table R32CVALUE{uuid.uuid4().hex[:6]}"

    stats = _planning_failed(
        manager,
        "dist_r32c_sql",
        params(sql_url=SQL_INTERNAL_URL, table=value, scenario="ident"),
    )

    message = stats.get("error_message") or ""
    assert f"got a str of {len(value)} characters that is not an identifier" in message, stats
    assert "R32CVALUE" not in message, stats
    assert sink.ids(channel) == []


def test_a_bytea_job_param_reaches_the_worker_as_its_bytes(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r32c_bytes", params(sql_url=SQL_INTERNAL_URL))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2])
    # A memoryview used to become "<memory at 0x…>", different on every run.
    (batch,) = sink.batches(channel)
    assert batch["meta"]["checksum"] == base64.b64encode(b"\x01\xff").decode(), batch


# --------------------------------------------------------------------------------
# 3. elastic_source: size and max_slices below 1; the scan's last window
# --------------------------------------------------------------------------------


@pytest.fixture
def es_keyword_index() -> Iterator[str]:
    """An index of its own: ``seq`` 1..40 and the keyword ``k``, "a" for seq 1..20 and
    "b" for 21..40, so a range run sorted by ``k`` is planned by the scan."""
    index = f"r32c_dist_docs_{uuid.uuid4().hex[:8]}"
    with httpx.Client(base_url=ES_URL, timeout=60) as es:
        es.put(
            f"/{index}",
            json={
                "settings": {"number_of_shards": 1, "number_of_replicas": 0},
                "mappings": {"properties": {"seq": {"type": "integer"}, "k": {"type": "keyword"}}},
            },
        ).raise_for_status()
        lines: List[str] = []
        for seq in range(1, 41):
            lines += [
                f'{{"index": {{"_id": "{seq}"}}}}',
                f'{{"seq": {seq}, "k": "{"a" if seq <= 20 else "b"}"}}',
            ]
        es.post(
            f"/{index}/_bulk?refresh=true",
            content="\n".join(lines) + "\n",
            headers={"Content-Type": "application/x-ndjson"},
        ).raise_for_status()
    yield index
    httpx.delete(f"{ES_URL}/{index}", timeout=30)


def test_elastic_size_zero_fails_the_run_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    stats = _planning_failed(manager, "dist_r32c_elastic", params(es_url=ES_INTERNAL_URL, size=0))

    # size=0 read nothing and the run completed as no_data, as if the index were empty.
    assert not stats.get("no_data"), stats
    expected = "elastic_source: size must be an int >= 1, got 0"
    assert expected in (stats.get("error_message") or ""), stats
    assert sink.ids(channel) == []


def test_elastic_max_slices_zero_fails_the_run_at_planning(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    stats = _planning_failed(
        manager, "dist_r32c_elastic", params(es_url=ES_INTERNAL_URL, max_slices=0)
    )

    # It planned one job for the whole query, with no word.
    expected = "elastic_source: max_slices must be an int >= 1, got 0"
    assert expected in (stats.get("error_message") or ""), stats
    assert sink.ids(channel) == []


@pytest.mark.needs_es
def test_the_elastic_scan_plans_no_empty_job_after_the_last_value(
    manager: Manager, sink: Sink, channel: str, params: Params, es_keyword_index: str
) -> None:
    execution = manager.run(
        "dist_r32c_elastic",
        params(es_url=ES_INTERNAL_URL, index=es_keyword_index, scenario="scan"),
    )
    stats = manager.wait(execution, states=TERMINAL, timeout=300)

    assert stats["state"] == "completed", stats
    # Edges "a" and "b": the window after "b", the last value, was a third job that read
    # nothing.
    assert stats["total_jobs"] == 2, stats
    assert job_states(manager, execution) == {"completed": 2}
    inputs = sorted(j["stats"]["records_input"] for j in manager.jobs(execution))
    assert inputs == [20, 20], inputs
    assert_exactly_once(sink, channel, range(1, 41))
    line = _log_line("range_windows_planned", execution)
    assert (line["method"], line["windows"]) == ("scan", 2), line


# --------------------------------------------------------------------------------
# 4. S3: a whitespace-only body is no records; a {} body is one record
# --------------------------------------------------------------------------------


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
    manager: Manager, sink: Sink, channel: str, params: Params, s3_objects: Any
) -> None:
    prefix = f"r32c/{channel}/"
    s3_objects(f"{prefix}a.json", b'[{"id": 2}]')
    s3_objects(f"{prefix}b.json", b"{}")
    s3_objects(f"{prefix}_SUCCESS", b"  \n\t \r\n")

    execution = manager.run(
        "dist_r32c_s3",
        params(
            s3_endpoint=S3_INTERNAL_ENDPOINT,
            s3_bucket=S3_BUCKET,
            s3_prefix=prefix,
            s3_key_id=S3_KEY_ID,
            s3_secret=S3_SECRET,
        ),
    )
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    # The whitespace-only marker failed the worker's job with "Expecting value".
    assert stats["state"] == "completed", stats
    (job,) = manager.jobs(execution)
    assert job["stats"]["records_input"] == 2, job
    # The sink keys a record by data.id, else by the whole record as JSON.
    assert_exactly_once(sink, channel, [2, '{"data": {}}'])
