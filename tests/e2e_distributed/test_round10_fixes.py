"""The round-10 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round10_fixes_pipelines.py``.

1. the public API's run route takes ``?shard=2&flag=true`` for ``Literal[1, 2]`` /
   ``Literal[True, False]`` parameters, and the worker's job sees the int ``2`` and the
   bool ``True``; a value that is not a choice is a 422 and nothing arrives (98de97a);
2. a worker's failed job, whose error quotes a database URL's password and a statement's
   bound value (a wrapped error, and a real Postgres ``DataError``), is served by
   ``/errors`` and ``/jobs`` without either (0594fbb);
3. a ``ValueError`` / ``ConnectionError`` in a transformation and a ``KeyError`` in a
   ``@destination(per_record=True)`` function are the worker's job's ``error_type`` and
   its ``error_history`` types, not ``TransformationError`` / ``RecordDestinationError``
   (76ac02b); a run of four jobs whose second fails delivers the other three;
4. `reflowfy test` of that four-job pipeline, from a project holding this file and
   sending to the live sink, stops at the failed second job and says the plan's later
   jobs were not run (``jobs_not_run: true`` in ``--json``): only the first job's record
   arrives (59d200e);
5. with ``enable_duplicate_records = False``, an optional ``fan_out`` destination that a
   worker failed to write gets every record in the next run of the same records, once,
   and the required one is not sent them again (1c317e3);
6. this round's pipelines load on the API with no problem reported;
7. a worker's job whose ``RecordTransformation`` sets ``concurrency = 0`` on the instance
   fails (``ValueError``) and nothing arrives (86fc337); a worker's failed job serves
   ``stats.error``, ``error_history``, ``error_message`` and ``error_traceback`` with a
   database URL as ``u:***@db`` (ac5130a); CORS on the API and the manager answers ``*``
   without ``allow-credentials`` (d95cc6f); an S3 object that does not parse fails the
   worker's job with ``S3ContentError`` naming its key, an empty one is no records
   (53d38cc; runs with ``E2E_S3_ENDPOINT``, e.g. the e2e stack's ``e2e-s3`` (moto), whose
   images have boto3); a declared schedule's params are masked on the manager's
   ``GET /pipelines/{name}`` (ef09839).

Not here: ``reflowfy_jobs_failed_total{error_type}`` (3) — the stack exposes the metrics
of one worker of six, so which one ran the job is chance; ``tests/e2e/test_round10_fixes.py``
reads it in local mode. ``elastic_source(size=0)`` (0594fbb) fails at planning on the
manager, the same code in both modes (``tests/e2e/test_round10_fixes.py``). The
``output_type`` check (fad3336) runs in the per-job core shared by both modes.
"""

import json
import os
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.cli import conftest as cli_harness
from tests.e2e_distributed.conftest import SINK_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
SQL_INTERNAL_URL = os.getenv(
    "E2E_DIST_SQL_INTERNAL_URL", "postgresql://reflowfy:reflowfy@reflofy-e2e-postgres:5432/reflowfy"
)
TERMINAL = ("completed", "failed", "cancelled")
R10_PIPELINES = (
    "dist_r10_choices",
    "dist_r10_masked",
    "dist_r10_error_type",
    "dist_r10_four_jobs",
    "dist_r10_optional_dedup",
    "dist_r10_no_concurrency",
    "dist_r10_url_error",
    "dist_r10_s3_content",
    "dist_r10_secret_schedule",
)
PIPELINES = Path(__file__).parent / "pipelines" / "dist_round10_fixes_pipelines.py"
LOCAL = {"NO_PROXY": "localhost,127.0.0.1", "no_proxy": "localhost"}
#: Quoted by the wrapped error, never in the pipeline's source (a traceback quotes lines).
PASSWORD = "dist-r10-hunter2-pw"
DSN = f"postgresql://r10user:{PASSWORD}@db.r10.invalid:5432/r10"
NOTE = "jane.doe@example.com"
NOT_RUN = "stopped at this job: the plan's later jobs were not run"
#: A database URL a worker's error quotes: only ``u:***@db`` may be served.
URL_SECRET = "SEKRET-r10dist"
URL_DSN = f"postgresql://u:{URL_SECRET}@db/x"
#: An S3-compatible server, as the test reaches it and as the services do (on the local
#: stack: the e2e infra's e2e-s3, moto). The S3 test runs only when this is set.
S3_ENDPOINT = os.getenv("E2E_S3_ENDPOINT", "")
S3_INTERNAL_ENDPOINT = os.getenv("E2E_S3_INTERNAL_ENDPOINT", S3_ENDPOINT)
S3_BUCKET = os.getenv("E2E_S3_BUCKET", "reflowfy-e2e")
S3_KEY_ID = os.getenv("E2E_S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET = os.getenv("E2E_S3_SECRET_ACCESS_KEY", "minioadmin")

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline on the workers; its execution id, stats and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, stats, job


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


def _flat(text: str) -> str:
    return " ".join(text.split())


# --------------------------------------------------------------------------------
# 1. int and bool choices on the API run route
# --------------------------------------------------------------------------------


def test_int_and_bool_choices_from_the_query_string_reach_the_worker_typed(
    manager: Manager, api: httpx.Client, sink: Sink, channel: str, params: Params
) -> None:
    query = {k: str(v) for k, v in params().items()}

    response = api.post(
        _run_path(api, "dist_r10_choices"), params={**query, "shard": "2", "flag": "true"}
    )

    # Both were a 422 for every value the Swagger dropdown offered: "2" is not 2.
    assert response.status_code == 200, response.text
    stats = manager.wait(str(response.json()["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1])
    (batch,) = sink.batches(channel)
    meta = batch["meta"]
    assert (meta["shard"], meta["shard_type"]) == (2, "int"), meta
    assert (meta["flag"], meta["flag_type"]) == (True, "bool"), meta


@pytest.mark.parametrize(
    "extra",
    [{"shard": "3"}, {"shard": "1", "flag": "maybe"}, {}],
    ids=["out_of_range", "not_a_bool", "missing_required"],
)
def test_a_value_that_is_not_a_choice_is_a_422(
    api: httpx.Client, sink: Sink, channel: str, params: Params, extra: Dict[str, str]
) -> None:
    query = {k: str(v) for k, v in params().items()}

    response = api.post(_run_path(api, "dist_r10_choices"), params={**query, **extra})

    assert response.status_code == 422, response.text
    time.sleep(2)
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. a worker's error text without the URL password or the bound values
# --------------------------------------------------------------------------------


def _error_fields(manager: Manager, execution: str) -> List[str]:
    """The error_message and error_traceback of every failed job, from /errors and /jobs."""
    texts: List[str] = []
    for row in [*manager.errors(execution), *manager.jobs(execution)]:
        texts += [row.get("error_message") or "", row.get("error_traceback") or ""]
    return texts


def test_a_wrapped_error_quoting_a_password_and_bound_values_is_masked(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution, _, job = _one_job(
        manager,
        "dist_r10_masked",
        params(scenario="wrapped", dsn=DSN, note=NOTE),
        "failed",
    )

    # The traceback the worker stored held both, and /errors and /jobs served it.
    texts = _error_fields(manager, execution)
    joined = "\n".join(texts)
    assert "dist_r10 lookup failed" in joined, texts
    assert "r10user:***@db.r10.invalid" in joined, texts
    assert PASSWORD not in joined, texts
    assert "jane" not in joined, texts
    assert "[parameters:" not in joined, texts
    assert PASSWORD not in manager.http.get(f"/executions/{execution}/errors").text
    assert job["stats"]["error_type"] == "ConnectionError", job["stats"]
    assert sink.ids(channel) == []


def test_a_database_errors_bound_value_is_not_served(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution, _, job = _one_job(
        manager,
        "dist_r10_masked",
        params(scenario="db", note=NOTE, sql_url=SQL_INTERNAL_URL),
        "failed",
    )

    # Postgres quotes the value, repeats it on "LINE 1:" and SQLAlchemy appends
    # [parameters: …]: the traceback the worker stored held all three.
    texts = _error_fields(manager, execution)
    joined = "\n".join(texts)
    assert "invalid input syntax for type integer" in joined, texts
    assert "jane" not in joined, texts
    assert "[parameters:" not in joined, texts
    assert "LINE 1:" not in joined, texts
    assert "jane" not in manager.http.get(f"/executions/{execution}/errors").text
    assert job["stats"]["error_type"] == "DataError", job["stats"]
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 3. a failed job is counted under what the wrapper holds
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario,error_type,history",
    [
        ("value", "ValueError", ["ValueError"]),
        ("connection", "ConnectionError", ["ConnectionError", "ConnectionError"]),
        ("key", "KeyError", ["KeyError"]),
    ],
)
def test_the_wrapped_error_is_the_workers_job_error_type(
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    scenario: str,
    error_type: str,
    history: List[str],
) -> None:
    _, _, job = _one_job(manager, "dist_r10_error_type", params(scenario=scenario), "failed")

    # Both said TransformationError / RecordDestinationError, so a bug and an outage
    # looked the same.
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == error_type, stats
    assert [e["type"] for e in stats["error_history"]] == history, stats
    assert stats["retry_count"] == len(history) - 1, stats
    assert sink.ids(channel) == []


def test_a_failed_job_of_four_leaves_the_other_three_to_the_workers(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r10_four_jobs", params(fail_id=2))
    stats = manager.wait(execution, states=TERMINAL, timeout=180)

    assert stats["state"] == "failed", stats
    jobs = manager.jobs(execution)
    assert sorted(j["state"] for j in jobs) == ["completed"] * 3 + ["failed"], jobs
    assert_exactly_once(sink, channel, [1, 3, 4])
    (failed,) = [j for j in jobs if j["state"] == "failed"]
    assert failed["stats"]["error_type"] == "ValueError", failed["stats"]


# --------------------------------------------------------------------------------
# 4. reflowfy test stops at the failed job and says so
# --------------------------------------------------------------------------------


def test_reflowfy_test_says_the_plans_later_jobs_were_not_run(
    project: Any, sink: Sink, channel: str
) -> None:
    """`reflowfy test dist_r10_four_jobs` with the second job failing: the report says
    the later jobs were not run (a worker runs them all) and only job 1's record reached
    the live sink."""
    project.write_pipeline("dist_r10", PIPELINES.read_text())
    json_channel = f"{channel}.json"

    def args(run: str) -> List[str]:
        return [
            "test",
            "dist_r10_four_jobs",
            "--no-input",
            "-p",
            f"run={run}",
            "-p",
            f"sink_url={SINK_URL}",
            "-p",
            "fail_id=2",
        ]

    try:
        shown = project.cli(*args(channel), env=LOCAL)
        as_json = project.cli(*args(json_channel), "--json", env=LOCAL)

        # The summary read "1 of 1 batch(es) errored", hiding that jobs 3 and 4 never ran.
        assert shown.code == 1, str(shown)
        assert NOT_RUN in _flat(shown.text), str(shown)
        assert "production runs every job" in _flat(shown.text), str(shown)
        assert as_json.code == 1, str(as_json)
        batches = json.loads(as_json.out)["batches"]
        assert any(b.get("jobs_not_run") is True for b in batches), batches
        assert_exactly_once(sink, channel, [1])
        assert_exactly_once(sink, json_channel, [1])
    finally:
        sink.reset(json_channel)


# --------------------------------------------------------------------------------
# 5. dedup: a failed optional destination's claims are given back
# --------------------------------------------------------------------------------


def test_a_failed_optional_destination_gets_the_records_on_the_next_run(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    optional = f"{channel}.opt"
    sink.rules(optional, record_fail_ids=[1, 2, 3])  # 503 until the flag says "fixed"
    try:
        _, first_stats, first = _one_job(manager, "dist_r10_optional_dedup", params(), "completed")

        assert first["stats"]["destinations_failed_optional"] >= 1, first["stats"]
        assert first_stats["jobs_failed"] == 0, first_stats
        assert_exactly_once(sink, channel, [1, 2, 3])
        assert sink.ids(optional) == []

        sink.flag(optional, "fixed")
        _, _, second = _one_job(manager, "dist_r10_optional_dedup", params(), "completed")

        # Its claims were kept: the second run dropped every record as already written
        # there, and the recovered destination never got them.
        assert_exactly_once(sink, optional, [1, 2, 3])
        assert_exactly_once(sink, channel, [1, 2, 3])  # each once over both runs
        assert not second["stats"].get("destinations_failed_optional"), second["stats"]
    finally:
        sink.reset(optional)


# --------------------------------------------------------------------------------
# 6. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R10_PIPELINES) <= names, sorted(set(R10_PIPELINES) - names)
    problems: List[str] = [
        line for line in body["problems"] if "round10_fixes" in line or "dist_r10" in line
    ]
    assert problems == [], problems


# --------------------------------------------------------------------------------
# 7. later fixes of this round
# --------------------------------------------------------------------------------


def test_a_step_with_no_concurrency_fails_the_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, _, job = _one_job(manager, "dist_r10_no_concurrency", params(), "failed")

    # concurrency = 0 started no worker: every record was dropped and the job completed.
    assert job["stats"]["error_type"] == "ValueError", job["stats"]
    message = job["error_message"] or ""
    assert "DistR10NoConcurrency.concurrency: concurrency must be an integer >= 1" in message
    time.sleep(1)
    assert sink.ids(channel) == []


def test_a_failed_jobs_stats_error_hides_the_url_password(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution, _, job = _one_job(manager, "dist_r10_url_error", params(dsn=URL_DSN), "failed")

    # The worker stored stats.error (and each error_history message) in clear.
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == "RuntimeError", stats
    assert len(stats["error_history"]) == 1, stats  # a RuntimeError is not retried
    shown = [
        stats.get("error") or "",
        stats["error_history"][0].get("message") or "",
        job.get("error_message") or "",
    ]
    for text in shown:
        assert "u:***@db" in text, shown
    assert URL_SECRET not in (job.get("error_traceback") or ""), job
    assert not any(URL_SECRET in text for text in shown), shown
    jobs_text = manager.http.get(f"/executions/{execution}/jobs").text
    assert URL_SECRET not in jobs_text
    assert URL_SECRET not in manager.http.get(f"/executions/{execution}/errors").text
    assert sink.ids(channel) == []


_PREFLIGHT = {
    "Origin": "http://evil.example",
    "Access-Control-Request-Method": "GET",
    "Access-Control-Request-Headers": "authorization",
}


def test_cors_never_echoes_an_origin_with_credentials(manager: Manager, api: httpx.Client) -> None:
    # "*" with allow_credentials=True echoed any site back as trusted with credentials.
    for client, path in ((api, "/health"), (api, "/pipelines"), (manager.http, "/executions")):
        preflight = client.options(path, headers=_PREFLIGHT)
        assert preflight.headers.get("access-control-allow-origin") == "*", (
            path,
            dict(preflight.headers),
        )
        assert "access-control-allow-credentials" not in preflight.headers, path
        simple = client.get("/health", headers={"Origin": "http://evil.example"})
        assert simple.headers.get("access-control-allow-origin") == "*", dict(simple.headers)
        assert "access-control-allow-credentials" not in simple.headers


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


@pytest.mark.skipif(
    not S3_ENDPOINT, reason="no S3 in the stack: set E2E_S3_ENDPOINT to an S3-compatible server"
)
def test_an_s3_object_that_does_not_parse_fails_naming_its_key(
    manager: Manager, sink: Sink, channel: str, params: Params, s3_objects: Any
) -> None:
    bad, empty = f"r10/{channel}/bad/b.json", f"r10/{channel}/empty/_SUCCESS"
    s3_objects(f"r10/{channel}/bad/a.json", b'[{"id": 1}]')
    s3_objects(bad, b'{"id": nope')
    s3_objects(f"r10/{channel}/empty/a.json", b'[{"id": 2}]')
    s3_objects(empty, b"")

    def s3(prefix: str) -> Dict[str, Any]:
        return params(
            s3_endpoint=S3_INTERNAL_ENDPOINT,
            s3_bucket=S3_BUCKET,
            s3_prefix=prefix,
            s3_key_id=S3_KEY_ID,
            s3_secret=S3_SECRET,
        )

    _, _, job = _one_job(manager, "dist_r10_s3_content", s3(f"r10/{channel}/bad/"), "failed")

    # A bare JSONDecodeError named no object; it names the key now, never the content.
    message = job["error_message"] or ""
    assert f"object {bad} is not valid json: JSONDecodeError" in message, job
    assert "nope" not in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == "S3ContentError", stats
    assert [e["type"] for e in stats["error_history"]] == ["S3ContentError"], stats  # no retry
    assert sink.ids(channel) == []

    # A zero-byte marker beside the data is no records, not a failed job.
    _one_job(manager, "dist_r10_s3_content", s3(f"r10/{channel}/empty/"), "completed")
    assert_exactly_once(sink, channel, [2])


def test_a_pipelines_schedule_params_are_masked_on_its_detail_route(manager: Manager) -> None:
    response = manager.http.get("/pipelines/dist_r10_secret_schedule")

    # /schedules masked these params; the pipeline's own route showed them in clear.
    assert response.status_code == 200, response.text
    (schedule,) = response.json()["schedules"]
    assert schedule["name"] == "yearly", schedule
    assert schedule["params"]["api_token"] == "***", schedule
    assert schedule["params"]["scope"] == "full", schedule
    assert "SEKRET" not in response.text
    listed = manager.http.get("/pipelines")
    assert listed.status_code == 200 and "SEKRET" not in listed.text
