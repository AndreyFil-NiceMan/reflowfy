"""E2E: the round-10 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round10_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. the API run route takes ``?shard=2&flag=true`` for ``Literal[1, 2]`` / ``Literal[True,
   False]`` parameters and the run sees the int ``2`` and the bool ``True``; a value that
   is not a choice is a 422 and nothing runs (98de97a);
2. a ``BaseTransformation`` with ``output_type = <one record's TypedDict>`` and
   ``validate_steps = True`` runs and completes; a record that breaks it fails the job
   with ``StepOutputError`` (fad3336);
3. ``elastic_source`` with ``size=0`` (a template or passed directly) fails the run at
   planning instead of completing with ``no_data``; a failed job's ``error_message`` and
   ``error_traceback``, from ``/errors`` and ``/jobs``, hold neither a database URL's
   password nor the statement's bound value (a real Postgres ``DataError``, and a
   wrapped error quoting both) (0594fbb);
4. a ``ValueError`` / ``ConnectionError`` in a transformation and a ``KeyError`` in a
   ``@destination(per_record=True)`` function are the job's ``error_type``, its
   ``error_history`` types and the ``error_type`` label of ``reflowfy_jobs_failed_total``,
   not ``TransformationError`` / ``RecordDestinationError`` (76ac02b); a run of four jobs
   whose second fails runs the other three (the contrast to ``reflowfy test``, which
   stops there and says so: ``tests/e2e/cli/test_round10_cli.py``, 59d200e);
5. with ``enable_duplicate_records = False``, an optional ``fan_out`` destination that
   failed in one run gets every record in the next run of the same records, once, while
   the required one is not sent them again (1c317e3);
6. this round's pipelines load with no problem reported;
7. a ``RecordTransformation`` whose instance sets ``concurrency = 0`` fails the job
   (``ValueError``) instead of dropping every record (86fc337); a failed job's
   ``stats.error``, ``error_history``, ``error_message`` and ``error_traceback`` show a
   database URL as ``u:***@db`` (ac5130a); a CORS preflight from any origin is answered
   ``*`` without ``allow-credentials`` by the API and the manager (d95cc6f); an S3 object
   that does not parse fails the job with ``S3ContentError`` naming its key, and an empty
   one is no records (53d38cc; against the stack's ``e2e-s3`` server (moto), which
   run_e2e_tests.sh names in ``E2E_S3_ENDPOINT``); a declared schedule's params are masked on the manager's
   ``GET /pipelines/{name}`` (ef09839).

The CLI fixes of this round (c441380, 59d200e, the ``-vv`` traceback of 0594fbb) are in
``tests/e2e/cli/test_round10_cli.py``. Not here: a ``BaseTransformation`` whose
``output_type`` is a list is refused at class definition (fad3336) — such a pipeline file
would add a load problem to the whole E2E project; unit-tested in
``tests/unit/test_record_validation.py``.
"""

import os
import re
import time
import uuid
from typing import Any, Dict, Iterator, List, Optional

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
WORKER_METRICS_URL = os.getenv("E2E_WORKER_METRICS_URL", "http://localhost:9102/metrics")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
DOCS = 30
R10_PIPELINES = (
    "e2e_r10_choices",
    "e2e_r10_output_type",
    "e2e_r10_elastic_size",
    "e2e_r10_masked",
    "e2e_r10_error_type",
    "e2e_r10_four_jobs",
    "e2e_r10_optional_dedup",
    "e2e_r10_no_concurrency",
    "e2e_r10_url_error",
    "e2e_r10_s3_content",
    "e2e_r10_secret_schedule",
)
#: Quoted by the wrapped error, never in the pipeline's source (a traceback quotes lines).
PASSWORD = "r10-hunter2-pw"
DSN = f"postgresql://r10user:{PASSWORD}@db.r10.invalid:5432/r10"
NOTE = "jane.doe@example.com"
#: A database URL a job's error quotes: only ``u:***@db`` may be served.
URL_SECRET = "SEKRET-r10e2e"
URL_DSN = f"postgresql://u:{URL_SECRET}@db/x"
#: An S3-compatible server, as the test reaches it and as the services do:
#: run_e2e_tests.sh sets these to the stack's e2e-s3 (moto). Unset (e2e_dev.sh, whose
#: images have no boto3), the S3 test does not run.
S3_ENDPOINT = os.getenv("E2E_S3_ENDPOINT", "")
S3_INTERNAL_ENDPOINT = os.getenv("E2E_S3_INTERNAL_ENDPOINT", S3_ENDPOINT)
S3_BUCKET = os.getenv("E2E_S3_BUCKET", "reflowfy-e2e")
S3_KEY_ID = os.getenv("E2E_S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET = os.getenv("E2E_S3_SECRET_ACCESS_KEY", "minioadmin")


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    # run_e2e_tests.sh waits for the manager, not the API: the first test of this file
    # may find it still starting (the connection is accepted, then dropped).
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        deadline = time.time() + 60
        while True:
            try:
                if http.get("/health").status_code == 200:
                    break
            except httpx.TransportError:
                pass
            assert time.time() < deadline, f"the API at {API_URL} did not become healthy"
            time.sleep(1)
        yield http


@pytest.fixture(scope="module")
def es_index(check_elasticsearch: None) -> Iterator[str]:
    """An index of its own: ``DOCS`` documents, ``n`` mapped as long."""
    from elasticsearch import Elasticsearch, helpers

    index = f"e2e-r10-{uuid.uuid4().hex[:8]}"
    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    try:
        es.indices.create(
            index=index,
            mappings={"properties": {"n": {"type": "long"}}},
            settings={"number_of_shards": 1, "number_of_replicas": 0},
        )
        helpers.bulk(
            es, ({"_index": index, "_source": {"n": n}} for n in range(DOCS)), refresh=True
        )
        yield index
        es.options(ignore_status=404).indices.delete(index=index)
    finally:
        es.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params}
    resp = manager.post("/run", json=body)
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _one_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline; its execution id, stats and job row, the job in ``state``."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == state, stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == state, job
    return execution_id, stats, job


def _run_path(api: httpx.Client, pipeline: str) -> str:
    listed = api.get("/pipelines").json()["pipelines"]
    return str(next(p["run_path"] for p in listed if p["name"] == pipeline))


def _failed_metric(pipeline: str, error_type: str) -> Optional[float]:
    """``reflowfy_jobs_failed_total`` for ``pipeline`` and ``error_type``, summed over the
    manager and, when one is up, the worker (the job fails in whichever ran it); None when
    neither has the series."""
    texts = [httpx.get(f"{REFLOW_MANAGER_URL}/metrics", timeout=10).text]
    try:
        texts.append(httpx.get(WORKER_METRICS_URL, timeout=5.0).text)
    except httpx.HTTPError:
        pass  # local mode: no worker
    series = re.compile(
        r"^reflowfy_jobs_failed_total\{(?=[^}]*pipeline=\"" + re.escape(pipeline) + r"\")"
        r"(?=[^}]*error_type=\"" + re.escape(error_type) + r"\")[^}]*\}\s+([0-9.e+]+)$",
        re.MULTILINE,
    )
    found = [float(m.group(1)) for text in texts for m in series.finditer(text)]
    return sum(found) if found else None


# ---------------------------------------------------------------------------
# 1. int and bool choices on the API run route
# ---------------------------------------------------------------------------


class TestChoicesOnTheRunRoute:
    def test_int_and_bool_choices_from_the_query_string_reach_the_run_typed(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("choices")

        response = api.post(
            _run_path(api, "e2e_r10_choices"), params={"run": run, "shard": "2", "flag": "true"}
        )

        # Both were a 422 for every value the Swagger dropdown offered: "2" is not 2.
        assert response.status_code == 200, response.text
        stats = _wait(manager, str(response.json()["execution_id"]))
        assert stats["state"] == "completed", stats
        (request,) = _gaps(run, "choices")
        body = request["body"]
        assert (body["shard"], body["shard_type"]) == (2, "int"), body
        assert (body["flag"], body["flag_type"]) == (True, "bool"), body

    def test_the_other_choices_and_the_bool_default(
        self, manager: httpx.Client, api: httpx.Client
    ) -> None:
        run = _run_key("choices1")

        response = api.post(_run_path(api, "e2e_r10_choices"), params={"run": run, "shard": "1"})

        assert response.status_code == 200, response.text
        stats = _wait(manager, str(response.json()["execution_id"]))
        assert stats["state"] == "completed", stats
        (request,) = _gaps(run, "choices")
        body = request["body"]
        assert (body["shard"], body["shard_type"]) == (1, "int"), body
        assert (body["flag"], body["flag_type"]) == (False, "bool"), body

    @pytest.mark.parametrize(
        "query",
        [{"shard": "3"}, {"shard": "two"}, {"shard": "1", "flag": "maybe"}, {}],
        ids=["out_of_range", "not_a_number", "not_a_bool", "missing_required"],
    )
    def test_a_value_that_is_not_a_choice_is_a_422(
        self, api: httpx.Client, query: Dict[str, str]
    ) -> None:
        run = _run_key("choicebad")

        response = api.post(_run_path(api, "e2e_r10_choices"), params={"run": run, **query})

        assert response.status_code == 422, response.text
        time.sleep(2)
        assert _gaps(run, "choices") == []


# ---------------------------------------------------------------------------
# 2. a BaseTransformation's output_type is one record's type
# ---------------------------------------------------------------------------


class TestOutputType:
    def test_a_record_typed_output_type_is_checked_and_passes(self, manager: httpx.Client) -> None:
        run = _run_key("outtype")

        _, _, job = _one_job(manager, "e2e_r10_output_type", {"run": run}, "completed")

        bodies = sorted((r["body"]["id"], r["body"]["label"]) for r in _gaps(run, "labeled"))
        assert bodies == [(1, "item-1"), (2, "item-2")], bodies
        assert job["stats"]["records_output"] == 2, job["stats"]

    def test_a_record_that_breaks_it_fails_the_job_naming_the_step(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("outbroken")

        _, _, job = _one_job(
            manager, "e2e_r10_output_type", {"run": run, "scenario": "broken"}, "failed"
        )

        message = job["error_message"] or ""
        assert "Transformation 'e2e_r10_label' failed" in message, job
        assert "does not match R10Labeled" in message, job
        assert "label" in message, job
        assert job["stats"]["error_type"] == "StepOutputError", job["stats"]
        assert _gaps(run, "labeled") == []


# ---------------------------------------------------------------------------
# 3. elastic size below 1; error text without passwords and bound values
# ---------------------------------------------------------------------------


class TestElasticSize:
    @pytest.mark.parametrize("scenario", ["template", "direct"])
    def test_size_zero_fails_the_run_at_planning(
        self, manager: httpx.Client, es_index: str, scenario: str
    ) -> None:
        run = _run_key(f"essize{scenario}")

        execution_id = _start(
            manager,
            "e2e_r10_elastic_size",
            {"run": run, "index": es_index, "size": 0, "scenario": scenario},
        )
        stats = _wait(manager, execution_id)

        # size=0 read nothing and the run completed as no_data, as if the index were empty.
        assert stats["state"] == "failed", stats
        assert not stats.get("no_data"), stats
        message = stats.get("error_message") or ""
        assert "elastic_source: size must be an int >= 1" in message, stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "es") == []


def _error_fields(manager: httpx.Client, execution_id: str) -> List[str]:
    """The error_message and error_traceback of every failed job, from /errors and /jobs."""
    errors = manager.get(f"/executions/{execution_id}/errors")
    assert errors.status_code == 200, errors.text
    jobs = _jobs(manager, execution_id)
    texts: List[str] = []
    for row in [*errors.json(), *jobs]:
        texts += [row.get("error_message") or "", row.get("error_traceback") or ""]
    return texts


class TestErrorTextMasking:
    def test_a_wrapped_error_quoting_a_password_and_bound_values_is_masked(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("maskwrap")

        execution_id, _, job = _one_job(
            manager,
            "e2e_r10_masked",
            {"run": run, "scenario": "wrapped", "dsn": DSN, "note": NOTE},
            "failed",
        )

        # The stored traceback held both, and /errors and /jobs served it.
        texts = _error_fields(manager, execution_id)
        joined = "\n".join(texts)
        assert "e2e_r10 lookup failed" in joined, texts
        assert "r10user:***@db.r10.invalid" in joined, texts  # the URL is kept, masked
        assert PASSWORD not in joined, texts
        assert "jane" not in joined, texts
        assert "[parameters:" not in joined, texts
        assert PASSWORD not in manager.get(f"/executions/{execution_id}/errors").text
        assert job["stats"]["error_type"] == "ConnectionError", job["stats"]
        assert _gaps(run, "masked") == []

    def test_a_database_errors_bound_value_is_not_served(
        self, manager: httpx.Client, check_postgres: None
    ) -> None:
        run = _run_key("maskdb")

        execution_id, _, job = _one_job(
            manager, "e2e_r10_masked", {"run": run, "scenario": "db", "note": NOTE}, "failed"
        )

        # Postgres quotes the value, repeats it on "LINE 1:" and SQLAlchemy appends
        # [parameters: …]: the traceback the worker stored held all three.
        texts = _error_fields(manager, execution_id)
        joined = "\n".join(texts)
        assert "invalid input syntax for type integer" in joined, texts
        assert "jane" not in joined, texts
        assert "[parameters:" not in joined, texts
        assert "LINE 1:" not in joined, texts
        errors_text = manager.get(f"/executions/{execution_id}/errors").text
        assert "jane" not in errors_text, errors_text
        assert job["stats"]["error_type"] == "DataError", job["stats"]


# ---------------------------------------------------------------------------
# 4. a failed job is counted under what the wrapper holds
# ---------------------------------------------------------------------------


class TestFailureType:
    @pytest.mark.parametrize(
        "scenario,error_type,history",
        [
            ("value", "ValueError", ["ValueError"]),
            ("connection", "ConnectionError", ["ConnectionError", "ConnectionError"]),
            ("key", "KeyError", ["KeyError"]),
        ],
    )
    def test_the_wrapped_error_is_the_jobs_error_type_and_metric_label(
        self, manager: httpx.Client, scenario: str, error_type: str, history: List[str]
    ) -> None:
        run = _run_key(f"etype{scenario}")
        before = _failed_metric("e2e_r10_error_type", error_type) or 0.0

        _, _, job = _one_job(
            manager, "e2e_r10_error_type", {"run": run, "scenario": scenario}, "failed"
        )

        # error_type, error_history and the counter said TransformationError /
        # RecordDestinationError, so a bug and an outage looked the same.
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["error_type"] == error_type, stats
        assert [e["type"] for e in stats["error_history"]] == history, stats
        assert stats["retry_count"] == len(history) - 1, stats
        after = _failed_metric("e2e_r10_error_type", error_type)
        assert after is not None and after >= before + 1, (before, after)
        assert _gaps(run, "errtype") == []

    def test_no_failure_is_counted_as_the_wrapper(self, manager: httpx.Client) -> None:
        run = _run_key("etypewrap")
        _one_job(manager, "e2e_r10_error_type", {"run": run, "scenario": "value"}, "failed")

        assert _failed_metric("e2e_r10_error_type", "TransformationError") is None
        assert _failed_metric("e2e_r10_error_type", "RecordDestinationError") is None

    def test_a_failed_job_of_four_leaves_the_other_three_to_run(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("four")

        execution_id = _start(manager, "e2e_r10_four_jobs", {"run": run, "fail_id": 2})
        stats = _wait(manager, execution_id)

        # reflowfy test stops at the failed job; a run does not.
        assert stats["state"] == "failed", stats
        jobs = _jobs(manager, execution_id)
        assert sorted(j["state"] for j in jobs) == ["completed"] * 3 + ["failed"], jobs
        assert sorted(r["body"]["id"] for r in _gaps(run, "four")) == [1, 3, 4]
        (failed,) = [j for j in jobs if j["state"] == "failed"]
        assert failed["stats"]["error_type"] == "ValueError", failed["stats"]
        assert "no mapping found for [nope]" in (failed["error_message"] or ""), failed


# ---------------------------------------------------------------------------
# 5. dedup: a failed optional destination's claims are given back
# ---------------------------------------------------------------------------


def _ok_ids(run: str, name: str) -> List[Any]:
    """The ids of the records the mock accepted (200) at ``/gaps/{run}/{name}``."""
    return sorted(r["body"]["id"] for r in _gaps(run, name) if r["status"] == 200)


class TestOptionalDestinationDedup:
    def test_a_failed_optional_destination_gets_the_records_on_the_next_run(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("optdedup")

        _, first_stats, first = _one_job(
            manager, "e2e_r10_optional_dedup", {"run": run, "opt_down": True}, "completed"
        )

        assert first["stats"]["destinations_failed_optional"] >= 1, first["stats"]
        assert first_stats["jobs_failed"] == 0, first_stats
        assert _ok_ids(run, "req") == [1, 2, 3]
        assert _ok_ids(run, "opt") == []
        assert _gaps(run, "opt"), "the optional destination was not even tried"

        _, _, second = _one_job(manager, "e2e_r10_optional_dedup", {"run": run}, "completed")

        # Its claims were kept: the second run dropped every record as already written
        # there, and the recovered destination never got them.
        assert _ok_ids(run, "opt") == [1, 2, 3]
        assert _ok_ids(run, "req") == [1, 2, 3]  # each once over both runs
        assert len(_gaps(run, "req")) == 3, _gaps(run, "req")
        assert not second["stats"].get("destinations_failed_optional"), second["stats"]

        third_id = _start(manager, "e2e_r10_optional_dedup", {"run": run})
        assert _wait(manager, third_id)["state"] == "completed"

        # Now written to both: a third run of the same records sends nothing.
        (third,) = _jobs(manager, third_id)
        assert third["state"] == "deduplicated", third
        assert _ok_ids(run, "opt") == [1, 2, 3]
        assert len(_gaps(run, "req")) == 3, _gaps(run, "req")


# ---------------------------------------------------------------------------
# 6. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R10_PIPELINES) <= names, sorted(set(R10_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round10_fixes" in line or "e2e_r10" in line]
    assert problems == [], problems


# ---------------------------------------------------------------------------
# 7. later fixes of this round
# ---------------------------------------------------------------------------


def test_a_step_with_no_concurrency_fails_the_job_instead_of_dropping_records(
    manager: httpx.Client,
) -> None:
    run = _run_key("noconc")

    _, stats, job = _one_job(manager, "e2e_r10_no_concurrency", {"run": run}, "failed")

    # concurrency = 0 started no worker: every record was dropped and the job completed.
    assert job["stats"]["error_type"] == "ValueError", job["stats"]
    message = job["error_message"] or ""
    assert "E2ER10NoConcurrency.concurrency: concurrency must be an integer >= 1" in message
    assert stats["jobs_failed"] == 1, stats
    time.sleep(1)
    assert _gaps(run, "noconc") == []


def test_a_failed_jobs_stats_error_hides_the_url_password(manager: httpx.Client) -> None:
    run = _run_key("urlerror")

    execution_id, _, job = _one_job(
        manager, "e2e_r10_url_error", {"run": run, "dsn": URL_DSN}, "failed"
    )

    # stats.error (and each error_history message) was stored and served in clear.
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == "RuntimeError", stats
    assert len(stats["error_history"]) == 1, stats  # a RuntimeError is not retried
    history: List[Dict[str, Any]] = stats["error_history"]
    texts: List[str] = [
        str(stats.get("error") or ""),
        *[str(e.get("message") or "") for e in history],
        str(job.get("error_message") or ""),
        str(job.get("error_traceback") or ""),
    ]
    assert all(text for text in texts), texts
    for text in texts[:3]:
        assert "u:***@db" in text, texts
    assert not any(URL_SECRET in text for text in texts), texts
    assert URL_SECRET not in manager.get(f"/executions/{execution_id}/jobs").text
    assert URL_SECRET not in manager.get(f"/executions/{execution_id}/errors").text
    assert _gaps(run, "urlerror") == []


_PREFLIGHT = {
    "Origin": "http://evil.example",
    "Access-Control-Request-Method": "GET",
    "Access-Control-Request-Headers": "authorization",
}


def test_cors_never_echoes_an_origin_with_credentials(
    manager: httpx.Client, api: httpx.Client
) -> None:
    # "*" with allow_credentials=True echoed any site back as trusted with credentials.
    for client, path in ((api, "/health"), (api, "/pipelines"), (manager, "/executions")):
        preflight = client.options(path, headers=_PREFLIGHT)
        assert preflight.headers.get("access-control-allow-origin") == "*", (
            path,
            dict(preflight.headers),
        )
        assert "access-control-allow-credentials" not in preflight.headers, path
        simple = client.get("/health", headers={"Origin": "http://evil.example"})
        assert simple.headers.get("access-control-allow-origin") == "*", dict(simple.headers)
        assert "access-control-allow-credentials" not in simple.headers


def _s3_params(run: str, prefix: str) -> Dict[str, Any]:
    return {
        "run": run,
        "s3_endpoint": S3_INTERNAL_ENDPOINT,
        "s3_bucket": S3_BUCKET,
        "s3_prefix": prefix,
        "s3_key_id": S3_KEY_ID,
        "s3_secret": S3_SECRET,
    }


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
    not S3_ENDPOINT, reason="no S3 in the E2E stack: set E2E_S3_ENDPOINT to an S3-compatible server"
)
def test_an_s3_object_that_does_not_parse_fails_naming_its_key(
    manager: httpx.Client, s3_objects: Any
) -> None:
    run = _run_key("s3")
    bad, empty = f"r10/{run}/bad/b.json", f"r10/{run}/empty/_SUCCESS"
    s3_objects(f"r10/{run}/bad/a.json", b'[{"id": 1}]')
    s3_objects(bad, b'{"id": nope')
    s3_objects(f"r10/{run}/empty/a.json", b'[{"id": 2}]')
    s3_objects(empty, b"")

    _, _, job = _one_job(
        manager, "e2e_r10_s3_content", _s3_params(run, f"r10/{run}/bad/"), "failed"
    )

    # A bare JSONDecodeError named no object; it names the key now, never the content.
    message = job["error_message"] or ""
    assert f"object {bad} is not valid json: JSONDecodeError" in message, job
    assert "nope" not in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == "S3ContentError", stats
    assert [e["type"] for e in stats["error_history"]] == ["S3ContentError"], stats  # no retry
    assert _gaps(run, "s3") == []

    # A zero-byte marker beside the data is no records, not a failed job.
    _one_job(manager, "e2e_r10_s3_content", _s3_params(run, f"r10/{run}/empty/"), "completed")
    assert [r["body"]["data"]["id"] for r in _gaps(run, "s3")] == [2]


def test_a_pipelines_schedule_params_are_masked_on_its_detail_route(
    manager: httpx.Client,
) -> None:
    response = manager.get("/pipelines/e2e_r10_secret_schedule")

    # /schedules masked these params; the pipeline's own route showed them in clear.
    assert response.status_code == 200, response.text
    (schedule,) = response.json()["schedules"]
    assert schedule["name"] == "yearly", schedule
    assert schedule["params"]["api_token"] == "***", schedule
    assert schedule["params"]["scope"] == "full", schedule
    assert "SEKRET" not in response.text
    listed = manager.get("/pipelines")
    assert listed.status_code == 200 and "SEKRET" not in listed.text
