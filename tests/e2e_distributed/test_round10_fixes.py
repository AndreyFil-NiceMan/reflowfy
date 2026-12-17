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
6. this round's pipelines load on the API with no problem reported.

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
)
PIPELINES = Path(__file__).parent / "pipelines" / "dist_round10_fixes_pipelines.py"
LOCAL = {"NO_PROXY": "localhost,127.0.0.1", "no_proxy": "localhost"}
#: Quoted by the wrapped error, never in the pipeline's source (a traceback quotes lines).
PASSWORD = "dist-r10-hunter2-pw"
DSN = f"postgresql://r10user:{PASSWORD}@db.r10.invalid:5432/r10"
NOTE = "jane.doe@example.com"
NOT_RUN = "stopped at this job: the plan's later jobs were not run"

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
