"""Review fixes, part A, over Kafka and real workers.

Pipelines: ``pipelines/dist_review_a_pipelines.py``.

1. a worker's per-record ``api_destination`` whose ``params_field`` no record of the job
   has (nested under ``data``) logs ``api_params_field_unmatched`` for the job and sends
   no query; one the records have is sent as the query and taken off the body, and logs
   nothing;
2. a job error raised through ``run_coroutine_sync`` on a worker (a sync step calling an
   async step's ``apply``) has no ``RuntimeError: no running event loop`` chained into
   the traceback stored on the job;
3. ``reflowfy test --dry-run`` (on the author's machine, against the live sink) builds
   each record's URL — directly or through a ``@destination(per_record=True)`` group —
   and sends nothing; where a record has no field for the URL it fails with the error the
   workers' send fails the same job with, and neither writes anything;
4. ``reflowfy validate`` in a project holding this suite's pipelines reports parameter
   declarations no run can satisfy and a six-field cron, while the deployable pipelines
   still load; ``reflowfy test`` of a batch step raising ``SkipRecord`` says what to do
   instead, the guidance the workers' failed job carries;
5. ``DATABASE_URL`` holding the chart's raw ``DATABASE_PASSWORD`` (``@``, ``:`` and ``/``)
   connects through the worker's own ``JobStore`` to the deployment's Postgres
   (``E2E_DIST_DATABASE_URL``), with a role made for the test.

The worker logs (1) are read from the workers' output (``E2E_DIST_WORKER_LOGS_CMD``, as in
``test_round3_fixes.py``): the stack's workers log to stdout. 4 runs in a project made for
the test: a pipeline with such a declaration in the deployment would break every "no
problems" check of the suite (``test_core_fixes.py``); ``validate`` lists what the API's
``GET /pipelines`` serves as ``problems`` (``project_problems()``).
"""

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Tuple

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url

from tests.cli import conftest as cli_harness
from tests.e2e.cli.test_review_cli_a import REFUSED, SIX_FIELD_CRON, UNSATISFIABLE
from tests.e2e_distributed.conftest import MANAGER_URL, SINK_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = vars(cli_harness)["_scaffold"]
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

WORKER_LOGS_CMD = os.getenv(
    "E2E_DIST_WORKER_LOGS_CMD",
    "for c in $(docker ps --format '{{.Names}}' | grep reflofy-e2e-worker); "
    'do docker logs --since 10m "$c" 2>&1; done',
)
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
PIPELINES = Path(__file__).parent / "pipelines" / "dist_review_a_pipelines.py"
REPO = Path(__file__).resolve().parents[2]
TERMINAL = ("completed", "failed", "cancelled")
LOCAL = {"NO_PROXY": "localhost,127.0.0.1", "no_proxy": "localhost"}

Params = Callable[..., Dict[str, Any]]


def flat(text: str) -> str:
    return " ".join(text.split())


def _one_job(
    manager: Manager, pipeline: str, params: Dict[str, Any], state: str
) -> Tuple[str, Dict[str, Any]]:
    """Run a one-job pipeline on the workers; its execution id and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, job


def _worker_lines(event: str, execution_id: str) -> List[str]:
    output = subprocess.run(
        WORKER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
    ).stdout
    return [
        line
        for line in output.splitlines()
        if f"event={event}" in line and f"execution_id={execution_id}" in line
    ]


def _worker_line(event: str, execution_id: str, timeout: float = 30) -> str:
    """The first worker output line of ``event`` for the execution."""
    deadline = time.time() + timeout
    while True:
        lines = _worker_lines(event, execution_id)
        if lines:
            return lines[0]
        assert time.time() < deadline, f"no {event} line for {execution_id} in the workers' output"
        time.sleep(1)


@pytest.fixture
def tenants(sink: Sink, channel: str) -> Iterator[Tuple[str, str]]:
    """The per-tenant channels ``dist_rva_dry`` writes to, cleaned up afterwards."""
    yield f"{channel}.a", f"{channel}.b"
    sink.reset(f"{channel}.a")
    sink.reset(f"{channel}.b")


# --------------------------------------------------------------------------------
# 1. a params_field no record has is reported
# --------------------------------------------------------------------------------


class TestParamsFieldUnmatched:
    def test_a_params_field_nested_under_data_is_logged_on_the_worker(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ) -> None:
        top, _ = _one_job(manager, "dist_rva_params_field", params(scenario="top"), "completed")
        assert_exactly_once(sink, channel, [1, 2])
        queries = sorted(json.dumps(b["meta"]["query"]) for b in sink.batches(channel))
        # Taken from each record and sent as its query.
        assert queries == [json.dumps({"tag": ["a"]}), json.dumps({"tag": ["b"]})], queries
        sink.reset(channel)

        nested, _ = _one_job(
            manager, "dist_rva_params_field", params(scenario="nested"), "completed"
        )

        assert_exactly_once(sink, channel, [1, 2])
        assert [b["meta"]["query"] for b in sink.batches(channel)] == [{}, {}]
        # Nested under "data" it is not a top-level key: ignored without a word.
        line = _worker_line("api_params_field_unmatched", nested)
        assert "params_field 'query' is on none of the 2 records" in line, line
        # The run whose records have it logged nothing (its worker output came first).
        assert _worker_lines("api_params_field_unmatched", top) == []


# --------------------------------------------------------------------------------
# 2. no "no running event loop" chained to a worker's job error
# --------------------------------------------------------------------------------


def test_an_error_through_run_coroutine_sync_on_a_worker_has_no_loop_probe_in_its_traceback(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, job = _one_job(manager, "dist_rva_async_inner", params(), "failed")

    traceback = job.get("error_traceback") or ""
    assert "dist rva inner async step failed" in traceback, job
    assert "run_coroutine_sync" in traceback, traceback  # it went through it
    # Every such traceback began with this, read as a framework bug.
    assert "no running event loop" not in traceback, traceback
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 3. a dry run builds what the workers' send would
# --------------------------------------------------------------------------------


def _dry_run(project: Any, channel: str, to: str, complete: str, *extra: str) -> Any:
    project.write_pipeline("dist_review_a", PIPELINES.read_text())
    return project.cli(
        "test",
        "dist_rva_dry",
        "--no-input",
        *extra,
        "-p",
        f"run={channel}",
        "-p",
        f"sink_url={SINK_URL}",
        "-p",
        f"to={to}",
        "-p",
        f"complete={complete}",
        env=LOCAL,
    )


def _a_dry_run_sends_nothing_and_the_workers_send_to_each_records_url(
    project: Any,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    tenants: Tuple[str, str],
    to: str,
) -> None:
    dry = _dry_run(project, channel, to, "yes", "--dry-run")

    assert dry.code == 0, str(dry)
    assert sink.ids(tenants[0]) == [] and sink.ids(tenants[1]) == []

    _one_job(manager, "dist_rva_dry", params(to=to, complete="yes"), "completed")

    assert_exactly_once(sink, tenants[0], [1])
    assert_exactly_once(sink, tenants[1], [2])


def test_a_dry_run_sends_nothing_and_the_workers_send_to_each_records_url_api(
    project: Any,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    tenants: Tuple[str, str],
) -> None:
    _a_dry_run_sends_nothing_and_the_workers_send_to_each_records_url(
        project, manager, sink, channel, params, tenants, "api"
    )


def test_a_dry_run_sends_nothing_and_the_workers_send_to_each_records_url_routed(
    project: Any,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    tenants: Tuple[str, str],
) -> None:
    _a_dry_run_sends_nothing_and_the_workers_send_to_each_records_url(
        project, manager, sink, channel, params, tenants, "routed"
    )


def _a_dry_run_fails_where_the_workers_send_fails(
    project: Any,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    tenants: Tuple[str, str],
    to: str,
) -> None:
    expected = "api_destination: url placeholder {tenant} has no matching field on record 2 of 2"

    dry = _dry_run(project, channel, to, "no", "--dry-run")
    _, job = _one_job(manager, "dist_rva_dry", params(to=to), "failed")

    # The dry run printed the records and passed; only the workers' send failed.
    assert dry.code == 1, str(dry)
    assert expected in flat(dry.text), str(dry)
    assert expected in (job["error_message"] or ""), job
    # Every record's URL is built before the first request: nothing was written.
    assert sink.ids(tenants[0]) == [] and sink.ids(tenants[1]) == []


def test_a_dry_run_fails_where_the_workers_send_fails_api(
    project: Any,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    tenants: Tuple[str, str],
) -> None:
    _a_dry_run_fails_where_the_workers_send_fails(
        project, manager, sink, channel, params, tenants, "api"
    )


def test_a_dry_run_fails_where_the_workers_send_fails_routed(
    project: Any,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    tenants: Tuple[str, str],
) -> None:
    _a_dry_run_fails_where_the_workers_send_fails(
        project, manager, sink, channel, params, tenants, "routed"
    )


# --------------------------------------------------------------------------------
# 4. declarations no run can satisfy; SkipRecord in a batch step
# --------------------------------------------------------------------------------


def test_validate_in_the_distributed_project_reports_declarations_no_run_can_satisfy(
    project: Any,
) -> None:
    project.write_pipeline("dist_review_a", PIPELINES.read_text())
    deployed = {p["name"] for p in httpx.get(f"{MANAGER_URL}/pipelines", timeout=10).json()}
    ours = {"dist_rva_params_field", "dist_rva_async_inner", "dist_rva_dry", "dist_rva_batch_skip"}
    clean = project.cli("validate")
    assert clean.code == 0, str(clean)
    assert ours <= deployed, sorted(ours - deployed)

    project.write_pipeline("cli_rva_unsatisfiable", UNSATISFIABLE)
    project.write_pipeline("cli_rva_cron", SIX_FIELD_CRON)
    listed = project.cli("validate")

    # They loaded, and every run (or every run not overriding the default) was refused.
    assert listed.code == 1, str(listed)
    out = flat(listed.out)
    for line in REFUSED:
        assert line in out, out
    assert "schedule 'nightly' has invalid cron expression: '0 0 1 * * *'" in out, out
    assert "this one has 6 fields" in out, out
    assert "7 problem(s) found" in out, out
    shown = {line[2:].strip() for line in listed.out.splitlines() if line.startswith("✓ ")}
    assert ours <= shown, shown


def test_skip_record_in_a_batch_step_says_what_to_do_in_the_cli_and_on_the_worker(
    project: Any, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    guidance = "Filter the record out of the list instead, or raise SkipJob"
    project.write_pipeline("dist_review_a", PIPELINES.read_text())

    shown = project.cli(
        "test",
        "dist_rva_batch_skip",
        "--no-input",
        "-p",
        f"run={channel}",
        "-p",
        f"sink_url={SINK_URL}",
        env=LOCAL,
    )
    _, job = _one_job(manager, "dist_rva_batch_skip", params(), "failed")

    # The CLI showed only "SkipRecord: dist rva not wanted", the user's own text.
    assert shown.code == 1, str(shown)
    assert "SkipRecord: dist rva not wanted" in flat(shown.out), str(shown)
    assert guidance in flat(shown.out), str(shown)
    assert guidance in (job["error_message"] or ""), job
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 5. DATABASE_PASSWORD percent-encoded into DATABASE_URL, on the worker's JobStore
# --------------------------------------------------------------------------------

#: Connects as a worker does (JobStore builds its engine from database_url()) and prints
#: the host it reached and the role it is; never the URL.
CONNECT = (
    "import asyncio\n"
    "from sqlalchemy import text\n"
    "from reflowfy.worker.job_store import JobStore\n"
    "async def main():\n"
    "    store = JobStore()\n"
    "    async with store._engine.connect() as connection:\n"
    "        user = (await connection.execute(text('select current_user'))).scalar()\n"
    "    print(store._engine.url.host, user)\n"
    "    await store._engine.dispose()\n"
    "asyncio.run(main())\n"
)


@pytest.fixture
def role_with_url_characters() -> Iterator[Tuple[str, str]]:
    """A login role on the deployment's Postgres whose password holds '@', ':' and '/'."""
    admin = create_engine(DATABASE_URL, isolation_level="AUTOCOMMIT")
    role = f"dist_rva_{uuid.uuid4().hex[:10]}"
    password = f"rva@{uuid.uuid4().hex[:8]}:p/w"
    with admin.connect() as connection:
        # Not text(): it reads ":p" in the password as a bind parameter.
        connection.exec_driver_sql(f"CREATE ROLE {role} LOGIN PASSWORD '{password}'")
    try:
        yield role, password
    finally:
        with admin.connect() as connection:
            connection.exec_driver_sql(f"DROP ROLE IF EXISTS {role}")
        admin.dispose()


def _connect_as_a_worker(url: str, password: str, with_password: bool) -> Any:
    env = {k: v for k, v in os.environ.items() if k not in ("DATABASE_URL", "DATABASE_PASSWORD")}
    env["DATABASE_URL"] = url
    if with_password:
        env["DATABASE_PASSWORD"] = password
    return subprocess.run(
        [sys.executable, "-c", CONNECT],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_the_charts_raw_password_in_the_url_connects_the_workers_job_store(
    role_with_url_characters: Tuple[str, str],
) -> None:
    role, password = role_with_url_characters
    admin = make_url(DATABASE_URL)
    # As the chart builds it: postgresql://user:$(DATABASE_PASSWORD)@host…, verbatim.
    url = f"postgresql://{role}:{password}@{admin.host}:{admin.port}/{admin.database}"

    connected = _connect_as_a_worker(url, password, with_password=True)
    without = _connect_as_a_worker(url, password, with_password=False)

    output = (connected.stdout + connected.stderr).replace(password, "<password>")
    assert connected.returncode == 0, output
    assert connected.stdout.split() == [str(admin.host), role], output
    # The '@' in the password moved the host: the same URL, not encoded, fails.
    assert without.returncode != 0, "the raw URL connected without DATABASE_PASSWORD"


# --------------------------------------------------------------------------------
# 6. reflowfy test of a push run whose every job fails exits 1
# --------------------------------------------------------------------------------

ALL_FAIL = """
from typing import Any, List

from reflowfy import PushPipeline, RuntimeParams, api_destination, destination


class DistRvaAllFail(PushPipeline[RuntimeParams]):
    name = "dist_rva_all_fail"
    records_per_job = 1

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        # No pushed record has a "tenant": every job fails before its request.
        @destination(per_record=True)
        def each(record: Any, params: Any) -> Any:
            return api_destination(url="SINK/record/rva-all-fail/{tenant}")

        return each
"""


def test_reflowfy_test_of_a_push_run_whose_every_job_fails_exits_one(project: Any) -> None:
    # Some failed jobs of several are tolerated; every job failing processed nothing.
    project.write_pipeline("dist_rva_all_fail", ALL_FAIL.replace("SINK", SINK_URL))
    records = ",".join(json.dumps({"id": i}) for i in range(3))
    args = ["test", "dist_rva_all_fail", "--no-input", "-p", f"records={records}"]

    text = project.cli(*args, env=LOCAL)
    as_json = project.cli(*args, "--json", env=LOCAL)

    assert text.code == 1, str(text)
    assert "Job 3/3" in text.text, str(text)
    assert "has no matching field" in flat(text.text), str(text)
    assert as_json.code == 1, str(as_json)
    payload = as_json.json
    assert payload["ok"] is False
    assert [b["ok"] for b in payload["batches"]] == [False, False, False]
