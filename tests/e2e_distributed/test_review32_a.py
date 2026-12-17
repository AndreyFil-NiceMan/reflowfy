"""Review-32 findings, part A, on the distributed deployment and in a project that holds the
deployment's own pipelines (``pipelines/dist_review32_a_pipelines.py``): `reflowfy test` and
``reflowfy.testing`` run where an author runs them, the workers run the same pipelines.

1. `reflowfy test` parameters: credentials masked in everything printed; a wrong-typed ``-p``
   value shown, masked for a credential; a list's broken JSON says where; at the end of input
   the defaults are used and Enter leaves an optional parameter unset; a file of several
   pipelines with ``--no-input`` exits 2;
2. `reflowfy test` output: a failed optional destination is reported (and in ``--json``), as
   the workers count it in the job's ``destinations_failed_optional``; ``-l`` below the
   pushed records warns; a ``define_jobs`` generator is named; ``-v`` shows each job's own
   params (the share each worker job gets); a source a worker could not rebuild fails the
   preview, a literal credential is warned about without its value;
3. a Kafka dry run (`reflowfy test --dry-run`, ``run_pipeline(send=False)``) builds the keys
   and fails where the workers' send fails, sending nothing;
4. ``reflowfy.testing`` never reaches the live sink or Kafka by accident (outside
   ``mock_http``, a swallowed call, ``destination="real"`` to Kafka, a ``destination=`` typo,
   a mock with another query named), while the workers do call the sink;
5. ``--redact`` masks a PushPipeline's pushed records and per-job params in a saved fixture,
   which replays; a ``.json`` fixture that does not parse fails the project's pytest;
6. scaffolding in the distributed project: the compose file's ``host.docker.internal``, the
   starter pipeline's run route, the starter test's xfail only on the stub's own error,
   ``asyncio_mode``, and `skill install`'s docs address (query kept after ``/mcp``, a
   credential in it masked).
"""

import json
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List

import pytest
import yaml

from tests.cli import conftest as cli_harness
from tests.cli.conftest import Project, Result, run
from tests.e2e_distributed.conftest import SINK_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

PIPELINES = Path(__file__).parent / "pipelines" / "dist_review32_a_pipelines.py"
TERMINAL = ("completed", "failed", "cancelled")
# The harness points every proxy at a dead port; the live sink is reached directly.
DIRECT = {"NO_PROXY": "*", "no_proxy": "*"}
REDACTED = "<redacted>"
Params = Callable[..., Dict[str, Any]]


def flat(text: str) -> str:
    return " ".join(text.split())


def _with_pipelines(project: Project) -> None:
    project.write_pipeline("dist_review32_a_pipelines", PIPELINES.read_text())


def _test(project: Project, *args: str, input: Any = None) -> Result:
    return project.cli("test", *args, env=DIRECT, input=input)


def _project_pytest(project: Project, *args: str) -> Result:
    """The project's own tests, run as `uv run pytest` would, able to reach the live sink."""
    argv = [sys.executable, "-m", "pytest", "-q", "-p", "reflowfy_pytest"]
    argv += ["-p", "no:cacheprovider", "-p", "no:randomly", *args]
    return run(argv, project.path, {**project.env, **DIRECT})


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return job


# --------------------------------------------------------------------------------
# 1. reflowfy test parameters
# --------------------------------------------------------------------------------

TOKEN = "DIST-R32A-TOKEN-CANARY"
DSN_PASSWORD = "distr32apw"


def test_reflowfy_test_masks_credential_params_and_the_workers_get_the_same_run(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    args = ["dist_r32a_params", "--no-input", "-p", f"run={channel}", "-p", f"sink_url={SINK_URL}"]
    args += ["-p", f"api_token={TOKEN}", "-p", f"dsn=postgresql://u:{DSN_PASSWORD}@h/db"]

    shown = _test(project, *args, "-v")
    as_json = _test(project, *args, "--dry-run", "--json")

    assert shown.code == 0, str(shown)
    for result in (shown, as_json):
        assert TOKEN not in result.text and DSN_PASSWORD not in result.text, str(result)
    assert "api_token = '***' (--param)" in flat(shown.text), str(shown)
    assert "postgresql://u:***@h/db" in flat(shown.text), str(shown)
    reported = json.loads(as_json.out)["params"]
    assert (reported["api_token"], reported["dsn"]) == ("***", "postgresql://u:***@h/db")
    assert_exactly_once(sink, channel, [1, 2])  # the preview's send; the dry run sent nothing

    # The workers run the same parameters.
    workers = f"{channel}-svc"
    try:
        _one_job(
            manager,
            "dist_r32a_params",
            params(run=workers, api_token=TOKEN, dsn=f"postgresql://u:{DSN_PASSWORD}@h/db"),
            "completed",
        )
        assert_exactly_once(sink, workers, [1, 2])
    finally:
        sink.reset(workers)


def test_reflowfy_test_refuses_wrong_typed_values_and_broken_json_before_sending(
    project: Project, sink: Sink, channel: str
) -> None:
    _with_pipelines(project)
    base = ["dist_r32a_params", "--no-input", "-p", f"run={channel}", "-p", f"sink_url={SINK_URL}"]

    plain = _test(project, *base, "-p", "count=many")
    credential = _test(project, *base, "-p", "token_id=DIST-R32A-ID-CANARY")
    broken = _test(project, *base, "-p", "tags=[1,")

    assert plain.code == 2, str(plain)
    assert "--param count: Parameter 'count' must be integer, got 'many'" in flat(plain.text)
    assert credential.code == 2, str(credential)
    assert "Parameter 'token_id' must be integer" in flat(credential.text), str(credential)
    assert "DIST-R32A-ID-CANARY" not in credential.text, str(credential)
    assert broken.code == 2, str(broken)
    assert "--param tags: not valid JSON (Expecting value at character 4)" in flat(broken.text)
    assert sink.ids(channel) == []


def test_the_end_of_input_uses_defaults_and_enter_leaves_an_optional_unset(
    project: Project, channel: str
) -> None:
    _with_pipelines(project)

    # run, sink_url, then Enter for api_token and dsn; the input ends at token_id.
    result = _test(
        project, "dist_r32a_params", "--dry-run", "--json", input=f"{channel}\n{SINK_URL}\n\n\n"
    )

    assert result.code == 0, str(result)
    assert "No more input: using defaults" in flat(result.err), str(result)
    reported = json.loads(result.out)["params"]
    assert reported["run"] == channel and reported["sink_url"] == SINK_URL, reported
    assert reported["count"] == 2, reported
    assert not {"api_token", "dsn", "tags"} & set(reported), reported


def test_a_file_of_several_pipelines_with_no_input_exits_2(project: Project) -> None:
    _with_pipelines(project)

    result = _test(project, "src/pipelines/dist_review32_a_pipelines.py", "--no-input")

    assert result.code == 2, str(result)
    assert "pipelines in that file; name the one you want" in flat(result.text), str(result)


# --------------------------------------------------------------------------------
# 2. reflowfy test output
# --------------------------------------------------------------------------------


@pytest.fixture
def optional_channel(sink: Sink, channel: str) -> Any:
    name = f"{channel}-opt"
    sink.rules(name, fail_next=1000, fail_status=400)
    yield name
    sink.reset(name)


def test_a_failed_optional_destination_is_reported_as_the_workers_count_it(
    project: Project,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Params,
    optional_channel: str,
) -> None:
    _with_pipelines(project)
    args = ["dist_r32a_optional", "--no-input", "-p", 'records=[{"id": 1}, {"id": 2}]']
    args += ["-p", f"run={channel}", "-p", f"sink_url={SINK_URL}"]

    shown = _test(project, *args)
    as_json = _test(project, *args, "--json")

    assert shown.code == 0, str(shown)
    text = flat(shown.text)
    assert "1 optional destination(s) failed (ApiDestination)" in text, str(shown)
    assert "records sent, but 1 optional destination(s) failed" in text, str(shown)
    assert as_json.code == 0, str(as_json)
    batches = json.loads(as_json.out)["batches"]
    assert [b["destinations_failed_optional"] for b in batches] == [1], batches

    sink.reset(channel)
    job = _one_job(
        manager, "dist_r32a_optional", params(records=[{"id": 1}, {"id": 2}]), "completed"
    )
    assert job["stats"]["destinations_failed_optional"] == 1, job["stats"]
    assert_exactly_once(sink, channel, [1, 2])
    assert sink.ids(optional_channel) == []


def test_a_limit_below_the_pushed_records_warns_and_sends_only_those(
    project: Project, sink: Sink, channel: str
) -> None:
    _with_pipelines(project)
    pushed = json.dumps([{"id": i} for i in range(1, 6)])

    result = _test(
        project,
        "dist_r32a_push",
        "--no-input",
        "-l",
        "2",
        "-p",
        f"records={pushed}",
        "-p",
        f"run={channel}",
        "-p",
        f"sink_url={SINK_URL}",
    )

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "--limit 2: previewing the first 2 of 5 pushed records; production runs all 5" in text
    assert_exactly_once(sink, channel, [1, 2])


def test_a_define_jobs_generator_is_named_and_the_workers_run_its_jobs(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)

    result = _test(project, "dist_r32a_jobs", "--no-input", "--dry-run", "-p", f"run={channel}")

    assert result.code == 0, str(result)
    (source_line,) = [line for line in result.text.splitlines() if "Source:" in line]
    assert "jobs planned by DistR32aJobs.define_jobs" in source_line, source_line
    assert "0x" not in source_line, source_line

    execution = manager.run("dist_r32a_jobs", params())
    assert manager.wait(execution, timeout=180)["state"] == "completed"
    assert_exactly_once(sink, channel, [1, 2])


def test_verbose_shows_each_jobs_own_share_as_each_worker_job_gets_it(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    pushed = [{"id": i} for i in (1, 2, 3)]
    args = ["dist_r32a_keyed", "--no-input", "-v", "--dry-run", "-p", f"run={channel}"]

    result = _test(project, *args, "-p", f"records={json.dumps(pushed)}")

    assert result.code == 0, str(result)
    assert result.text.count("runtime_params:") == 2, str(result)
    text = flat(result.text)
    assert "pushed_records = [{'id': 1}, {'id': 2}]" in text, text
    assert "pushed_records = [{'id': 3}]" in text, text
    assert not re.search(r"^\s*records = \[.*\]$", result.text, re.MULTILINE), str(result)

    execution = manager.run("dist_r32a_keyed", params(records=pushed))
    assert manager.wait(execution, timeout=180)["state"] == "completed"
    assert_exactly_once(sink, channel, [1, 2, 3])
    shares = sorted(b["meta"]["pushed"] for b in sink.batches(channel))
    assert shares == [[1, 2], [3]], shares


def test_sources_are_serialized_as_the_manager_does(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    base = ["dist_r32a_sources", "--no-input", "-p", f"run={channel}", "-p", f"sink_url={SINK_URL}"]

    rebuild = _test(project, *base, "-p", "kind=rebuild")
    literal = _test(project, *base, "-p", "kind=literal")

    assert rebuild.code == 1, str(rebuild)
    assert "DistR32aCannotRebuild cannot be rebuilt on a worker" in flat(rebuild.text)
    assert literal.code == 0, str(literal)
    assert "field 'token' holds a literal credential" in flat(literal.text), str(literal)
    assert "dist-r32a-literal-tok" not in literal.text, str(literal)
    assert_exactly_once(sink, channel, [1, 2])

    # The workers rebuild the literal one and deliver the same records.
    workers = f"{channel}-svc"
    try:
        _one_job(manager, "dist_r32a_sources", params(run=workers), "completed")
        assert_exactly_once(sink, workers, [1, 2])
    finally:
        sink.reset(workers)


# --------------------------------------------------------------------------------
# 3. a Kafka dry run
# --------------------------------------------------------------------------------

KEY_ERROR = "kafka_destination: key placeholder {tenant} has no matching field on record 2 of 2"

SEND_FALSE = """
from reflowfy.testing import run_pipeline

PARAMS = {{"run": {run!r}}}


def test_send_false_builds_the_keys_and_passes():
    result = run_pipeline("dist_r32a_kafka", params=PARAMS, send=False)
    assert result.ok, result.error


def test_send_false_fails_where_the_send_would():
    result = run_pipeline("dist_r32a_kafka", params={{**PARAMS, "complete": "no"}}, send=False)
    assert {expected!r} in str(result.error), str(result.error)
"""


def test_a_kafka_dry_run_fails_where_the_workers_send_fails(
    project: Project, manager: Manager, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    # Nothing listens on the default bootstrap (127.0.0.1:1): a run that tried to send
    # would fail on the connection, not pass or fail on the key.
    complete = _test(project, "dist_r32a_kafka", "--no-input", "--dry-run", "-p", f"run={channel}")
    missing = _test(
        project,
        "dist_r32a_kafka",
        "--no-input",
        "--dry-run",
        "-p",
        f"run={channel}",
        "-p",
        "complete=no",
    )
    project.write(
        "tests/test_dist_r32a_send_false.py",
        SEND_FALSE.format(run=channel, expected=KEY_ERROR),
    )
    toolkit = _project_pytest(project, "tests/test_dist_r32a_send_false.py")

    assert complete.code == 0, str(complete)
    assert "Could not start a producer" not in complete.text, str(complete)
    assert missing.code == 1, str(missing)
    assert KEY_ERROR in flat(missing.text), str(missing)
    assert toolkit.code == 0, str(toolkit)
    assert "2 passed" in toolkit.out, str(toolkit)

    # The workers' send fails the same way, before it connects.
    job = _one_job(manager, "dist_r32a_kafka", params(complete="no"), "failed")
    assert KEY_ERROR in (job["error_message"] or ""), job
    assert "Could not start a producer" not in (job["error_message"] or ""), job


# --------------------------------------------------------------------------------
# 4. reflowfy.testing never reaches outside
# --------------------------------------------------------------------------------

OUTSIDE = """
import pytest

from reflowfy.testing import UnmockedCallError, apply_transformation, make_records, run_pipeline

from pipelines.dist_review32_a_pipelines import dist_r32a_lookup, dist_r32a_lookup_or_skip

PARAMS = {{"run": {run!r}, "sink_url": {sink_url!r}}}
USER_1 = {sink_url!r} + "/api/" + {run!r} + "/users/1"


def test_apply_transformation_outside_mock_http_raises():
    with pytest.raises(UnmockedCallError) as caught:
        apply_transformation(dist_r32a_lookup, make_records([{{"id": 1}}]), params=PARAMS)
    assert f"GET {{USER_1}}" in str(caught.value), str(caught.value)


def test_a_skipping_step_still_raises_the_unanswered_call():
    with pytest.raises(UnmockedCallError):
        apply_transformation(dist_r32a_lookup_or_skip, make_records([{{"id": 1}}]), params=PARAMS)


def test_a_call_the_pipeline_swallowed_with_try_is_raised():
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("dist_r32a_swallows", params={{**PARAMS, "how": "try"}})
    assert f"GET {{USER_1}}" in str(caught.value), str(caught.value)


def test_a_call_the_pipeline_skipped_is_raised():
    with pytest.raises(UnmockedCallError):
        run_pipeline("dist_r32a_swallows", params={{**PARAMS, "how": "skip"}})


def test_destination_real_to_kafka_is_refused_in_replay():
    kafka = {{**PARAMS, "bootstrap": "127.0.0.1:1"}}
    assert run_pipeline("dist_r32a_kafka", params=kafka).ok  # the capture needs no broker
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("dist_r32a_kafka", params=kafka, destination="real")
    assert "Kafka connection to 127.0.0.1:1" in str(caught.value), str(caught.value)


def test_a_destination_typo_is_refused():
    with pytest.raises(ValueError) as caught:
        run_pipeline("dist_r32a_swallows", params=PARAMS, destination="reel")
    assert "'capture', 'real' or a destination instance" in str(caught.value)


def test_a_mock_with_another_query_is_named(mock_http):
    mock_http.get(USER_1 + "?v=1", json={{}})
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("dist_r32a_swallows", params={{**PARAMS, "how": "plain"}})
    message = str(caught.value)
    assert f"Close: mock_http answers GET {{USER_1}}?v=1 with another query string" in message
"""


def test_reflowfy_testing_never_reaches_the_sink_the_workers_call(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # On the workers the swallowing step does call the sink, once per record.
    _one_job(manager, "dist_r32a_swallows", params(how="try"), "completed")
    assert sink.api_stats(channel)["calls"] == 2
    assert_exactly_once(sink, channel, [1, 2])

    toolkit_run = f"{channel}-tk"
    _with_pipelines(project)
    project.write(
        "tests/test_dist_r32a_outside.py", OUTSIDE.format(run=toolkit_run, sink_url=SINK_URL)
    )
    try:
        result = _project_pytest(project, "tests/test_dist_r32a_outside.py")

        assert result.code == 0, str(result)
        assert "7 passed" in result.out, str(result)
        assert sink.api_stats(toolkit_run)["calls"] == 0
        assert sink.ids(toolkit_run) == []
    finally:
        sink.reset(toolkit_run)
        sink.reset(f"api:{toolkit_run}")


# --------------------------------------------------------------------------------
# 5. fixtures: --redact, a fixture that does not parse
# --------------------------------------------------------------------------------


def test_redact_masks_pushed_records_and_per_job_params_and_the_fixtures_replay(
    project: Project, channel: str
) -> None:
    _with_pipelines(project)
    pushed = json.dumps([{"id": 1, "email": "a@dist-r32a-secret.io"}, {"id": 2, "email": "b@x"}])
    sink_params = ["-p", f"run={channel}", "-p", f"sink_url={SINK_URL}"]
    push_fixture = "tests/fixtures/dist_r32a_push.json"
    jobs_fixture = "tests/fixtures/dist_r32a_jobs.json"

    push = _test(
        project,
        "dist_r32a_push",
        "--no-input",
        *sink_params,
        "-p",
        f"records={pushed}",
        "--save-fixture",
        push_fixture,
        "--redact",
        "email",
    )
    jobs = _test(
        project,
        "dist_r32a_jobs",
        "--no-input",
        *sink_params,
        "--save-fixture",
        jobs_fixture,
        "--redact",
        "contact",
    )

    assert push.code == 0, str(push)
    stored = (project.path / push_fixture).read_text()
    assert "dist-r32a-secret.io" not in stored and "b@x" not in stored, stored
    records = json.loads(stored)["params"]["records"]
    assert records == [{"id": 1, "email": REDACTED}, {"id": 2, "email": REDACTED}], records
    assert jobs.code == 0, str(jobs)
    stored = (project.path / jobs_fixture).read_text()
    assert "dist-r32a-secret.io" not in stored, stored
    assert json.loads(stored)["job_params"] == [{"contact": REDACTED}, {"contact": REDACTED}]

    for name, fixture in (("dist_r32a_push", push_fixture), ("dist_r32a_jobs", jobs_fixture)):
        replayed = _test(project, name, "--no-input", "--fixture", fixture)
        assert replayed.code == 0, str(replayed)
        assert "Matches" in flat(replayed.text), str(replayed)


def test_a_fixture_that_does_not_parse_fails_the_projects_pytest(project: Project) -> None:
    _with_pipelines(project)
    project.write("tests/fixtures/dist_r32a_broken.json", '{"reflowfy_fixture": 1, "pipel')

    result = _project_pytest(project, "-v", "tests/fixtures")

    assert result.code == 1, str(result)
    assert (
        "FAILED tests/fixtures/dist_r32a_broken.json::test_fixture[dist_r32a_broken]" in result.out
    ), str(result)
    assert "is not valid JSON" in result.out, str(result)


# --------------------------------------------------------------------------------
# 6. scaffolding in the distributed project
# --------------------------------------------------------------------------------

ASYNC_TEST = """
import asyncio


async def test_an_async_test_runs_with_no_marker():
    await asyncio.sleep(0)
"""


def _mcp_urls(project: Project) -> List[str]:
    claude = json.loads((project.path / ".mcp.json").read_text())
    opencode = json.loads((project.path / "opencode.json").read_text())
    return [
        claude["mcpServers"]["reflowfy-docs"]["url"],
        opencode["mcp"]["reflowfy-docs"]["url"],
    ]


def test_the_scaffold_compose_and_starter_pipeline_in_the_distributed_project(
    project: Project,
) -> None:
    _with_pipelines(project)

    services = yaml.safe_load((project.path / "docker-compose.yml").read_text())["services"]
    for name in ("reflow-manager", "api"):
        assert services[name].get("extra_hosts") == ["host.docker.internal:host-gateway"], name
    starter = (project.path / "src/pipelines/my_pipeline.py").read_text()
    assert "/test endpoint" not in starter
    assert re.search(r"POST /pipelines/\w+/run", starter), starter
    pyproject = (project.path / "pyproject.toml").read_text()
    assert 'asyncio_mode = "auto"' in pyproject, pyproject

    project.write("tests/test_dist_r32a_async.py", ASYNC_TEST)
    async_run = _project_pytest(project, "tests/test_dist_r32a_async.py")
    assert async_run.code == 0, str(async_run)
    assert "1 passed" in async_run.out and "skipped" not in async_run.out, str(async_run)


def test_the_starter_test_xfails_only_on_the_stubs_own_error(project: Project) -> None:
    _with_pipelines(project)
    made = project.cli("new", "pipeline", "dist_r32a_new", "--push")
    assert made.code == 0, str(made)
    starter = "tests/test_dist_r32a_new.py"

    stub = _project_pytest(project, starter)
    assert stub.code == 0 and "1 xfailed" in stub.out, str(stub)

    path = project.path / "src/pipelines/dist_r32a_new.py"
    stub_error = 'raise PipelineError("define_destination is not implemented for dist_r32a_new")'
    assert stub_error in path.read_text()
    path.write_text(
        path.read_text().replace(stub_error, 'raise PipelineError("dist_r32a sink is down")')
    )
    broken = _project_pytest(project, starter)
    assert broken.code == 1, str(broken)
    assert "1 failed" in broken.out and "xfailed" not in broken.out, str(broken)
    assert "dist_r32a sink is down" in broken.text, str(broken)


def test_skill_install_keeps_a_docs_query_after_mcp_and_masks_a_credential(
    project: Project,
) -> None:
    _with_pipelines(project)

    with_token = project.cli(
        "skill", "install", "--force", "--docs-url", "https://docs.r32a.test/d?token=r32atok"
    )
    assert with_token.code == 0, str(with_token)
    assert _mcp_urls(project) == ["https://docs.r32a.test/d/mcp?token=r32atok"] * 2
    assert "r32atok" not in with_token.text, str(with_token)
    assert "https://docs.r32a.test/d/mcp?token=***" in flat(with_token.text), str(with_token)
    assert "The docs address carries a credential" in flat(with_token.text), str(with_token)

    ending = project.cli(
        "skill", "install", "--force", "--docs-url", "https://docs.r32a.test/mcp?x=1"
    )
    assert ending.code == 0, str(ending)
    assert _mcp_urls(project) == ["https://docs.r32a.test/mcp?x=1"] * 2
