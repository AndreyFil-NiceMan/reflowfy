"""User-testing fixes the review found only filler for, checked on the distributed deployment
and in a project that holds the deployment's own pipelines
(``pipelines/dist_review_b_pipelines.py``).

1. A ``SkipRecord``'s / ``SkipJob``'s ``extra=`` fields are in the text log format: the
   workers' own output (the stack's workers log text to stdout) and ``reflowfy test``'s;
2. ``reflowfy.testing`` never reaches outside by accident: ``apply_transformation`` of a
   step that calls the live sink raises ``UnmockedCallError`` and the sink sees no call
   (the same step on the workers does call it); ``run_pipeline(destination="real")`` to
   Kafka is refused in replay mode;
3. ``reflowfy test --save-fixture`` keeps credentials out of the file (a credential-named
   parameter, the destination's ``Cookie`` header and URL key, a request's ``api_key``
   query value), and the fixture replays without the live sink;
4. ``reflowfy.testing``'s input checks on the deployed PushPipeline: an undeclared param
   names the close one, a dict or a string as records is refused, a count assert names a
   failed run, and any iterable of records runs — and sends to the live sink as the
   workers do;
5. ``reflowfy build`` / ``run --build`` / ``deploy`` from the distributed project, with a
   ``docker`` / ``helm`` / ``oc`` stand-in on PATH: the base-image check, ``IMAGE_TAG``, the
   no-push message, the ``uv.lock`` hint, the secrets in a private values file (the API
   token from ``REFLOWFY_API_TOKEN``), ``--api-token-secret``, the open-Routes warning;
6. a parameter named like the run route's own and a schedule whose params the pipeline
   refuses are project problems: ``reflowfy validate`` and an API started from that project
   against the deployment's manager (``GET /pipelines`` ``problems``) report them, and the
   other pipelines' routes still run on the workers. The broken pipelines live only in the
   test's own project: on the deployment they would be a problem for every other test.
"""

import json
import os
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.cli import conftest as cli_harness
from tests.cli.conftest import Project, Result, run
from tests.e2e_distributed.conftest import MANAGER_URL, SINK_URL
from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

# The CLI harness's fixtures, shared rather than copied.
_scaffold = cli_harness._scaffold
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
# The workers' output (the stack's workers log text to stdout).
WORKER_LOGS_CMD = os.getenv(
    "E2E_DIST_WORKER_LOGS_CMD",
    "for c in $(docker ps --format '{{.Names}}' | grep reflofy-e2e-worker); "
    'do docker logs --since 10m "$c" 2>&1; done',
)
PIPELINES = Path(__file__).parent / "pipelines" / "dist_review_b_pipelines.py"
TERMINAL = ("completed", "failed", "cancelled")
# The harness points every proxy at a dead port; the live sink and manager are reached
# directly.
DIRECT = {"NO_PROXY": "*", "no_proxy": "*"}


def flat(text: str) -> str:
    return " ".join(text.split())


def _with_pipelines(project: Project) -> None:
    project.write_pipeline("dist_review_b_pipelines", PIPELINES.read_text())


def _project_pytest(project: Project, *args: str) -> Result:
    """The project's own tests, run as `uv run pytest` would, reaching the live sink."""
    argv = [sys.executable, "-m", "pytest", "-q", "-p", "reflowfy_pytest"]
    argv += ["-p", "no:cacheprovider", "-p", "no:randomly", *args]
    return run(argv, project.path, {**project.env, **DIRECT})


def _worker_log_line(event: str, execution_id: str, timeout: float = 30) -> str:
    """The first worker output line of ``event`` for the execution."""
    deadline = time.time() + timeout
    while True:
        output = subprocess.run(
            WORKER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
        ).stdout
        for line in output.splitlines():
            if f"event={event}" in line and f"execution_id={execution_id}" in line:
                return line
        assert time.time() < deadline, f"no {event} line for {execution_id} in the workers' output"
        time.sleep(1)


# --------------------------------------------------------------------------------
# 1. SkipRecord / SkipJob extra= in the text log format
# --------------------------------------------------------------------------------


def test_skip_extra_fields_show_in_the_workers_text_logs(
    manager: Manager, sink: Sink, channel: str, params: Any
) -> None:
    execution = manager.run("dist_rvb_skips", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 4])
    job_stats: List[Dict[str, Any]] = [j["stats"] or {} for j in manager.jobs(execution)]
    assert "rvb job dropped" in [s.get("skip_reason") for s in job_stats], job_stats
    reasons = [s.get("record_skip_reasons") for s in job_stats]
    assert {"rvb record skipped": 1} in reasons, job_stats
    # The text format printed execution_id/job_id/pipeline_name/event only: the user's
    # fields were in LOG_JSON=true lines alone.
    skipped = _worker_log_line("record_skipped", execution)
    assert "rvb_order_id=3" in skipped, skipped
    dropped = _worker_log_line("job_dropped", execution)
    assert "rvb_batch=rvb-b2" in dropped, dropped
    assert not skipped.lstrip().startswith("{"), skipped


def test_skip_extra_fields_show_in_reflowfy_tests_text_logs(
    project: Project, sink: Sink, channel: str
) -> None:
    _with_pipelines(project)
    args = ["test", "dist_rvb_skips", "--no-input", "-p", f"run={channel}"]

    result = project.cli(*args, "-p", f"sink_url={SINK_URL}", env=DIRECT)

    assert result.code == 0, str(result)
    lines = result.text.splitlines()
    skipped = [line for line in lines if "event=record_skipped" in line]
    assert any("rvb_order_id=3" in line for line in skipped), str(result)
    dropped = [line for line in lines if "event=job_dropped" in line]
    assert any("rvb_batch=rvb-b2" in line for line in dropped), str(result)
    assert not any(line.lstrip().startswith('{"@timestamp"') for line in lines), str(result)
    assert ", 1 job(s) dropped by SkipJob" in flat(result.text), str(result)
    assert_exactly_once(sink, channel, [1, 2, 4])  # what the workers deliver for the same run


# --------------------------------------------------------------------------------
# 2. reflowfy.testing never reaches outside
# --------------------------------------------------------------------------------

OUTSIDE = """
import pytest

from reflowfy.testing import UnmockedCallError, apply_transformation, run_pipeline

from pipelines.dist_review_b_pipelines import dist_rvb_lookup

SINK_URL = {sink_url!r}
RUN = {run!r}
BOOTSTRAP = {bootstrap!r}


def test_apply_transformation_outside_mock_http_does_not_reach_the_sink():
    with pytest.raises(UnmockedCallError) as caught:
        apply_transformation(dist_rvb_lookup, [{{"id": 1}}], params={{"run": RUN, "sink_url": SINK_URL}})
    assert f"GET {{SINK_URL}}/api/{{RUN}}/users/1" in str(caught.value), str(caught.value)


def test_a_real_kafka_destination_is_refused_in_replay():
    params = {{"run": RUN, "bootstrap": BOOTSTRAP}}
    assert run_pipeline("dist_rvb_to_kafka", params=params).ok  # the capture needs no broker
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("dist_rvb_to_kafka", params=params, destination="real")
    assert f"Kafka connection to {{BOOTSTRAP}}" in str(caught.value), str(caught.value)
"""


def test_reflowfy_testing_never_reaches_the_live_sink_or_kafka(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Any
) -> None:
    # On the workers the step does call the sink's users API, once per record.
    execution = manager.run("dist_rvb_lookup_users", params())
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert sink.api_stats(channel)["calls"] == 2
    assert_exactly_once(sink, channel, [1, 2])

    # In the author's test, the same step reaching the same sink is refused, not sent.
    toolkit_run = f"{channel}-tk"
    bootstrap = os.getenv("E2E_DIST_KAFKA_BOOTSTRAP", "localhost:9092")
    _with_pipelines(project)
    project.write(
        "tests/test_rvb_outside.py",
        OUTSIDE.format(sink_url=SINK_URL, run=toolkit_run, bootstrap=bootstrap),
    )
    try:
        result = _project_pytest(project, "tests/test_rvb_outside.py")

        assert result.code == 0, str(result)
        assert "2 passed" in result.out, str(result)
        assert sink.api_stats(toolkit_run)["calls"] == 0
        assert sink.ids(toolkit_run) == []
    finally:
        sink.reset(toolkit_run)
        sink.reset(f"api:{toolkit_run}")


# --------------------------------------------------------------------------------
# 3. --save-fixture keeps credentials out of the file
# --------------------------------------------------------------------------------

FIXTURE = "tests/fixtures/dist_rvb_fixture.json"
CANARIES = ("RVB-TOKEN-CANARY", "RVB-QUERY-CANARY", "RVB-APIKEY-CANARY", "RVB-COOKIE-CANARY")


def test_a_saved_fixture_holds_no_credential_and_replays_without_the_sink(
    project: Project, sink: Sink, channel: str
) -> None:
    _with_pipelines(project)
    params = ["-p", "api_token=RVB-TOKEN-CANARY", "-p", f"run={channel}"]
    params += ["-p", f"sink_url={SINK_URL}"]

    saved = project.cli(
        "test", "dist_rvb_fixture", "--no-input", *params, "--save-fixture", FIXTURE, env=DIRECT
    )

    assert saved.code == 0, str(saved)
    # The lookups went to the live sink, each with the api_key query value.
    assert sink.api_stats(channel)["calls"] == 2
    stored = (project.path / FIXTURE).read_text()
    for canary in CANARIES:
        assert canary not in stored, canary
    assert "RVB-TOKEN-CANARY" not in saved.text, str(saved)
    fixture = json.loads(stored)
    assert fixture["params"]["api_token"] == "<redacted>", fixture["params"]
    urls = [entry["request"]["url"] for entry in fixture["http"]]
    assert urls == [f"{SINK_URL}/api/{channel}/users/{i}?api_key=***" for i in (1, 2)], urls
    (destination,) = fixture["expected"]["destinations"]
    config = destination["config"]
    assert config["url"] == f"{SINK_URL}/ingest/{channel}?apikey=***", config
    assert config["headers"] == {"Cookie": "***", "X-Rvb": "ok"}, config

    replayed = project.cli(
        "test", "dist_rvb_fixture", "--no-input", "--fixture", FIXTURE, env=DIRECT
    )

    assert replayed.code == 0, str(replayed)
    assert "Matches" in flat(replayed.text), str(replayed)
    # The masked URLs still matched their recordings: nothing went to the sink again.
    assert sink.api_stats(channel)["calls"] == 2
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 4. reflowfy.testing input checks, on the deployed PushPipeline
# --------------------------------------------------------------------------------

INPUTS = """
import pytest

from reflowfy.testing import assert_skipped, run_pipeline

SINK = {{"run": {run!r}, "sink_url": {sink_url!r}}}
REAL = {{"destination": "real", "allow_network": True}}


def test_an_undeclared_param_names_the_close_one():
    with pytest.raises(ValueError) as caught:
        run_pipeline(
            "dist_rvb_push",
            params={{"run": SINK["run"], "sink_ur": SINK["sink_url"]}},
            records=[{{"id": 1}}],
            **REAL,
        )
    message = str(caught.value)
    assert "not declared by dist_rvb_push: 'sink_ur' (did you mean 'sink_url'?)" in message, message


@pytest.mark.parametrize("records,kind", [({{"id": 1}}, "dict"), ("12", "str")])
def test_a_dict_or_a_string_is_refused_not_split(records, kind):
    with pytest.raises(ValueError) as caught:
        run_pipeline("dist_rvb_push", params=SINK, records=records, **REAL)
    assert f"records must be a list of records, got {{kind}}" in str(caught.value)


def test_a_count_assert_on_a_failed_run_names_the_failure():
    result = run_pipeline("dist_rvb_push", params=SINK, records=[{{"id": 7}}, {{"id": 99}}])
    assert result.error is not None
    with pytest.raises(AssertionError) as caught:
        assert_skipped(result, reason="rvb seven", count=2)
    message = str(caught.value)
    assert message.startswith("pipeline 'dist_rvb_push' failed ("), message
    assert "so the run stopped early: expected 2 record(s) skipped" in message, message


def test_any_iterable_of_records_runs_and_sends():
    rows = ({{"id": i}} for i in (1, 2, 7, 3, 4))
    result = run_pipeline("dist_rvb_push", params=SINK, records=rows, **REAL)
    assert result.ok, result.error
    assert_skipped(result, reason="rvb seven", count=1)
"""


def test_reflowfy_testing_checks_its_inputs_on_the_deployed_push_pipeline(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Any
) -> None:
    _with_pipelines(project)
    project.write("tests/test_rvb_inputs.py", INPUTS.format(run=channel, sink_url=SINK_URL))

    result = _project_pytest(project, "tests/test_rvb_inputs.py")

    assert result.code == 0, str(result)
    assert "5 passed" in result.out, str(result)
    # Only the generator's run reached the sink; the refused inputs sent nothing.
    assert_exactly_once(sink, channel, [1, 2, 3, 4])

    # The workers run the same records the same way.
    workers = f"{channel}-svc"
    try:
        execution = manager.run(
            "dist_rvb_push", params(run=workers, records=[{"id": i} for i in (1, 2, 7, 3, 4)])
        )
        stats = manager.wait(execution, states=TERMINAL, timeout=120)
        assert stats["state"] == "completed", stats
        assert_exactly_once(sink, workers, [1, 2, 3, 4])
        reasons = [j["stats"].get("record_skip_reasons") for j in manager.jobs(execution)]
        assert {"rvb seven": 1} in reasons, reasons
    finally:
        sink.reset(workers)


# --------------------------------------------------------------------------------
# 5. build / run --build / deploy
# --------------------------------------------------------------------------------

FAKE_DOCKER = r"""#!/bin/sh
# Records each call; answers as a docker whose base image is not loaded and whose
# buildx (driver "docker") builds whatever it is asked to.
echo "$@" >> "$PWD/docker-calls.txt"
case "$1 $2" in
  "image inspect")
    case "$3" in sha256:*) echo "[{\"Id\": \"$3\"}]"; exit 0;; esac
    exit 1;;
  "buildx inspect") printf 'Name:   default\nDriver: docker\n'; exit 0;;
  "buildx ls") echo '{"Name":"default","Driver":"docker"}'; exit 0;;
  "buildx build")
    while [ $# -gt 0 ]; do
      if [ "$1" = "--iidfile" ]; then printf 'sha256:0123abcd' > "$2"; fi
      shift
    done
    exit 0;;
esac
case "$1" in compose) exit 0;; esac
exit 9
"""


def _tools(where: Path, **scripts: str) -> Dict[str, str]:
    """A PATH whose tools are the given shell scripts, before the system's."""
    bin_dir = where / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    for tool, body in scripts.items():
        path = bin_dir / tool
        path.write_text(body if body.startswith("#!") else f"#!/bin/sh\n{body}\n")
        path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return {"PATH": f"{bin_dir}:/usr/bin:/bin"}


def test_build_and_run_check_the_base_image_and_build_honours_image_tag(
    project: Project, tmp_path: Path
) -> None:
    _with_pipelines(project)
    env = {**_tools(tmp_path, docker=FAKE_DOCKER), "REFLOWFY_BASE_IMAGE": ""}
    calls = project.path / "docker-calls.txt"

    no_lock = project.cli("build", "--registry", "r.local", "--no-push", env=env)
    assert no_lock.code == 1, str(no_lock)
    assert "Missing uv.lock" in flat(no_lock.text) and "run `uv lock` here" in flat(no_lock.text)
    assert "reflowfy init" not in no_lock.text, str(no_lock)

    (project.path / "uv.lock").write_text("version = 1\n")
    (project.path / ".env").write_text(
        "REFLOWFY_BASE_IMAGE=dist-rvb-base:7  # the services' base\n"
    )
    built = project.cli(
        "build", "--registry", "r.local", "--no-push", env={**env, "IMAGE_TAG": "rvb-env-tag"}
    )

    assert built.code == 0, str(built)
    text = flat(built.text)
    assert "Base image dist-rvb-base:7 is not loaded in Docker" in text, str(built)
    assert "docker load" in text, str(built)
    assert "Build Complete (not pushed)" in text and "Push Complete" not in text, str(built)
    builds = [c for c in calls.read_text().splitlines() if c.startswith("buildx build")]
    assert len(builds) == 3, builds
    for image in ("reflowfy-api", "reflowfy-reflow-manager", "reflowfy-worker"):
        assert any(f"--tag r.local/reflowfy/{image}:rvb-env-tag " in b for b in builds), builds
    assert all("--build-arg REFLOWFY_BASE_IMAGE=dist-rvb-base:7" in b for b in builds), builds
    assert not any(c.startswith("push") for c in calls.read_text().splitlines())

    calls.unlink()
    started = project.cli("run", "--build", "-d", env=env)
    assert started.code == 0, str(started)
    assert "Base image dist-rvb-base:7 is not loaded in Docker" in flat(started.text)
    assert calls.read_text().splitlines()[0] == "image inspect dist-rvb-base:7"


def _helm_capture(seen: Path) -> str:
    """A helm that keeps its argv and the values file it is handed (content, mode, path)."""
    return (
        f'echo "$@" > {seen}/argv; '
        "while [ $# -gt 0 ]; do "
        f'if [ "$1" = "-f" ]; then echo "$2" > {seen}/path; cat "$2" > {seen}/values; '
        f'stat -c %a "$2" > {seen}/mode; fi; '
        "shift; done; exit 0"
    )


DEPLOY = ["deploy", "--registry", "reg.local", "--kafka", "k1:9092", "--no-kafka-sasl"]


def test_deploy_hands_helm_the_secrets_in_a_private_file_and_warns_of_open_routes(
    project: Project, tmp_path: Path
) -> None:
    _with_pipelines(project)
    work = tmp_path / "work"  # no .env: only the options and the environment count
    work.mkdir()

    seen = tmp_path / "seen-token"
    seen.mkdir()
    env = _tools(tmp_path / "a", helm=_helm_capture(seen), oc="exit 0")
    env.update(REFLOWFY_API_TOKEN=" rvb-T0KEN-canary ", IMAGE_TAG="rvb-env-tag")
    deployed = project.cli(*DEPLOY, "--postgres-password", "rvb-PG-canary", cwd=work, env=env)

    assert deployed.code == 0, str(deployed)
    shown = flat(deployed.text.replace("\\", " "))
    assert "-f <secret values file>" in shown, shown
    assert "(tag: rvb-env-tag)" in shown and "api.image.tag=rvb-env-tag" in shown, shown
    assert "No API token" not in shown, shown
    argv = (seen / "argv").read_text()
    for secret in ("rvb-T0KEN-canary", "rvb-PG-canary"):
        assert secret not in argv and secret not in deployed.text, secret
    values = json.loads((seen / "values").read_text())
    assert values["auth"]["apiToken"] == "rvb-T0KEN-canary", values.keys()
    assert values["postgresql"]["auth"]["password"] == "rvb-PG-canary"
    assert (seen / "mode").read_text().strip() == "600"
    assert not Path((seen / "path").read_text().strip()).exists()  # removed after helm ran

    seen = tmp_path / "seen-secret"
    seen.mkdir()
    named = project.cli(
        *DEPLOY,
        "--api-token-secret",
        "rvb-token-secret",
        cwd=work,
        env=_tools(tmp_path / "b", helm=_helm_capture(seen), oc="exit 0"),
    )
    assert named.code == 0, str(named)
    assert "--set auth.existingSecret=rvb-token-secret" in (seen / "argv").read_text()
    assert "No API token" not in named.text, str(named)

    seen = tmp_path / "seen-open"
    seen.mkdir()
    open_routes = project.cli(
        *DEPLOY, cwd=work, env=_tools(tmp_path / "c", helm=_helm_capture(seen), oc="exit 0")
    )
    assert open_routes.code == 0, str(open_routes)
    text = flat(open_routes.text)
    assert "No API token" in text and "exposes both as OpenShift Routes" in text, text
    assert "auth.apiToken" not in (seen / "argv").read_text()


# --------------------------------------------------------------------------------
# 6. reserved run-route parameters and refused schedule params are project problems
# --------------------------------------------------------------------------------

PROBLEMS = """
from typing import Any, List

from typing_extensions import Literal, NotRequired, Required

from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun, console_destination, mock_source


class RvbModeParams(RuntimeParams, total=False):
    mode: NotRequired[str]
    rate_limit: NotRequired[int]


class RvbModePipeline(AbstractPipeline[RvbModeParams]):
    name = "rvb_bad_mode_param"

    def define_source(self, runtime_params: RvbModeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvbModeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvbModeParams) -> Any:
        return console_destination()


class RvbRegionParams(RuntimeParams, total=False):
    region: Required[Literal["us", "eu"]]


class RvbScheduled(AbstractPipeline[RvbRegionParams]):
    name = "rvb_bad_schedule"
    schedules = [
        ScheduledRun(name="ok", cron="0 1 * * *", params={"region": "us"}),
        ScheduledRun(name="typo", cron="0 2 * * *", params={"regoin": "us"}),
        ScheduledRun(name="bad", cron="0 3 * * *", params={"region": "asia"}),
    ]

    def define_source(self, runtime_params: RvbRegionParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvbRegionParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvbRegionParams) -> Any:
        return console_destination()
"""

RESERVED = (
    "pipeline 'rvb_bad_mode_param' declares parameter(s) ['mode', 'rate_limit'], reserved by "
    "its run route (body, mode, rate_limit, record_rate_limit, run_reason): it gets no API route; "
    "rename them"
)
TYPO = (
    "pipeline 'rvb_bad_schedule' schedule 'typo' cannot run: Missing required parameter: "
    "region; undeclared parameter(s) ['regoin']"
)
REFUSED = (
    "pipeline 'rvb_bad_schedule' schedule 'bad' cannot run: Invalid value for region: "
    "'asia'. Must be one of: ['us', 'eu']"
)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture
def project_api(project: Project, tmp_path: Path) -> Iterator[httpx.Client]:
    """The public API started from the test's project, forwarding to the deployment's
    manager (the deployed API cannot hold a broken pipeline)."""
    _with_pipelines(project)
    project.write_pipeline("rvb_problems", PROBLEMS)
    port = _free_port()
    env = {k: v for k, v in project.env.items() if "proxy" not in k.lower()}
    env.update(
        API_HOST="127.0.0.1",
        API_PORT=str(port),
        PIPELINE_MODULE="pipelines",
        REFLOW_MANAGER_URL=MANAGER_URL,
        LOG_JSON="false",
        LOG_DESTINATION="stdout",
        **DIRECT,
    )
    log = (tmp_path / "api.log").open("w")
    process = subprocess.Popen(
        [sys.executable, "-m", "reflowfy.api.app"],
        cwd=project.path / "src",
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        deadline = time.time() + 60
        while True:
            assert process.poll() is None, (tmp_path / "api.log").read_text()
            try:
                if httpx.get(f"{base}/health", timeout=2, trust_env=False).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            assert time.time() < deadline, (tmp_path / "api.log").read_text()
            time.sleep(0.5)
        with httpx.Client(base_url=base, timeout=60.0, trust_env=False) as http:
            yield http
    finally:
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
        log.close()


def test_validate_and_the_api_report_a_reserved_parameter_and_refused_schedule_params(
    project: Project,
    project_api: httpx.Client,
    manager: Manager,
    sink: Sink,
    channel: str,
    params: Any,
) -> None:
    listed = project.cli("validate")
    assert listed.code == 1, str(listed)
    out = flat(listed.out)
    for line in (RESERVED, TYPO, REFUSED):
        assert line in out, out
    assert "schedule 'ok'" not in out, out
    flagged = [line for line in listed.out.splitlines() if line.startswith("✗")]
    assert not [line for line in flagged if "dist_rvb" in line], flagged
    assert "3 problem(s) found" in out, out

    body = project_api.get("/pipelines").json()
    assert sorted(body["problems"]) == sorted([RESERVED, TYPO, REFUSED]), body["problems"]
    # The pipeline whose parameters clash got no run route; the others still have theirs.
    assert project_api.post("/pipelines/rvb_bad_mode_param/run").status_code == 404
    run_path = next(p["run_path"] for p in body["pipelines"] if p["name"] == "dist_rvb_push")
    response = project_api.post(
        run_path, params=params(), json={"records": [{"id": i} for i in (1, 2, 7, 3)]}
    )
    assert response.status_code == 200, response.text
    stats = manager.wait(str(response.json()["execution_id"]), states=TERMINAL, timeout=120)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2, 3])

    # The deployment's own API, built from the suite's pipelines, reports none of these.
    deployed = httpx.get(f"{API_URL}/pipelines", timeout=30).json()
    assert "dist_rvb_push" in {p["name"] for p in deployed["pipelines"]}
    ours = [p for p in deployed["problems"] if "rvb" in p or "review_b" in p]
    assert ours == [], ours
