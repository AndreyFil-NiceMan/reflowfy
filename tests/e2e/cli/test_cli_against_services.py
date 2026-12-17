"""Tier 2 of the CLI test plan: `reflowfy test` sending to and reading from real services,
the preview matching production, and `build` / `run` on the E2E workspace."""

import asyncio
import json
import os
import subprocess
import time
import uuid

import httpx
import pytest

from tests.cli import pipelines as P
from tests.cli.conftest import REPO, run
from tests.e2e.cli.conftest import API, KAFKA, MANAGER, WEBHOOK, live_env

TOPIC = "e2e-cli"
WORKSPACE = REPO / "e2e_workspace"


def cli(project, *args):
    return project.cli(*args, env=live_env())


SENDS = """
import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, api_destination, kafka_destination, mock_source
from reflowfy.core.runtime_params import Param


class SendParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="")]
    to: Annotated[NotRequired[str], Param(default="kafka")]


class Sends(AbstractPipeline[SendParams]):
    name = "cli_sends"

    def define_source(self, runtime_params: SendParams) -> Any:
        return mock_source([{"run": runtime_params.get("run"), "n": i} for i in range(7)])

    def define_transformations(self, records: List[Any], runtime_params: SendParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: SendParams) -> Any:
        if runtime_params.get("to") == "api":
            return api_destination(
                url=os.environ["WEBHOOK_URL"] + "/webhook",
                body={"records": records, "cli_run": runtime_params.get("run")},
            )
        return kafka_destination(
            bootstrap_servers=os.environ["E2E_KAFKA_SERVERS"],
            topic="e2e-cli",
            security_protocol=os.environ["KAFKA_SECURITY_PROTOCOL"],
            sasl_mechanism=os.environ["KAFKA_SASL_MECHANISM"],
            sasl_username=os.environ["KAFKA_SASL_USERNAME"],
            sasl_password=os.environ["KAFKA_SASL_PASSWORD"],
        )
"""

READS = """
import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, elastic_source, sql_source
from reflowfy.core.runtime_params import Param


class ReadParams(RuntimeParams, total=False):
    source: Annotated[NotRequired[str], Param(default="elastic")]


class Reads(AbstractPipeline[ReadParams]):
    name = "cli_reads"

    def define_source(self, runtime_params: ReadParams) -> Any:
        if runtime_params.get("source") == "sql":
            return sql_source(
                connection_url=os.environ["SQL_CONNECTION_URL"],
                query="SELECT * FROM test_events",
                id_column="id",
            )
        return elastic_source(
            url=os.environ["ELASTICSEARCH_URL"],
            index="e2e-test-events",
            base_query={"query": {"match_all": {}}},
        )

    def define_transformations(self, records: List[Any], runtime_params: ReadParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ReadParams) -> Any:
        return console_destination()
"""


async def _consume(run_id: str, expected: int, timeout: float = 30.0) -> int:
    from aiokafka import AIOKafkaConsumer

    env = live_env()
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA,
        group_id=f"cli-e2e-{run_id}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        security_protocol=env["KAFKA_SECURITY_PROTOCOL"],
        sasl_mechanism=env["KAFKA_SASL_MECHANISM"],
        sasl_plain_username=env["KAFKA_SASL_USERNAME"],
        sasl_plain_password=env["KAFKA_SASL_PASSWORD"],
    )
    await consumer.start()
    found = 0
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and found < expected:
            batch = await consumer.getmany(timeout_ms=1000)
            for messages in batch.values():
                for message in messages:
                    value = json.loads(message.value)
                    record = value.get("data", value) if isinstance(value, dict) else {}
                    if record.get("run") == run_id:
                        found += 1
    finally:
        await consumer.stop()
    return found


def test_sends_to_kafka(project):
    project.write_pipeline("cli_sends", SENDS)
    run_id = uuid.uuid4().hex
    result = cli(project, "test", "cli_sends", "--no-input", "-p", f"run={run_id}")
    assert result.code == 0, str(result)
    assert "Sent 7 records" in result.out
    assert asyncio.run(_consume(run_id, 7)) == 7


def test_sends_to_the_api(project):
    project.write_pipeline("cli_sends", SENDS)
    run_id = uuid.uuid4().hex
    result = cli(project, "test", "cli_sends", "--no-input", "-p", f"run={run_id}", "-p", "to=api")
    assert result.code == 0, str(result)
    stats = httpx.get(f"{WEBHOOK}/stats", timeout=10).json()
    mine = [b for b in stats["batches"] if b["extra_body_fields"].get("cli_run") == run_id]
    assert [b["record_count"] for b in mine] == [7]

    # --json counts what reached the API: records_sent is records, sent_count sends.
    json_run = uuid.uuid4().hex
    as_json = cli(
        project,
        "test",
        "cli_sends",
        "--no-input",
        "--json",
        "-p",
        f"run={json_run}",
        "-p",
        "to=api",
    )
    assert as_json.code == 0, str(as_json)
    batches = as_json.json["batches"]
    assert sum(b["records_sent"] for b in batches) == 7
    assert sum(b["sent_count"] for b in batches) == 1  # one request per job, one job
    assert all(b["tree_ok"] and b["ok"] for b in batches)
    stats = httpx.get(f"{WEBHOOK}/stats", timeout=10).json()
    sent = [b for b in stats["batches"] if b["extra_body_fields"].get("cli_run") == json_run]
    assert [b["record_count"] for b in sent] == [7]


@pytest.mark.parametrize("source", ["elastic", "sql"])
def test_reads_a_real_source(project, source):
    project.write_pipeline("cli_reads", READS)
    result = cli(
        project,
        "test",
        "cli_reads",
        "--no-input",
        "--dry-run",
        "--json",
        "--limit",
        "25",
        "-p",
        f"source={source}",
    )
    assert result.code == 0, str(result)
    (batch,) = result.json["batches"]
    assert batch["records_fetched"] == 25


NEEDS_ENV = """
import os
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class NeedsEnv(AbstractPipeline[RuntimeParams]):
    name = "cli_needs_env"

    def __init__(self) -> None:
        if not os.environ.get("CLI_NEEDS_ENV_URL"):
            raise ValueError("set CLI_NEEDS_ENV_URL")
        super().__init__()

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"n": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

EMPTY_READS = """
import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, elastic_source, sql_source
from reflowfy.core.runtime_params import Param


class EmptyParams(RuntimeParams, total=False):
    source: Annotated[NotRequired[str], Param(default="elastic")]


class EmptyReads(AbstractPipeline[EmptyParams]):
    name = "cli_empty_reads"

    def define_source(self, runtime_params: EmptyParams) -> Any:
        if runtime_params.get("source") == "sql":
            return sql_source(
                connection_url=os.environ["SQL_CONNECTION_URL"],
                query="SELECT * FROM test_events WHERE id < 0",
                id_column="id",
            )
        return elastic_source(
            url=os.environ["ELASTICSEARCH_URL"],
            index="e2e-test-events",
            base_query={"query": {"term": {"event_type": "no-such-event-type"}}},
            docs_per_job=10,
        )

    def define_transformations(self, records: List[Any], runtime_params: EmptyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: EmptyParams) -> Any:
        return console_destination()
"""


@pytest.mark.parametrize("source", ["elastic", "sql"])
def test_a_real_source_with_no_data_says_so(project, source):
    project.write_pipeline("cli_empty_reads", EMPTY_READS)
    result = cli(project, "test", "cli_empty_reads", "--no-input", "-p", f"source={source}")
    assert result.code == 0, str(result)
    assert "Source returned no data: 0 records fetched, nothing was sent" in result.out
    assert "Test complete" not in result.out

    as_json = cli(
        project, "test", "cli_empty_reads", "--no-input", "--json", "-p", f"source={source}"
    )
    assert as_json.code == 0, str(as_json)
    assert as_json.json["no_data"] is True and as_json.json["ok"] is True


FOLLOWS = """
import asyncio
import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    PushPipeline,
    RuntimeParams,
    console_destination,
    kafka_destination,
    mock_source,
    start_pipeline,
    transformation,
)
from reflowfy.core.runtime_params import Param


class FollowParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="")]


@transformation(per_record=True, timeout=0.05)
async def ask(record: Any, runtime_params: Any) -> Any:
    # Off the loop, so the 50 ms timer can fire while the child sends to Kafka: only
    # leaving the followed run's time out keeps this record from timing out.
    await asyncio.to_thread(
        start_pipeline,
        "cli_follow_child",
        records=[{"run": runtime_params.get("run"), "n": record.get("data", record)["n"]}],
    )
    return record


class FollowParent(AbstractPipeline[FollowParams]):
    name = "cli_follow_parent"

    def define_source(self, runtime_params: FollowParams) -> Any:
        return mock_source([{"n": i} for i in range(3)])

    def define_transformations(self, records: List[Any], runtime_params: FollowParams) -> Any:
        return [ask]

    def define_destination(self, records: List[Any], runtime_params: FollowParams) -> Any:
        return console_destination(max_records_display=0)


@transformation(per_record=True)
async def ask_broken(record: Any, runtime_params: Any) -> Any:
    start_pipeline("cli_follow_broken_child", records=[{"n": record.get("data", record)["n"]}])
    return record


@transformation
def breaks(records: List[Any], runtime_params: Any) -> List[Any]:
    raise RuntimeError("child broke")


class FollowBrokenParent(AbstractPipeline[FollowParams]):
    name = "cli_follow_broken_parent"

    def define_source(self, runtime_params: FollowParams) -> Any:
        return mock_source([{"n": 1}])

    def define_transformations(self, records: List[Any], runtime_params: FollowParams) -> Any:
        return [ask_broken]

    def define_destination(self, records: List[Any], runtime_params: FollowParams) -> Any:
        return console_destination(max_records_display=0)


class FollowBrokenChild(PushPipeline[RuntimeParams]):
    name = "cli_follow_broken_child"

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [breaks]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination(max_records_display=0)


class FollowChild(PushPipeline[RuntimeParams]):
    name = "cli_follow_child"

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return kafka_destination(
            bootstrap_servers=os.environ["E2E_KAFKA_SERVERS"],
            topic="e2e-cli",
            security_protocol=os.environ["KAFKA_SECURITY_PROTOCOL"],
            sasl_mechanism=os.environ["KAFKA_SASL_MECHANISM"],
            sasl_username=os.environ["KAFKA_SASL_USERNAME"],
            sasl_password=os.environ["KAFKA_SASL_PASSWORD"],
        )
"""


def test_a_started_pipeline_runs_at_the_call_and_sends_for_real(project):
    """`reflowfy test` runs the child each start_pipeline asks for, where it was asked
    (inside a per-record step whose 50 ms timeout a real Kafka send outlasts), and the
    child's records reach the real broker."""
    project.write_pipeline("cli_follow", FOLLOWS)
    run_id = uuid.uuid4().hex
    result = cli(project, "test", "cli_follow_parent", "--no-input", "-p", f"run={run_id}")
    assert result.code == 0, str(result)
    out = " ".join(result.out.split())  # the terminal width wraps long lines
    assert out.count("↳ start_pipeline → cli_follow_child (depth 1, 1 records)") == 3
    # How a followed run is timed is said once, though three runs were followed.
    assert out.count("Pipelines it starts run at the call;") == 1
    assert "production starts 1 run with 3 records" in out
    assert asyncio.run(_consume(run_id, 3)) == 3

    as_json = cli(project, "test", "cli_follow_parent", "--no-input", "--json", "--dry-run")
    assert as_json.code == 0, str(as_json)
    (batch,) = as_json.json["batches"]
    assert [child["pipeline"] for child in batch["children"]] == ["cli_follow_child"] * 3
    assert all(child["ok"] and child["depth"] == 1 for child in batch["children"])
    assert batch["tree_ok"] is True
    assert batch["start_notes"] and "production starts 1 run" in batch["start_notes"][0]

    listed = cli(project, "test", "cli_follow_parent", "--no-input", "--no-follow-starts")
    assert listed.code == 0, str(listed)
    assert "→ would start cli_follow_child (3 records)" in listed.out and "↳" not in listed.out


def test_a_started_pipeline_that_fails_fails_the_command(project):
    """The child's failure fails `reflowfy test` (not the job that asked), and says so."""
    project.write_pipeline("cli_follow", FOLLOWS)
    result = cli(project, "test", "cli_follow_broken_parent", "--no-input")
    assert result.code == 1, str(result)
    assert "child broke" in result.text
    assert "event=pipeline_start_follow_failed" in result.text
    out = " ".join(result.out.split())
    assert "✗ started pipeline cli_follow_broken_child failed (depth 1); see above" in out

    as_json = cli(project, "test", "cli_follow_broken_parent", "--no-input", "--json")
    assert as_json.code == 1, str(as_json)
    (batch,) = as_json.json["batches"]
    assert (batch["ok"], batch["tree_ok"], as_json.json["ok"]) == (True, False, False)


def test_a_project_that_does_not_load_is_reported(project):
    """`reflowfy validate` lists every pipeline and every problem the services would hit
    loading this project; `reflowfy test` refuses to run any pipeline of it until fixed,
    except for a pipeline that only failed to construct here, which is a warning."""
    project.write_pipeline("cli_sends", SENDS)
    clean = cli(project, "validate")
    assert clean.code == 0, str(clean)
    assert "✓ cli_sends" in clean.out and "✓ my_pipeline" in clean.out
    assert "pipeline(s) load cleanly" in clean.out

    broken = project.write_pipeline("cli_broken", "def oops(:\n    pass\n")
    listed = cli(project, "validate")
    assert listed.code == 1, str(listed)
    out = " ".join(listed.out.split())
    assert "✓ cli_sends" in out
    assert "cli_broken.py: SyntaxError" in out and "1 problem(s) found" in out
    refused = cli(project, "test", "cli_sends", "--no-input", "--dry-run")
    assert refused.code == 1, str(refused)
    assert "cli_broken.py failed to load: SyntaxError" in " ".join(refused.out.split())
    assert "Fetched" not in refused.out
    broken.unlink()

    twice = SENDS.replace("class Sends(", "class SendsAgain(")
    project.write_pipeline("cli_sends_again", twice)
    clash = cli(project, "validate")
    assert clash.code == 1, str(clash)
    assert "pipeline name 'cli_sends' is used by 2 classes" in " ".join(clash.out.split())
    named = cli(project, "test", "cli_sends", "--no-input", "--dry-run")
    assert named.code == 1, str(named)
    assert "rename one" in " ".join(named.out.split())
    (project.path / "src/pipelines/cli_sends_again.py").unlink()

    project.write_pipeline("cli_needs_env", NEEDS_ENV)
    failing = cli(project, "validate")
    assert failing.code == 1, str(failing)
    assert (
        "pipeline 'cli_needs_env' failed to register: ValueError: set CLI_NEEDS_ENV_URL"
        in " ".join(failing.out.split())
    )
    warned = cli(project, "test", "cli_sends", "--no-input", "--dry-run")
    assert warned.code == 0, str(warned)
    assert "Pipeline 'cli_needs_env' failed to register" in " ".join(warned.out.split())


def test_discovery_progress_shows_only_with_v(project):
    project.write_pipeline("cli_sends", SENDS)
    quiet = cli(project, "test", "cli_sends", "--no-input", "--dry-run")
    assert quiet.code == 0, str(quiet)
    assert "Discovering components" not in quiet.text
    assert "component file(s) total" not in quiet.text
    loud = cli(project, "test", "cli_sends", "--no-input", "--dry-run", "-v")
    assert loud.code == 0, str(loud)
    assert "Discovering components" in loud.text


def test_a_push_preview_plans_the_jobs_production_runs():
    """The same records through `reflowfy test` and through /run: the same jobs, each
    with the same records."""
    from tests.cli.conftest import _executable
    import sys

    keys = ["k1", "k2", "k3", "k4", "k5"]
    command = [str(_executable())] if _executable() else [sys.executable, "-m", "reflowfy.cli.main"]
    env = {**os.environ, **live_env(), "PIPELINE_MODULE": "tests.e2e.test_pipelines"}
    env.pop("LOG_JSON", None)
    preview = run(
        [
            *command,
            "test",
            "e2e_push_batch_pipeline_test",
            "--no-input",
            "--dry-run",
            "--json",
            "-p",
            "records=" + ",".join(keys),
        ],
        REPO,
        env,
    )
    assert preview.code == 0, str(preview)
    previewed = sorted(b["records_fetched"] for b in preview.json["batches"])

    with httpx.Client(base_url=MANAGER, timeout=30) as client:
        started = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_push_batch_pipeline_test",
                "runtime_params": {"records": keys},
            },
        )
        assert started.status_code == 202, started.text
        execution_id = started.json()["execution_id"]
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            state = client.get(f"/executions/{execution_id}/stats").json().get("state")
            if state in ("completed", "failed"):
                break
            time.sleep(1)
        assert state == "completed"
        jobs = client.get(f"/executions/{execution_id}/jobs").json()

    # The manager splits each pushed batch's source into jobs (batch_size=5); so does
    # the preview, which reports per pushed batch, with its job count.
    produced = sorted(job["stats"]["records_input"] for job in jobs)
    assert len(jobs) == sum(b["jobs"] for b in preview.json["batches"]) == 5
    assert sum(produced) == sum(previewed) == 25
    assert previewed == [5, 10, 10] and produced == [5, 5, 5, 5, 5]


def _workspace_cli(*args, **env):
    from tests.cli.conftest import _executable
    import sys

    command = [str(_executable())] if _executable() else [sys.executable, "-m", "reflowfy.cli.main"]
    return run([*command, *args], WORKSPACE, {**os.environ, **env})


@pytest.mark.skipif(not WORKSPACE.exists(), reason="needs the e2e_workspace the script scaffolds")
def test_build_builds_the_three_images():
    tag = f"cli-e2e-{uuid.uuid4().hex[:8]}"
    result = _workspace_cli(
        "build",
        "--registry",
        "localhost:5999",
        "--project",
        "cli",
        "--tag",
        tag,
        "--no-push",
        REFLOWFY_BASE_IMAGE=os.getenv("REFLOWFY_BASE_IMAGE", "reflowfy-base:local"),
    )
    try:
        assert result.code == 0, str(result)
        for image in ("reflowfy-api", "reflowfy-reflow-manager", "reflowfy-worker"):
            ref = f"localhost:5999/cli/{image}:{tag}"
            inspect = subprocess.run(["docker", "image", "inspect", ref], capture_output=True)
            assert inspect.returncode == 0, ref
    finally:
        for image in ("reflowfy-api", "reflowfy-reflow-manager", "reflowfy-worker"):
            subprocess.run(
                ["docker", "image", "rm", f"localhost:5999/cli/{image}:{tag}"], capture_output=True
            )


@pytest.mark.skipif(not WORKSPACE.exists(), reason="needs the e2e_workspace the script scaffolds")
def test_run_detached_leaves_the_stack_answering():
    """`reflowfy run -d` on the running stack: compose has nothing to change, and the
    API still answers."""
    result = _workspace_cli("run", "-d", REFLOWFY_BASE_IMAGE="reflowfy-base:local")
    assert result.code == 0, str(result)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{API}/health", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(2)
    pytest.fail("the API did not answer /health after `reflowfy run -d`")


def test_cancelling_the_picker_aborts_cleanly_on_the_locked_typer(project):
    """Esc at an arrow-key picker ends `reflowfy test` with "Aborted!" and a failing exit
    code, not a traceback (typer 0.29+ vendors click and does not catch click's Abort)."""
    from tests.cli.test_choice_picker import ESC, PICKY, in_terminal

    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("picky", PICKY)
    env = {k: v for k, v in {**project.env, **live_env()}.items() if k != "REFLOWFY_NO_MENU"}
    code, out = in_terminal(
        [*project.command, "test", "picky", "--dry-run"], project.path, env, [("Enter picks", ESC)]
    )
    assert code != 0, out
    assert "Aborted" in out, out
    assert "Traceback" not in out, out


def test_cancelling_the_picker_aborts_cleanly_on_the_latest_typer(
    project, latest_typer_python, import_root
):
    """The same Esc, with the CLI run by a typer 0.29+ whose click is its own: raising the
    click package's Abort there prints a traceback; typer's own prints "Aborted."."""
    from tests.cli.test_choice_picker import ESC, PICKY, in_terminal

    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("picky", PICKY)
    env = {
        k: v
        for k, v in project.env.items()
        if k not in ("REFLOWFY_NO_MENU", "COVERAGE_PROCESS_START")
    }
    env["PYTHONPATH"] = str(import_root)
    command = [str(latest_typer_python), "-m", "reflowfy.cli.main"]
    code, out = in_terminal(
        [*command, "test", "picky", "--dry-run"], project.path, env, [("Enter picks", ESC)]
    )
    assert code != 0, out
    assert "Aborted" in out and "Traceback" not in out, out
