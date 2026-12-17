"""Review fixes, part A: the `reflowfy` executable in a scaffolded project, with the E2E
stack up.

- `reflowfy test --dry-run` builds what the send would — Kafka keys, headers and values,
  per-record API URLs, each routed group of a `@destination(per_record=True)` — and sends
  nothing: with every field there it passes and nothing reaches Kafka or the mock API;
  with a template field missing on record 2 (or a value that is not JSON) it fails with
  the error the real send gives, and the real send fails the same way, before writing
  anything. The same failure in the services: ``tests/e2e/test_review_fixes_a.py``.
- `reflowfy validate` reports declarations no run can satisfy (a parameter typed date,
  tuple, set or Any; a ``Param`` default its own type or choices refuse) and a schedule
  cron without five fields. It is the list the API's ``GET /pipelines`` serves as
  ``problems`` (``project_problems()``); checked here, in a project made for the test,
  because a pipeline with a problem in ``tests/e2e/test_pipelines`` would break every
  "no problems" check of the suite (``test_core_fixes.py``).
- `reflowfy test` of a batch step raising ``SkipRecord`` says what to do instead.
- The scaffolded pipeline points at the transformation file `init` really writes.
"""

import asyncio
import json
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple, cast

import httpx
import pytest

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import KAFKA, WEBHOOK, live_env

TOPIC = "e2e-cli"

DRY = """
import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    api_destination,
    destination,
    job,
    kafka_destination,
    transformation,
)


class DryParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="")]
    to: Annotated[NotRequired[str], Param(default="api")]
    complete: Annotated[NotRequired[str], Param(default="yes")]


def _kafka(**options: Any) -> Any:
    return kafka_destination(
        bootstrap_servers=os.environ["E2E_KAFKA_SERVERS"],
        topic="e2e-cli",
        security_protocol=os.environ["KAFKA_SECURITY_PROTOCOL"],
        sasl_mechanism=os.environ["KAFKA_SASL_MECHANISM"],
        sasl_username=os.environ["KAFKA_SASL_USERNAME"],
        sasl_password=os.environ["KAFKA_SASL_PASSWORD"],
        **options,
    )


@destination(per_record=True)
def cli_rva_route(record: Dict[str, Any], runtime_params: Any) -> Any:
    return _kafka(key="{tenant}")


@transformation("cli_rva_not_json")
def cli_rva_not_json(records: List[Dict[str, Any]], runtime_params: DryParams) -> List[Any]:
    return [{**r, "seen": {1, 2}} for r in records]  # a set: no JSON for it


class Dry(AbstractPipeline[DryParams]):
    name = "cli_rva_dry"

    def define_jobs(self, runtime_params: DryParams) -> Any:
        run = runtime_params.get("run", "")
        second: Dict[str, Any] = {"id": 2, "run": run}
        if runtime_params.get("complete") == "yes":
            second["tenant"] = "b"
        yield job([{"id": 1, "run": run, "tenant": "a"}, second])

    def define_transformations(self, records: List[Any], runtime_params: DryParams) -> Any:
        return [cli_rva_not_json] if runtime_params.get("to") == "kafka_value" else []

    def define_destination(self, records: List[Any], runtime_params: DryParams) -> Any:
        to = runtime_params.get("to")
        if to == "kafka_key":
            return _kafka(key="{tenant}")
        if to == "kafka_header":
            return _kafka(headers={"x-tenant": "{tenant}"})
        if to == "kafka_value":
            return _kafka()
        if to == "routed":
            return cli_rva_route
        run = runtime_params.get("run", "")
        return api_destination(
            url=os.environ["WEBHOOK_URL"] + "/gaps/" + run + "/{tenant}", per_record=True
        )
"""


def flat(text: str) -> str:
    return " ".join(text.split())


def _dry(project: Project, run: str, to: str, complete: str, *extra: str) -> Result:
    project.write_pipeline("cli_rva_dry", DRY)
    return project.cli(
        "test",
        "cli_rva_dry",
        "--no-input",
        *extra,
        "-p",
        f"run={run}",
        "-p",
        f"to={to}",
        "-p",
        f"complete={complete}",
        env=live_env(),
    )


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{WEBHOOK}/gaps/{run}/{name}", timeout=10).json()["requests"])


async def _consume(
    run: str, expected: int, timeout: float
) -> List[Tuple[Optional[bytes], Dict[str, bytes]]]:
    """The key and headers of each message of ``run`` on the topic, read from the start."""
    from aiokafka import AIOKafkaConsumer

    env = live_env()
    consumer: Any = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA,
        group_id=f"cli-rva-{run}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        security_protocol=env["KAFKA_SECURITY_PROTOCOL"],
        sasl_mechanism=env["KAFKA_SASL_MECHANISM"],
        sasl_plain_username=env["KAFKA_SASL_USERNAME"],
        sasl_plain_password=env["KAFKA_SASL_PASSWORD"],
    )
    await consumer.start()
    found: List[Tuple[Optional[bytes], Dict[str, bytes]]] = []
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and len(found) < expected:
            batch: Dict[Any, List[Any]] = await consumer.getmany(timeout_ms=1000)
            for messages in batch.values():
                for message in messages:
                    value: Any = json.loads(message.value)
                    if isinstance(value, dict) and cast(Dict[str, Any], value).get("run") == run:
                        key: Optional[bytes] = message.key
                        headers: Dict[str, bytes] = dict(message.headers or [])
                        found.append((key, headers))
    finally:
        await consumer.stop()
    return found


def _messages(
    run: str, expected: int, timeout: float = 30.0
) -> List[Tuple[Optional[bytes], Dict[str, bytes]]]:
    return asyncio.run(_consume(run, expected, timeout))


# ---------------------------------------------------------------------------
# A dry run builds what the send would
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("to", ["kafka_key", "kafka_header", "routed"])
def test_a_kafka_dry_run_passes_and_sends_nothing_the_send_writes_what_it_built(
    project: Project, to: str
) -> None:
    run = uuid.uuid4().hex

    dry = _dry(project, run, to, "yes", "--dry-run")

    assert dry.code == 0, str(dry)
    assert _messages(run, expected=1, timeout=5.0) == []

    sent = _dry(project, run, to, "yes")

    assert sent.code == 0, str(sent)
    messages = _messages(run, expected=2)
    if to == "kafka_header":
        assert sorted(h["x-tenant"] for _, h in messages) == [b"a", b"b"], messages
    else:
        assert sorted(k or b"" for k, _ in messages) == [b"a", b"b"], messages


def test_an_api_dry_run_passes_and_sends_nothing_the_send_uses_each_records_url(
    project: Project,
) -> None:
    run = uuid.uuid4().hex

    dry = _dry(project, run, "api", "yes", "--dry-run")

    assert dry.code == 0, str(dry)
    assert _gaps(run, "a") == [] and _gaps(run, "b") == []

    sent = _dry(project, run, "api", "yes")

    assert sent.code == 0, str(sent)
    assert [r["body"]["id"] for r in _gaps(run, "a")] == [1]
    assert [r["body"]["id"] for r in _gaps(run, "b")] == [2]


@pytest.mark.parametrize(
    "to,expected",
    [
        ("api", "api_destination: url placeholder {tenant} has no matching field on record 2 of 2"),
        (
            "kafka_key",
            "kafka_destination: key placeholder {tenant} has no matching field on record 2 of 2",
        ),
        (
            "kafka_header",
            "kafka_destination: header 'x-tenant' placeholder {tenant} has no matching field "
            "on record 2 of 2",
        ),
        ("routed", "kafka_destination: key placeholder {tenant} has no matching field"),
    ],
    ids=["api", "kafka_key", "kafka_header", "routed"],
)
def test_a_dry_run_fails_where_the_send_would(project: Project, to: str, expected: str) -> None:
    run = uuid.uuid4().hex

    dry = _dry(project, run, to, "no", "--dry-run")
    sent = _dry(project, run, to, "no")

    # The dry run printed the records and passed; only the real send failed.
    assert dry.code == 1, str(dry)
    assert expected in flat(dry.text), str(dry)
    assert sent.code == 1, str(sent)
    assert expected in flat(sent.text), str(sent)
    # Nothing was written by either: every record's message is built before the first.
    if to == "api":
        assert _gaps(run, "a") == []
    else:
        assert _messages(run, expected=1, timeout=5.0) == []


def test_a_dry_run_fails_on_a_value_kafka_cannot_send(project: Project) -> None:
    run = uuid.uuid4().hex
    expected = "kafka_destination: record 1 of 2 is not JSON serializable"

    dry = _dry(project, run, "kafka_value", "yes", "--dry-run")
    sent = _dry(project, run, "kafka_value", "yes")

    assert dry.code == 1, str(dry)
    assert expected in flat(dry.text), str(dry)
    assert sent.code == 1, str(sent)
    assert expected in flat(sent.text), str(sent)
    assert _messages(run, expected=1, timeout=5.0) == []


# ---------------------------------------------------------------------------
# Declarations no run can satisfy; a cron without five fields
# ---------------------------------------------------------------------------

UNSATISFIABLE = """
from datetime import date
from typing import Any, List, Set, Tuple

from typing_extensions import Annotated, Literal, NotRequired

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, mock_source


class RvaWhenParams(RuntimeParams, total=False):
    when: NotRequired[date]


class RvaPairParams(RuntimeParams, total=False):
    pair: NotRequired[Tuple[int, int]]


class RvaTagsParams(RuntimeParams, total=False):
    tags: NotRequired[Set[str]]


class RvaBlobParams(RuntimeParams, total=False):
    blob: NotRequired[Any]


class RvaLevelParams(RuntimeParams, total=False):
    level: Annotated[NotRequired[int], Param(default="high")]


class RvaRegionParams(RuntimeParams, total=False):
    region: Annotated[NotRequired[Literal["us", "eu"]], Param(default="asia")]


class RvaWhen(AbstractPipeline[RvaWhenParams]):
    name = "cli_rva_when"

    def define_source(self, runtime_params: RvaWhenParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaWhenParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaWhenParams) -> Any:
        return console_destination()


class RvaPair(AbstractPipeline[RvaPairParams]):
    name = "cli_rva_pair"

    def define_source(self, runtime_params: RvaPairParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaPairParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaPairParams) -> Any:
        return console_destination()


class RvaTags(AbstractPipeline[RvaTagsParams]):
    name = "cli_rva_tags"

    def define_source(self, runtime_params: RvaTagsParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaTagsParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaTagsParams) -> Any:
        return console_destination()


class RvaBlob(AbstractPipeline[RvaBlobParams]):
    name = "cli_rva_blob"

    def define_source(self, runtime_params: RvaBlobParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaBlobParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaBlobParams) -> Any:
        return console_destination()


class RvaLevel(AbstractPipeline[RvaLevelParams]):
    name = "cli_rva_level"

    def define_source(self, runtime_params: RvaLevelParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaLevelParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaLevelParams) -> Any:
        return console_destination()


class RvaRegion(AbstractPipeline[RvaRegionParams]):
    name = "cli_rva_region"

    def define_source(self, runtime_params: RvaRegionParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaRegionParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaRegionParams) -> Any:
        return console_destination()
"""

SIX_FIELD_CRON = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun, console_destination, mock_source


class RvaSixFieldCron(AbstractPipeline[RuntimeParams]):
    name = "cli_rva_six_field_cron"
    # croniter takes six fields (seconds last): this fired every second.
    schedules = [ScheduledRun(name="nightly", cron="0 0 1 * * *")]

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

#: What validate says for each pipeline of UNSATISFIABLE (they loaded, and refused every
#: run that did not override the value — or every run at all).
REFUSED = (
    "pipeline 'cli_rva_when' failed to register: TypeError: RvaWhenParams.when is "
    "annotated date: a parameter's type must be str, int, float, bool, list or dict",
    "pipeline 'cli_rva_pair' failed to register: TypeError: RvaPairParams.pair is annotated",
    "pipeline 'cli_rva_tags' failed to register: TypeError: RvaTagsParams.tags is annotated",
    "pipeline 'cli_rva_blob' failed to register: TypeError: RvaBlobParams.blob is annotated Any",
    "pipeline 'cli_rva_level' failed to register: ValueError: RvaLevelParams.level has a "
    "default that fails",
    "pipeline 'cli_rva_region' failed to register: ValueError: RvaRegionParams.region has a "
    "default that fails: Invalid value for region: 'asia'",
)


def test_validate_reports_declarations_no_run_can_satisfy_and_a_six_field_cron(
    project: Project,
) -> None:
    clean = project.cli("validate", env=live_env())
    assert clean.code == 0, str(clean)

    project.write_pipeline("cli_rva_unsatisfiable", UNSATISFIABLE)
    project.write_pipeline("cli_rva_cron", SIX_FIELD_CRON)
    listed = project.cli("validate", env=live_env())

    assert listed.code == 1, str(listed)
    out = flat(listed.out)
    for line in REFUSED:
        assert line in out, out
    cron = (
        "cli_rva_cron.py: ValueError: Pipeline 'cli_rva_six_field_cron' schedule 'nightly' "
        "has invalid cron expression: '0 0 1 * * *'"
    )
    assert cron in out, out
    assert "this one has 6 fields" in out, out
    assert "7 problem(s) found" in out, out


# ---------------------------------------------------------------------------
# SkipRecord in a batch step; the scaffolded pipeline's pointer
# ---------------------------------------------------------------------------

BATCH_SKIP = """
from typing import Any, Dict, List

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    job,
    transformation,
)


@transformation("cli_rva_batch_skip_step")
def cli_rva_batch_skip_step(records: List[Dict[str, Any]], runtime_params: RuntimeParams) -> Any:
    raise SkipRecord("rva not wanted")


class RvaBatchSkip(AbstractPipeline[RuntimeParams]):
    name = "cli_rva_batch_skip"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [cli_rva_batch_skip_step]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


def test_skip_record_in_a_batch_step_says_what_to_do_instead(project: Project) -> None:
    project.write_pipeline("cli_rva_batch_skip", BATCH_SKIP)

    result = project.cli("test", "cli_rva_batch_skip", "--no-input", env=live_env())

    assert result.code == 1, str(result)
    out = flat(result.out)
    assert "SkipRecord: rva not wanted" in out, str(result)
    # Only the user's own text was shown: nothing said a batch step cannot skip one record.
    assert "Filter the record out of the list instead, or raise SkipJob" in out, str(result)


def test_the_scaffolded_pipeline_points_at_the_transformation_file_init_wrote(
    project: Project,
) -> None:
    pointer = "see src/transformations/example_transform.py"
    pipelines = [
        path
        for path in (project.path / "src" / "pipelines").glob("*.py")
        if "Raise PipelineError from any define_* hook" in path.read_text()
    ]

    assert len(pipelines) == 1, pipelines
    text = pipelines[0].read_text()
    # It named transformations/example_transformation.py, which init never writes.
    assert pointer in text, text
    assert "example_transformation.py" not in text, text
    assert (project.path / "src" / "transformations" / "example_transform.py").is_file()
