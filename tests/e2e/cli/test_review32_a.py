"""Review-32 findings, part A: the `reflowfy` executable (and the project's own pytest) in a
scaffolded project, with the E2E stack up. Each test checks a claim of
``docs/features/user-testing-fixes.toml`` that no e2e test checked before.

- `reflowfy test` parameters: credential parameters are masked in everything it prints
  (the echo, ``-v``, ``--json``); a wrong-typed ``-p`` value is shown, masked for a
  credential; a list parameter's broken JSON says where it breaks;
- `reflowfy test` output: a failed optional destination is in ``--json``
  (``destinations_failed_optional``); ``-l`` below the pushed records warns; a
  ``define_jobs`` generator is named, not shown by address; ``-v`` shows each job's own
  params; a source a worker could not rebuild fails the run, a literal credential in one is
  warned about (without its value);
- a Kafka dry run builds what the send writes and sends nothing; ``run_pipeline(send=False)``
  builds the messages and fails where the send would;
- ``reflowfy.testing`` never reaches the mock API or Kafka by accident: an
  ``apply_transformation`` outside ``mock_http``, a call the pipeline swallowed (``try`` or
  ``on_error="skip"``), ``destination="real"`` to Kafka, a ``destination=`` typo, and a
  mock with another query named;
- ``--redact`` masks a PushPipeline's pushed records and per-job params in a saved fixture,
  which still replays; a ``.json`` fixture that does not parse fails the project's pytest;
- ``reflowfy.testing`` input checks: an undeclared param names the close one, a string as
  records is refused, any iterable of records runs and sends to the mock API;
- scaffolding: `new pipeline`'s starter test xfails only on the stub's own error, and the
  scaffolded pyproject runs an ``async def`` test with no marker.
"""

import asyncio
import json
import re
import sys
import time
import uuid
from typing import Any, Dict, List, Optional, cast

import httpx

from tests.cli.conftest import Project, Result, run
from tests.e2e.cli.conftest import KAFKA, WEBHOOK, live_env
from tests.e2e.cli.test_review_cli_a import DRY, TOPIC

PIPES = """
import os
from typing import Any, Dict, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    console_destination,
    destination,
    fan_out,
    job,
    kafka_destination,
    mock_source,
    transformation,
)


class R32aParams(RuntimeParams, total=False):
    api_token: NotRequired[str]
    dsn: NotRequired[str]
    region: NotRequired[str]
    token_id: Annotated[NotRequired[int], Param(default=1)]
    count: Annotated[NotRequired[int], Param(default=1)]


class R32aParamsPipeline(AbstractPipeline[R32aParams]):
    name = "cli_r32a_params"

    def define_source(self, runtime_params: R32aParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return console_destination()


class R32aRunParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="none")]


def _gap(runtime_params: Any, name: str) -> str:
    return f"{os.environ['WEBHOOK_URL']}/gaps/{runtime_params.get('run', 'none')}/{name}"


class R32aPush(PushPipeline[R32aRunParams]):
    name = "cli_r32a_push"
    records_per_job = 2

    def define_transformations(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return console_destination()


class R32aKeyed(PushPipeline[R32aRunParams]):
    name = "cli_r32a_keyed"
    records_per_job = 2

    def define_source(self, runtime_params: R32aRunParams) -> Any:
        return mock_source([{"id": r["id"]} for r in runtime_params.get("pushed_records", [])])

    def define_transformations(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return console_destination()


class R32aOptional(PushPipeline[R32aRunParams]):
    name = "cli_r32a_optional"

    def define_transformations(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        @destination(per_record=True)
        def kept(record: Any, params: Any) -> Any:
            return api_destination(url=_gap(runtime_params, "kept"))

        @destination(per_record=True)
        def refused(record: Any, params: Any) -> Any:
            return api_destination(url=f"{_gap(runtime_params, 'refused')}?status=400")

        return fan_out(kept, refused, optional=[refused])


class R32aTagged(AbstractPipeline[R32aRunParams]):
    name = "cli_r32a_tagged"

    def define_jobs(self, runtime_params: R32aRunParams) -> Any:
        yield job([{"id": 1}], contact="ops@r32a-secret.io")
        yield job([{"id": 2}], contact="dev@r32a-secret.io")

    def define_transformations(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return console_destination()


class R32aCannotRebuild(BaseSource):
    # __init__ takes `endpoint`, the config says `url`: a worker cannot rebuild it.
    def __init__(self, endpoint: str) -> None:
        super().__init__({"url": endpoint})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        return [{"id": 1}]

    def health_check(self) -> bool:
        return True


class R32aTokenSource(BaseSource):
    secret_fields = ("token",)

    def __init__(self, token: str, rows: int = 1) -> None:
        super().__init__({"token": token, "rows": rows})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        return [{"id": i} for i in range(1, self.config["rows"] + 1)]

    def health_check(self) -> bool:
        return True


class R32aSourceParams(RuntimeParams, total=False):
    kind: Required[str]


class R32aSources(AbstractPipeline[R32aSourceParams]):
    name = "cli_r32a_sources"

    def define_source(self, runtime_params: R32aSourceParams) -> Any:
        if runtime_params.get("kind") == "literal":
            return R32aTokenSource("r32a-literal-tok", rows=2)
        return R32aCannotRebuild("http://r32a.invalid")

    def define_transformations(self, records: List[Any], runtime_params: R32aSourceParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aSourceParams) -> Any:
        return console_destination()


# ---- reflowfy.testing never reaches outside -----------------------------------------


@transformation("cli_r32a_lookup")
def cli_r32a_lookup(records: List[Dict[str, Any]], runtime_params: Any) -> List[Any]:
    for record in records:
        httpx.post(_gap(runtime_params, "lookup"), json={"id": 1}, timeout=10)
    return records


@transformation("cli_r32a_lookup_or_skip", per_record=True, on_error="skip")
def cli_r32a_lookup_or_skip(record: Dict[str, Any], runtime_params: Any) -> Dict[str, Any]:
    httpx.post(_gap(runtime_params, "lookup"), json={"id": 1}, timeout=10)
    return record


@transformation("cli_r32a_lookup_quietly")
def cli_r32a_lookup_quietly(records: List[Dict[str, Any]], runtime_params: Any) -> List[Any]:
    try:
        httpx.post(_gap(runtime_params, "lookup"), json={"id": 1}, timeout=10)
    except Exception:  # the pipeline swallows its own failure
        pass
    return records


class R32aSwallowParams(R32aRunParams, total=False):
    how: Annotated[NotRequired[str], Param(default="try")]


class R32aSwallows(AbstractPipeline[R32aSwallowParams]):
    name = "cli_r32a_swallows"

    def define_source(self, runtime_params: R32aSwallowParams) -> Any:
        return mock_source([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R32aSwallowParams) -> Any:
        if runtime_params.get("how") == "skip":
            return [cli_r32a_lookup_or_skip]
        if runtime_params.get("how") == "plain":
            return [cli_r32a_lookup]
        return [cli_r32a_lookup_quietly]

    def define_destination(self, records: List[Any], runtime_params: R32aSwallowParams) -> Any:
        return console_destination()


class R32aToKafka(AbstractPipeline[R32aRunParams]):
    name = "cli_r32a_to_kafka"

    def define_jobs(self, runtime_params: R32aRunParams) -> Any:
        yield job([{"id": 1, "run": runtime_params.get("run", "none")}])

    def define_transformations(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return kafka_destination(
            bootstrap_servers=os.environ["E2E_KAFKA_SERVERS"],
            topic="e2e-cli",
            security_protocol=os.environ["KAFKA_SECURITY_PROTOCOL"],
            sasl_mechanism=os.environ["KAFKA_SASL_MECHANISM"],
            sasl_username=os.environ["KAFKA_SASL_USERNAME"],
            sasl_password=os.environ["KAFKA_SASL_PASSWORD"],
        )


# ---- reflowfy.testing input checks --------------------------------------------------


class R32aSends(PushPipeline[R32aRunParams]):
    name = "cli_r32a_sends"

    def define_transformations(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aRunParams) -> Any:
        @destination(per_record=True)
        def each(record: Any, params: Any) -> Any:
            return api_destination(url=_gap(runtime_params, "sent"))

        return each
"""


def flat(text: str) -> str:
    return " ".join(text.split())


def _project(project: Project) -> str:
    project.write_pipeline("cli_r32a", PIPES)
    return f"cli-r32a-{uuid.uuid4().hex[:8]}"


def _test(project: Project, *args: str) -> Result:
    return project.cli("test", *args, env=live_env())


def _project_pytest(project: Project, *args: str) -> Result:
    """The project's own tests, with the stack's services reachable (an escaped call would
    really arrive: the harness's dead proxy is bypassed for localhost)."""
    argv = [sys.executable, "-m", "pytest", "-q", "-p", "reflowfy_pytest"]
    argv += ["-p", "no:cacheprovider", "-p", "no:randomly", *args]
    return run(argv, project.path, {**project.env, **live_env()})


def _dry(project: Project, run_id: str, to: str, complete: str, *extra: str) -> Result:
    """``cli_rva_dry`` (``test_review_cli_a.DRY``) to ``to``, record 2 with its tenant or not."""
    project.write_pipeline("cli_rva_dry", DRY)
    args = ["cli_rva_dry", "--no-input", *extra, "-p", f"run={run_id}", "-p", f"to={to}"]
    return _test(project, *args, "-p", f"complete={complete}")


async def _consume(run_id: str, expected: int, timeout: float) -> List[Optional[bytes]]:
    """The key of each message of ``run_id`` on the topic, read from the start."""
    from aiokafka import AIOKafkaConsumer

    env = live_env()
    consumer: Any = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA,
        group_id=f"cli-r32a-{run_id}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        security_protocol=env["KAFKA_SECURITY_PROTOCOL"],
        sasl_mechanism=env["KAFKA_SASL_MECHANISM"],
        sasl_plain_username=env["KAFKA_SASL_USERNAME"],
        sasl_plain_password=env["KAFKA_SASL_PASSWORD"],
    )
    await consumer.start()
    keys: List[Optional[bytes]] = []
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and len(keys) < expected:
            batch: Dict[Any, List[Any]] = await consumer.getmany(timeout_ms=1000)
            for messages in batch.values():
                for message in messages:
                    value: Any = json.loads(message.value)
                    if isinstance(value, dict) and cast(Dict[str, Any], value).get("run") == run_id:
                        keys.append(message.key)
    finally:
        await consumer.stop()
    return keys


def _messages(run_id: str, expected: int, timeout: float = 30.0) -> List[Optional[bytes]]:
    return asyncio.run(_consume(run_id, expected, timeout))


def _gap_requests(run_id: str, name: str) -> List[Dict[str, Any]]:
    with httpx.Client(timeout=10, trust_env=False) as http:
        answer = http.get(f"{WEBHOOK}/gaps/{run_id}/{name}")
    answer.raise_for_status()
    requests: List[Dict[str, Any]] = answer.json()["requests"]
    return requests


# ---------------------------------------------------------------------------
# reflowfy test parameters
# ---------------------------------------------------------------------------

TOKEN = "R32A-TOKEN-CANARY"
DSN_PASSWORD = "r32apw"


def test_credential_params_are_masked_in_everything_it_prints(project: Project) -> None:
    _project(project)
    args = ["cli_r32a_params", "--no-input", "-p", f"api_token={TOKEN}"]
    args += ["-p", f"dsn=postgresql://u:{DSN_PASSWORD}@h/db", "-p", "region=us"]

    shown = _test(project, *args, "-v")
    as_json = _test(project, *args, "--dry-run", "--json")

    assert shown.code == 0, str(shown)
    assert TOKEN not in shown.text and DSN_PASSWORD not in shown.text, str(shown)
    text = flat(shown.text)
    assert "api_token = '***' (--param)" in text, text
    assert "postgresql://u:***@h/db" in text, text
    assert "region = 'us'" in text, text
    assert as_json.code == 0, str(as_json)
    assert TOKEN not in as_json.text and DSN_PASSWORD not in as_json.text, str(as_json)
    params = json.loads(as_json.out)["params"]
    assert params["api_token"] == "***", params
    assert params["dsn"] == "postgresql://u:***@h/db", params
    assert params["region"] == "us", params


def test_a_wrong_typed_param_is_shown_and_masked_for_a_credential(project: Project) -> None:
    _project(project)

    plain = _test(project, "cli_r32a_params", "--no-input", "-p", "count=many")
    credential = _test(project, "cli_r32a_params", "--no-input", "-p", "token_id=R32A-ID-CANARY")

    assert plain.code == 2, str(plain)
    assert "--param count: Parameter 'count' must be integer, got 'many'" in flat(plain.text)
    assert credential.code == 2, str(credential)
    assert "Parameter 'token_id' must be integer" in flat(credential.text), str(credential)
    assert "R32A-ID-CANARY" not in credential.text, str(credential)


def test_a_list_params_broken_json_says_where_it_breaks(project: Project) -> None:
    _project(project)

    result = _test(project, "cli_r32a_push", "--no-input", "-p", 'records=[{"id":1},{"id"')

    assert result.code == 2, str(result)
    expected = "--param records: not valid JSON (Expecting ':' delimiter at character 16)"
    assert expected in flat(result.text), str(result)
    assert "Job 1/" not in result.text, str(result)  # nothing ran


# ---------------------------------------------------------------------------
# reflowfy test output
# ---------------------------------------------------------------------------


def test_a_failed_optional_destination_is_in_the_json_report(project: Project) -> None:
    run_id = _project(project)
    args = ["cli_r32a_optional", "--no-input", "-p", 'records=[{"id": 1}, {"id": 2}]']

    as_json = _test(project, *args, "-p", f"run={run_id}", "--json")

    assert as_json.code == 0, str(as_json)
    report = json.loads(as_json.out)
    assert [b["destinations_failed_optional"] for b in report["batches"]] == [1], report
    assert sorted(r["body"]["id"] for r in _gap_requests(run_id, "kept")) == [1, 2]
    assert sorted(r["status"] for r in _gap_requests(run_id, "refused")) == [400, 400]


def test_a_limit_below_the_pushed_records_warns(project: Project) -> None:
    _project(project)
    pushed = json.dumps([{"id": i} for i in range(1, 6)])

    result = _test(project, "cli_r32a_push", "--no-input", "-l", "2", "-p", f"records={pushed}")

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "--limit 2: previewing the first 2 of 5 pushed records; production runs all 5" in text
    assert "PushPipeline: 2 record(s) in 1 job(s)" in text, text


def test_a_define_jobs_generator_is_named_not_shown_by_address(project: Project) -> None:
    _project(project)

    result = _test(project, "cli_r32a_tagged", "--no-input", "--dry-run")

    assert result.code == 0, str(result)
    (source_line,) = [line for line in result.text.splitlines() if "Source:" in line]
    assert "jobs planned by R32aTagged.define_jobs" in source_line, source_line
    assert "0x" not in source_line and "generator object" not in source_line, source_line


def test_verbose_shows_each_jobs_own_params(project: Project) -> None:
    _project(project)
    pushed = json.dumps([{"id": i} for i in (1, 2, 3)])

    result = _test(project, "cli_r32a_keyed", "--no-input", "-v", "-p", f"records={pushed}")

    assert result.code == 0, str(result)
    assert result.text.count("runtime_params:") == 2, str(result)
    text = flat(result.text)
    # Each job's own share of the pushed records, not the whole list once per job.
    assert "pushed_records = [{'id': 1}, {'id': 2}]" in text, text
    assert "pushed_records = [{'id': 3}]" in text, text
    # The whole pushed list is the execution's (its echo ends "(--param)"), no job's.
    assert not re.search(r"^\s*records = \[.*\]$", result.text, re.MULTILINE), str(result)


def test_a_source_a_worker_could_not_rebuild_fails_the_run(project: Project) -> None:
    _project(project)

    result = _test(project, "cli_r32a_sources", "--no-input", "-p", "kind=rebuild")

    assert result.code == 1, str(result)
    assert "R32aCannotRebuild cannot be rebuilt on a worker" in flat(result.text), str(result)


def test_a_literal_credential_in_a_source_is_warned_about(project: Project) -> None:
    _project(project)

    result = _test(project, "cli_r32a_sources", "--no-input", "-p", "kind=literal")

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "field 'token' holds a literal credential" in text, str(result)
    assert 'secret("ENV_NAME")' in text, str(result)
    assert "r32a-literal-tok" not in result.text, str(result)


# ---------------------------------------------------------------------------
# Dry runs
# ---------------------------------------------------------------------------


def test_a_kafka_dry_run_builds_the_keys_and_sends_nothing(project: Project) -> None:
    run_id = uuid.uuid4().hex

    dry = _dry(project, run_id, "kafka_key", "yes", "--dry-run")

    assert dry.code == 0, str(dry)
    assert _messages(run_id, expected=1, timeout=5.0) == []

    sent = _dry(project, run_id, "kafka_key", "yes")

    assert sent.code == 0, str(sent)
    assert sorted(k or b"" for k in _messages(run_id, expected=2)) == [b"a", b"b"]


def test_a_kafka_dry_run_fails_on_a_header_the_send_cannot_fill(project: Project) -> None:
    run_id = uuid.uuid4().hex
    expected = (
        "kafka_destination: header 'x-tenant' placeholder {tenant} has no matching field "
        "on record 2 of 2"
    )

    dry = _dry(project, run_id, "kafka_header", "no", "--dry-run")

    assert dry.code == 1, str(dry)
    assert expected in flat(dry.text), str(dry)
    assert _messages(run_id, expected=1, timeout=5.0) == []


SEND_FALSE = """
from reflowfy.testing import run_pipeline

RUN = {run!r}


def _params(to, complete):
    return {{"run": RUN, "to": to, "complete": complete}}


def test_send_false_builds_kafka_messages_and_passes():
    result = run_pipeline("cli_rva_dry", params=_params("kafka_key", "yes"), send=False)
    assert result.ok, result.error


def test_send_false_fails_where_the_kafka_send_would():
    result = run_pipeline("cli_rva_dry", params=_params("kafka_key", "no"), send=False)
    message = str(result.error)
    expected = "kafka_destination: key placeholder {{tenant}} has no matching field on record 2 of 2"
    assert expected in message, message


def test_send_false_fails_where_a_routed_group_would():
    result = run_pipeline("cli_rva_dry", params=_params("routed", "no"), send=False)
    message = str(result.error)
    assert "kafka_destination: key placeholder {{tenant}} has no matching field" in message, message


def test_send_false_fails_where_a_per_record_api_would():
    result = run_pipeline("cli_rva_dry", params=_params("api", "no"), send=False)
    message = str(result.error)
    expected = "api_destination: url placeholder {{tenant}} has no matching field on record 2 of 2"
    assert expected in message, message
"""


def test_run_pipeline_send_false_builds_what_the_send_would_and_sends_nothing(
    project: Project,
) -> None:
    run_id = uuid.uuid4().hex
    project.write_pipeline("cli_rva_dry", DRY)
    project.write("tests/test_cli_r32a_send_false.py", SEND_FALSE.format(run=run_id))

    result = _project_pytest(project, "tests/test_cli_r32a_send_false.py")

    assert result.code == 0, str(result)
    assert "4 passed" in result.out, str(result)
    # Nothing reached the broker or the mock API.
    assert _messages(run_id, expected=1, timeout=5.0) == []
    assert _gap_requests(run_id, "a") == [] and _gap_requests(run_id, "b") == []


# ---------------------------------------------------------------------------
# reflowfy.testing never reaches outside by accident
# ---------------------------------------------------------------------------

OUTSIDE = """
import pytest

from reflowfy.testing import UnmockedCallError, apply_transformation, make_records, run_pipeline

from pipelines.cli_r32a import cli_r32a_lookup, cli_r32a_lookup_or_skip

RUN = {run!r}
LOOKUP = {lookup!r}
KAFKA = {kafka!r}


def test_apply_transformation_outside_mock_http_raises():
    with pytest.raises(UnmockedCallError) as caught:
        apply_transformation(cli_r32a_lookup, make_records([{{"id": 1}}]), params={{"run": RUN}})
    assert f"POST {{LOOKUP}}" in str(caught.value), str(caught.value)


def test_a_step_that_skips_its_failure_still_raises_the_unanswered_call():
    with pytest.raises(UnmockedCallError):
        apply_transformation(
            cli_r32a_lookup_or_skip, make_records([{{"id": 1}}]), params={{"run": RUN}}
        )


@pytest.mark.parametrize("how", ["try", "skip"])
def test_a_call_the_pipeline_swallowed_is_raised(how):
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("cli_r32a_swallows", params={{"run": RUN, "how": how}})
    assert f"POST {{LOOKUP}}" in str(caught.value), str(caught.value)


def test_destination_real_to_kafka_is_refused_in_replay():
    assert run_pipeline("cli_r32a_to_kafka", params={{"run": RUN}}).ok  # the capture
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("cli_r32a_to_kafka", params={{"run": RUN}}, destination="real")
    assert f"Kafka connection to {{KAFKA}}" in str(caught.value), str(caught.value)


def test_a_destination_typo_is_refused():
    with pytest.raises(ValueError) as caught:
        run_pipeline("cli_r32a_to_kafka", params={{"run": RUN}}, destination="reel")
    assert "'capture', 'real' or a destination instance" in str(caught.value)


def test_a_mock_with_another_query_is_named(mock_http):
    mock_http.post(LOOKUP + "?v=1", json={{}})
    with pytest.raises(UnmockedCallError) as caught:
        run_pipeline("cli_r32a_swallows", params={{"run": RUN, "how": "plain"}})
    message = str(caught.value)
    assert f"Close: mock_http answers POST {{LOOKUP}}?v=1 with another query string" in message
"""


def test_reflowfy_testing_never_reaches_the_mock_api_or_kafka(project: Project) -> None:
    run_id = _project(project)
    lookup = f"{WEBHOOK}/gaps/{run_id}/lookup"
    project.write(
        "tests/test_cli_r32a_outside.py", OUTSIDE.format(run=run_id, lookup=lookup, kafka=KAFKA)
    )

    result = _project_pytest(project, "tests/test_cli_r32a_outside.py")

    assert result.code == 0, str(result)
    assert "7 passed" in result.out, str(result)
    # The mock API and the topic saw nothing of it.
    assert _gap_requests(run_id, "lookup") == []
    assert _messages(run_id, expected=1, timeout=5.0) == []


# ---------------------------------------------------------------------------
# Fixtures: --redact, and a fixture that does not parse
# ---------------------------------------------------------------------------

REDACTED = "<redacted>"


def test_redact_masks_a_push_pipelines_pushed_records(project: Project) -> None:
    _project(project)
    pushed = json.dumps([{"id": 1, "email": "a@r32a-secret.io"}, {"id": 2, "email": "b@x.io"}])
    target = "tests/fixtures/cli_r32a_push.json"

    saved = _test(
        project,
        "cli_r32a_push",
        "--no-input",
        "-p",
        f"records={pushed}",
        "--save-fixture",
        target,
        "--redact",
        "email",
    )

    assert saved.code == 0, str(saved)
    stored = (project.path / target).read_text()
    assert "r32a-secret.io" not in stored and "b@x.io" not in stored, stored
    fixture = json.loads(stored)
    assert fixture["params"]["records"] == [
        {"id": 1, "email": REDACTED},
        {"id": 2, "email": REDACTED},
    ], fixture["params"]
    replayed = _test(project, "cli_r32a_push", "--no-input", "--fixture", target)
    assert replayed.code == 0, str(replayed)
    assert "Matches" in flat(replayed.text), str(replayed)


def test_redact_masks_per_job_params(project: Project) -> None:
    _project(project)
    target = "tests/fixtures/cli_r32a_tagged.json"

    saved = _test(
        project, "cli_r32a_tagged", "--no-input", "--save-fixture", target, "--redact", "contact"
    )

    assert saved.code == 0, str(saved)
    stored = (project.path / target).read_text()
    assert "r32a-secret.io" not in stored, stored
    assert json.loads(stored)["job_params"] == [{"contact": REDACTED}, {"contact": REDACTED}]
    replayed = _test(project, "cli_r32a_tagged", "--no-input", "--fixture", target)
    assert replayed.code == 0, str(replayed)
    assert "Matches" in flat(replayed.text), str(replayed)


def test_a_fixture_file_that_does_not_parse_fails_the_projects_pytest(project: Project) -> None:
    _project(project)
    project.write("tests/fixtures/cli_r32a_broken.json", '{"reflowfy_fixture": 1, "pipel')

    result = project.pytest("-v", "tests/fixtures")

    assert result.code == 1, str(result)
    assert (
        "FAILED tests/fixtures/cli_r32a_broken.json::test_fixture[cli_r32a_broken]" in result.out
    ), str(result)
    assert "is not valid JSON" in result.out, str(result)


# ---------------------------------------------------------------------------
# reflowfy.testing input checks
# ---------------------------------------------------------------------------

INPUTS = """
import pytest

from reflowfy.testing import run_pipeline

RUN = {run!r}
REAL = {{"destination": "real", "allow_network": True}}


def test_an_undeclared_param_names_the_close_one():
    with pytest.raises(ValueError) as caught:
        run_pipeline("cli_r32a_sends", params={{"runn": RUN}}, records=[{{"id": 1}}], **REAL)
    message = str(caught.value)
    assert "not declared by cli_r32a_sends: 'runn' (did you mean 'run'?)" in message, message


def test_a_string_as_records_is_refused_not_split():
    with pytest.raises(ValueError) as caught:
        run_pipeline("cli_r32a_sends", params={{"run": RUN}}, records="12", **REAL)
    assert "records must be a list of records, got str" in str(caught.value)


def test_any_iterable_of_records_runs_and_sends():
    rows = ({{"id": i}} for i in (1, 2, 3))
    result = run_pipeline("cli_r32a_sends", params={{"run": RUN}}, records=rows, **REAL)
    assert result.ok, result.error
"""


def test_reflowfy_testing_checks_its_inputs_and_sends_any_iterable(project: Project) -> None:
    run_id = _project(project)
    project.write("tests/test_cli_r32a_inputs.py", INPUTS.format(run=run_id))

    result = _project_pytest(project, "tests/test_cli_r32a_inputs.py")

    assert result.code == 0, str(result)
    assert "3 passed" in result.out, str(result)
    # Only the generator's run reached the mock API; the refused inputs sent nothing.
    assert sorted(r["body"]["id"] for r in _gap_requests(run_id, "sent")) == [1, 2, 3]


# ---------------------------------------------------------------------------
# Scaffolding: the starter test's xfail, asyncio_mode
# ---------------------------------------------------------------------------

ASYNC_TEST = """
import asyncio


async def test_an_async_test_runs_with_no_marker():
    await asyncio.sleep(0)
"""


def test_the_starter_test_xfails_only_on_the_stubs_own_error(project: Project) -> None:
    made = project.cli("new", "pipeline", "cli_r32a_new", "--push")
    assert made.code == 0, str(made)
    starter = "tests/test_cli_r32a_new.py"

    stub = project.pytest(starter)
    assert stub.code == 0 and "1 xfailed" in stub.out, str(stub)

    # The services' folder is another one: only .env says so, and pytest does not read it.
    (project.path / "src/etl/flows").mkdir(parents=True)
    with (project.path / ".env").open("a") as env_file:
        env_file.write("\nPIPELINE_MODULE=etl.flows\n")
    moved = project.cli("new", "pipeline", "cli_r32a_flow", "--push")
    assert moved.code == 0 and "src/etl/flows/cli_r32a_flow.py" in moved.out, str(moved)
    found = project.pytest("tests/test_cli_r32a_flow.py")
    assert found.code == 0 and "1 xfailed" in found.out, str(found)

    # Another failure of the pipeline is a failure of its test, not an expected one.
    path = project.path / "src/pipelines/cli_r32a_new.py"
    stub_error = 'raise PipelineError("define_destination is not implemented for cli_r32a_new")'
    assert stub_error in path.read_text()
    path.write_text(
        path.read_text().replace(stub_error, 'raise PipelineError("cli_r32a destination is down")')
    )
    broken = project.pytest(starter)
    assert broken.code == 1, str(broken)
    assert "1 failed" in broken.out and "xfailed" not in broken.out, str(broken)
    assert "cli_r32a destination is down" in broken.text, str(broken)


def test_the_scaffolded_pyproject_runs_an_async_test_with_no_marker(project: Project) -> None:
    pyproject = (project.path / "pyproject.toml").read_text()
    assert 'asyncio_mode = "auto"' in pyproject, pyproject
    project.write("tests/test_cli_r32a_async.py", ASYNC_TEST)

    result = project.pytest("tests/test_cli_r32a_async.py")

    assert result.code == 0, str(result)
    assert "1 passed" in result.out and "skipped" not in result.out, str(result)
