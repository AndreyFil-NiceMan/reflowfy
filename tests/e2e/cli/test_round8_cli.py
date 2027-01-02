"""The round-8 CLI fixes, the `reflowfy` executable in a scaffolded project, with the E2E
stack up (the mock HTTP server takes the fixture pipeline's requests).

- `reflowfy test`'s text logs show a ``SkipRecord``'s and a ``SkipJob``'s ``extra=``
  fields; they were only in JSON logs (eeddbbe);
- its summary line counts the jobs dropped by ``SkipJob`` beside the records skipped
  (0a7641c);
- ``--save-fixture`` with a credential-named parameter (``-p api_token=…``) writes no
  credential into the file — the parameter, the destination's ``Cookie`` header and a
  URL's ``?apikey=`` are masked — and the fixture still replays (38876cf);
- ``skill install --docs-url`` with a query adds ``/mcp`` to the path and keeps the
  query, and the terminal does not show the address's credential (636721a);
- a pipeline missing from the registry names the project file that failed to import,
  through ``reflowfy.testing.run_pipeline`` in the project's own pytest (46569b9).
"""

import json
from pathlib import Path

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import live_env

FIXTURE = "tests/fixtures/cli_r8_fixture.json"


def flat(result: Result) -> str:
    return " ".join(result.text.split())


# ---------------------------------------------------------------------------
# SkipRecord / SkipJob: extra= in text logs, drops in the summary
# ---------------------------------------------------------------------------

SKIPS = """
from typing import Any, Dict, List

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    console_destination,
    job,
    transformation,
)


@transformation("cli_r8_skips", per_record=True)
def cli_r8_skips(record: Dict[str, Any], runtime_params: RuntimeParams) -> Dict[str, Any]:
    if record.get("drop_job"):
        raise SkipJob("cli_r8 job dropped", extra={"batch_tag": "r8-b2"})
    if record["id"] == 7:
        raise SkipRecord("cli_r8 record skipped", extra={"order_id": 7})
    return record


class R8Skips(AbstractPipeline[RuntimeParams]):
    name = "cli_r8_skips"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job([{"id": 1}, {"id": 7}])
        yield job([{"id": 2, "drop_job": True}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [cli_r8_skips]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


def test_skip_extra_fields_show_in_text_logs_and_drops_in_the_summary(project: Project) -> None:
    project.write_pipeline("cli_r8_skips", SKIPS)

    result = project.cli("test", "cli_r8_skips", "--no-input", env=live_env())

    assert result.code == 0, str(result)
    lines = result.text.splitlines()
    # The text format printed execution_id/job_id/pipeline_name/event only: the user's
    # fields were in LOG_JSON=true lines alone.
    skipped = [line for line in lines if "event=record_skipped" in line]
    assert skipped, str(result)
    assert any("order_id=7" in line for line in skipped), skipped
    dropped = [line for line in lines if "event=job_dropped" in line]
    assert dropped, str(result)
    assert any("batch_tag=r8-b2" in line for line in dropped), dropped
    assert not any(line.lstrip().startswith('{"@timestamp"') for line in lines), str(result)
    # "1 skipped" counts records; the dropped job was only in its own batch's line.
    text = flat(result)
    assert "Test complete" in text, str(result)
    assert ", 1 job(s) dropped by SkipJob" in text, str(result)


# ---------------------------------------------------------------------------
# --save-fixture keeps credentials out of the file
# ---------------------------------------------------------------------------

CREDENTIALS = """
import os
from typing import Any, List

from typing_extensions import NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, api_destination, destination, mock_source


class R8FixtureParams(RuntimeParams, total=False):
    api_token: NotRequired[str]
    run: NotRequired[str]


class R8Fixture(AbstractPipeline[R8FixtureParams]):
    name = "cli_r8_fixture"

    def define_source(self, runtime_params: R8FixtureParams) -> Any:
        return mock_source([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R8FixtureParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R8FixtureParams) -> Any:
        run = runtime_params.get("run", "x")

        @destination(per_record=True)
        def each(record: Any, params: Any) -> Any:
            return api_destination(
                url=f"{os.environ['WEBHOOK_URL']}/gaps/{run}/r8fx?apikey=R8-APIKEY-CANARY",
                headers={"Cookie": "sid=R8-COOKIE-CANARY", "X-R8": "ok"},
            )

        return each
"""

CANARIES = ("R8-TOKEN-CANARY", "R8-APIKEY-CANARY", "R8-COOKIE-CANARY")


def test_a_saved_fixture_holds_no_credential_and_still_replays(project: Project) -> None:
    project.write_pipeline("cli_r8_fixture", CREDENTIALS)
    params = ["-p", "api_token=R8-TOKEN-CANARY", "-p", "run=cli-r8-fixture"]

    saved = project.cli(
        "test", "cli_r8_fixture", "--no-input", *params, "--save-fixture", FIXTURE, env=live_env()
    )

    assert saved.code == 0, str(saved)
    stored = Path(project.path / FIXTURE).read_text()
    # The parameter was printed as *** and saved in clear; the Cookie header and the
    # URL's apikey went into the expected destinations as sent.
    for canary in CANARIES:
        assert canary not in stored, canary
    assert "R8-TOKEN-CANARY" not in saved.text, str(saved)
    fixture = json.loads(stored)
    # Masked as --redact masks a field (the fixture's own marker); the destinations'
    # credentials below as the services mask them.
    assert fixture["params"]["api_token"] == "<redacted>", fixture["params"]
    (destination,) = fixture["expected"]["destinations"]
    config = destination["config"]
    assert config["url"].endswith("/gaps/cli-r8-fixture/r8fx?apikey=***"), config
    assert config["headers"] == {"Cookie": "***", "X-R8": "ok"}, config

    replayed = project.cli(
        "test", "cli_r8_fixture", "--no-input", "--fixture", FIXTURE, env=live_env()
    )
    assert replayed.code == 0, str(replayed)
    assert "Matches" in flat(replayed), str(replayed)


# ---------------------------------------------------------------------------
# skill install --docs-url with a query
# ---------------------------------------------------------------------------


def _mcp_urls(project: Project) -> list[str]:
    claude = json.loads((project.path / ".mcp.json").read_text())
    opencode = json.loads((project.path / "opencode.json").read_text())
    return [
        claude["mcpServers"]["reflowfy-docs"]["url"],
        opencode["mcp"]["reflowfy-docs"]["url"],
    ]


def test_a_docs_url_with_a_credential_query_gets_mcp_on_its_path(project: Project) -> None:
    result = project.cli(
        "skill",
        "install",
        "--force",
        "--docs-url",
        "https://docs.r8.test/docs?token=r8tokenvalue",
        env=live_env(),
    )

    assert result.code == 0, str(result)
    # It was written as ".../docs?token=r8tokenvalue/mcp", and printed with the token.
    assert _mcp_urls(project) == ["https://docs.r8.test/docs/mcp?token=r8tokenvalue"] * 2
    assert "r8tokenvalue" not in result.text, str(result)
    text = flat(result)
    assert "https://docs.r8.test/docs/mcp?token=***" in text, str(result)
    assert "The docs address carries a credential" in text, str(result)


def test_a_docs_url_already_ending_in_mcp_keeps_its_query(project: Project) -> None:
    result = project.cli(
        "skill", "install", "--force", "--docs-url", "https://docs.r8.test/mcp?x=1", env=live_env()
    )

    assert result.code == 0, str(result)
    # "…/mcp?x=1" became "…/mcp?x=1/mcp".
    assert _mcp_urls(project) == ["https://docs.r8.test/mcp?x=1"] * 2
    assert "carries a credential" not in flat(result), str(result)


# ---------------------------------------------------------------------------
# A missing pipeline names the project files that failed to import
# ---------------------------------------------------------------------------

BROKEN = """
import r8_no_such_module

from reflowfy import AbstractPipeline, RuntimeParams


class R8Broken(AbstractPipeline[RuntimeParams]):
    name = "cli_r8_broken_pipe"
"""

LOOKUP_TEST = """
import pytest

from reflowfy.testing import run_pipeline


def test_a_missing_pipeline_names_the_file_that_failed_to_import():
    with pytest.raises(LookupError) as caught:
        run_pipeline("cli_r8_broken_pipe")
    message = str(caught.value)
    assert "it may be in a file that failed to import: " in message, message
    assert "cli_r8_broken" in message, message
    assert "r8_no_such_module" in message, message
"""


def test_a_missing_pipeline_names_the_file_that_failed_to_import(project: Project) -> None:
    # `reflowfy test` stops at the broken file first (check_project); reflowfy.testing's
    # lookup, in the project's own pytest, is where the name alone is asked for. It said
    # "No pipeline named …" and nothing more: the import error was only in a startup log.
    project.write_pipeline("cli_r8_broken", BROKEN)
    project.write("tests/test_cli_r8_lookup.py", LOOKUP_TEST)

    result = project.pytest("tests/test_cli_r8_lookup.py")

    assert result.code == 0, str(result)
    assert "1 passed" in result.out, str(result)
