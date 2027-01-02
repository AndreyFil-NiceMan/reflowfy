"""The round-7 CLI fixes, the `reflowfy` executable in a scaffolded project, against the
E2E stack's mock HTTP server and mock API.

- the scaffold's compose file gives the manager and the API ``host.docker.internal``, and
  the starter pipeline names the real run route, not a ``/test`` endpoint (6caf1e4);
- `reflowfy test` of a PushPipeline shows ``StaticSource(N records)`` on its Source line,
  not the pushed records, even at ``-vv`` (6caf1e4); the records still reach the mock;
- the Where list of a failing step leaves out the standard library's frames (asyncio's
  ``to_thread``, the thread pool) and keeps the user's line (56c440f);
- prompting from a pipe says once that stdin is not a terminal and names ``--no-input``
  (92fbab9);
- ``--save-fixture`` stores a request URL's ``api_key`` masked and the fixture still
  replays (2b1869f); replayed against another base URL, the refusal names the recorded URL
  and its host (3f95d64).
"""

import json
import os
import re
import uuid
from pathlib import Path
from typing import List

import httpx
import yaml

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import WEBHOOK, live_env

MOCK_API = os.getenv("E2E_MOCK_API_URL", "http://localhost:8092")
#: The same mock API under another name: a fixture recorded on MOCK_API does not answer it.
MOCK_API_OTHER_HOST = MOCK_API.replace("localhost", "127.0.0.1")
FIXTURE = "tests/fixtures/cli_r7_fixture.json"


def flat(result: Result) -> str:
    return " ".join(result.text.split())


# ---------------------------------------------------------------------------
# The scaffold reaches the host
# ---------------------------------------------------------------------------


def test_the_scaffold_compose_reaches_services_on_the_host(project: Project) -> None:
    services = yaml.safe_load((project.path / "docker-compose.yml").read_text())["services"]

    # A source or destination on the developer's machine failed with a DNS error on Linux.
    for name in ("reflow-manager", "api"):
        assert services[name].get("extra_hosts") == ["host.docker.internal:host-gateway"], name
    starter = (project.path / "src" / "pipelines" / "my_pipeline.py").read_text()
    assert "/test endpoint" not in starter
    assert "reflowfy test my_pipeline" in starter, starter


# ---------------------------------------------------------------------------
# StaticSource shows a count
# ---------------------------------------------------------------------------

PUSHED = """
import os
from typing import Any, List

from typing_extensions import NotRequired

from reflowfy import PushPipeline, RuntimeParams, api_destination, destination


class R7PushParams(RuntimeParams, total=False):
    run: NotRequired[str]


class R7Pushed(PushPipeline[R7PushParams]):
    name = "cli_r7_pushed"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: R7PushParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7PushParams) -> Any:
        run = runtime_params.get("run", "x")

        @destination(per_record=True)
        def each(record: Any, params: Any) -> Any:
            return api_destination(url=f"{os.environ['WEBHOOK_URL']}/gaps/{run}/r7push")

        return each
"""


ALL_FAIL = """
import os
from typing import Any, List

from reflowfy import PushPipeline, RuntimeParams, api_destination, destination


class R7AllFail(PushPipeline[RuntimeParams]):
    name = "cli_r7_all_fail"
    records_per_job = 1

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        # No pushed record has a "tenant": every job fails before its request.
        @destination(per_record=True)
        def each(record: Any, params: Any) -> Any:
            return api_destination(url=f"{os.environ['WEBHOOK_URL']}/gaps/r7-all-fail/{{tenant}}")

        return each
"""


def test_a_push_run_whose_every_job_fails_exits_one(project: Project) -> None:
    # Some failed jobs of several are tolerated; every job failing processed nothing.
    project.write_pipeline("cli_r7_all_fail", ALL_FAIL)
    records = ",".join(json.dumps({"id": i}) for i in range(3))
    args = ["test", "cli_r7_all_fail", "--no-input", "-p", f"records={records}"]

    text = project.cli(*args, env=live_env())
    as_json = project.cli(*args, "--json", env=live_env())

    assert text.code == 1, str(text)
    assert "Job 3/3" in text.text, str(text)
    assert "has no matching field" in " ".join(text.text.split()), str(text)
    assert as_json.code == 1, str(as_json)
    payload = as_json.json
    assert payload["ok"] is False
    assert [b["ok"] for b in payload["batches"]] == [False, False, False]


def test_a_push_pipelines_source_line_shows_the_count_not_the_records(project: Project) -> None:
    project.write_pipeline("cli_r7_pushed", PUSHED)
    run = f"cli-r7-{uuid.uuid4().hex[:8]}"
    records = ",".join(json.dumps({"secret": f"r7-pushed-value-{i}"}) for i in range(3))

    result = project.cli(
        "test",
        "cli_r7_pushed",
        "--no-input",
        "-vv",
        "-p",
        f"run={run}",
        "-p",
        f"records={records}",
        env=live_env(),
    )

    assert result.code == 0, str(result)
    source_lines = [line for line in result.text.splitlines() if "Source:" in line]
    assert source_lines, str(result)
    # The line printed StaticSource({'records': [...]}): every pushed record and its values.
    for line in source_lines:
        assert "StaticSource(3 records)" in line, line
        assert "r7-pushed-value" not in line, line
    sent = httpx.get(f"{WEBHOOK}/gaps/{run}/r7push", timeout=10).json()["requests"]
    assert sorted(r["body"]["secret"] for r in sent) == [f"r7-pushed-value-{i}" for i in range(3)]


# ---------------------------------------------------------------------------
# The Where list leaves out the standard library
# ---------------------------------------------------------------------------

FAILING = """
from typing import Any, Dict, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source, transformation


@transformation("cli_r7_boom")
def cli_r7_boom(records: List[Dict[str, Any]], runtime_params: RuntimeParams) -> List[Any]:
    raise ValueError("cli_r7 boom")


class R7Where(AbstractPipeline[RuntimeParams]):
    name = "cli_r7_where"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [cli_r7_boom]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

FRAME = re.compile(r"(\S+\.py):\d+ in (\S+)")


def _where_frames(text: str) -> List[str]:
    """The ``file.py:N in name`` lines of the Where list."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.strip() == "Where:")
    frames: List[str] = []
    for line in lines[start + 1 :]:
        if not line.strip():
            break
        if FRAME.search(line):
            frames.append(line.strip())
    return frames


def test_the_where_list_leaves_out_standard_library_frames(project: Project) -> None:
    project.write_pipeline("cli_r7_where", FAILING)

    result = project.cli("test", "cli_r7_where", "--no-input", "-v", env=live_env())

    assert result.code == 1, str(result)
    assert "cli_r7 boom" in result.text, str(result)
    frames = _where_frames(result.text)
    assert frames, str(result)
    # asyncio/threads.py and concurrent/futures/thread.py came before the user's line.
    for frame in frames:
        for stdlib in ("/asyncio/", "concurrent/futures", "threading.py"):
            assert stdlib not in frame, (frame, frames)
    assert any("cli_r7_where.py" in frame and "cli_r7_boom" in frame for frame in frames), frames


# ---------------------------------------------------------------------------
# Prompting from a pipe says so
# ---------------------------------------------------------------------------

PROMPTED = """
from typing import Any, List

from typing_extensions import Required

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class R7DayParams(RuntimeParams, total=False):
    day: Required[str]


class R7Prompted(AbstractPipeline[R7DayParams]):
    name = "cli_r7_prompted"

    def define_source(self, runtime_params: R7DayParams) -> Any:
        return mock_source([{"day": runtime_params["day"]}])

    def define_transformations(self, records: List[Any], runtime_params: R7DayParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7DayParams) -> Any:
        return console_destination()
"""


def test_prompting_from_a_pipe_says_so_once(project: Project) -> None:
    project.write_pipeline("cli_r7_prompted", PROMPTED)

    piped = project.cli(
        "test", "cli_r7_prompted", "--dry-run", input="2026-12-17\n" + "\n" * 5, env=live_env()
    )

    # An agent's or a script's shell keeps stdin open: the run waited with no sign of why.
    assert piped.code == 0, str(piped)
    text = flat(piped)
    assert text.count("which is not a terminal") == 1, str(piped)
    assert "pass --no-input, or -p key=value, to not be asked" in text, str(piped)

    flagged = project.cli(
        "test", "cli_r7_prompted", "--dry-run", "--no-input", "-p", "day=2026-12-17", env=live_env()
    )
    assert flagged.code == 0, str(flagged)
    assert "which is not a terminal" not in flat(flagged), str(flagged)


# ---------------------------------------------------------------------------
# Fixtures mask credentials in request URLs; a near miss is named
# ---------------------------------------------------------------------------

LOOKUP = """
import os
from typing import Any, Dict, List

import httpx

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source, transformation


@transformation("cli_r7_lookup")
def cli_r7_lookup(records: List[Dict[str, Any]], runtime_params: RuntimeParams) -> List[Any]:
    for record in records:
        response = httpx.get(
            f"{os.environ['MOCK_API_URL']}/users/1",
            params={"api_key": "r7-fixture-secret"},
            timeout=10,
        )
        record["user_name"] = response.json().get("name")
    return records


class R7Fixture(AbstractPipeline[RuntimeParams]):
    name = "cli_r7_fixture"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [cli_r7_lookup]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


def _fixture_cli(project: Project, base_url: str, *args: str) -> Result:
    env = {**live_env(), "MOCK_API_URL": base_url}
    return project.cli("test", "cli_r7_fixture", "--no-input", *args, env=env)


def test_a_saved_fixture_masks_the_api_key_and_still_replays(project: Project) -> None:
    project.write_pipeline("cli_r7_fixture", LOOKUP)

    saved = _fixture_cli(project, MOCK_API, "--save-fixture", FIXTURE)

    assert saved.code == 0, str(saved)
    stored = Path(project.path / FIXTURE).read_text()
    # The URL was stored as sent: ?api_key=r7-fixture-secret in the clear.
    assert "r7-fixture-secret" not in stored
    urls = [e["request"]["url"] for e in json.loads(stored)["http"]]
    assert urls and all(url.endswith("/users/1?api_key=***") for url in urls), urls

    replayed = _fixture_cli(project, MOCK_API, "--fixture", FIXTURE)
    assert replayed.code == 0, str(replayed)
    assert "Matches" in flat(replayed), str(replayed)


def test_a_fixture_replayed_on_another_base_url_names_the_recording(project: Project) -> None:
    project.write_pipeline("cli_r7_fixture", LOOKUP)
    assert _fixture_cli(project, MOCK_API, "--save-fixture", FIXTURE).code == 0

    moved = _fixture_cli(project, MOCK_API_OTHER_HOST, "--fixture", FIXTURE)

    # It said "re-record the fixture" alone, not that the base URL had changed.
    assert moved.code != 0, str(moved)
    text = flat(moved)
    recorded = f"{MOCK_API}/users/1?api_key=***"
    expected = (
        f"Close: the fixture recorded GET {recorded} on {MOCK_API}, not {MOCK_API_OTHER_HOST}"
    )
    assert expected in text, str(moved)
    assert "r7-fixture-secret" not in moved.text, str(moved)
