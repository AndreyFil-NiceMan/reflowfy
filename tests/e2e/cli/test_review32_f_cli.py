"""Review 32 F: what `reflowfy test` prints, the `reflowfy` executable in a scaffolded project
with the E2E stack up (the pipelines send to the stack's mock API).

- a long source is cut below ``-vv``: the ``🔌 Source:`` line ends ``… (+N chars, -vv for
  full)``; ``-vv`` shows it whole (``preview_report.REPR_BUDGET``);
- discovery's progress lines (``Discovering components…``, ``… component file(s) total``)
  are left out without ``-v``; a file that fails to load is still warned about; ``-v``
  shows them;
- the summary's ``, N skipped (step: n, …)`` names only the steps that skipped records — a
  per-record step and a destination's route here — and not a step that skipped none.
"""

import re
import uuid
from typing import Any, Dict, List

import httpx

from tests.cli.conftest import Project, Result
from tests.e2e.cli.conftest import WEBHOOK, live_env

PIPES = """
import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    SkipRecord,
    api_destination,
    destination,
    mock_source,
    transformation,
)


class R32fParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="x")]


def _request(run: str, name: str) -> Any:
    return api_destination(url=os.environ["WEBHOOK_URL"] + f"/gaps/{run}/{name}")


def _gaps(run: str, name: str) -> Any:
    @destination(per_record=True)
    def each(record: Any, params: Any) -> Any:
        return _request(run, name)

    return each


@transformation("cli_r32f_drop_tail")
def cli_r32f_drop_tail(records: List[Dict[str, Any]], runtime_params: R32fParams) -> List[Any]:
    return [{k: v for k, v in r["data"].items() if k != "tail"} for r in records]


class R32fLongSource(AbstractPipeline[R32fParams]):
    \"\"\"30 records whose ``tail`` marker exists only in the source's config (the step
    drops it, so the printed sample never holds it).\"\"\"

    name = "cli_r32f_long_source"

    def define_source(self, runtime_params: R32fParams) -> Any:
        return mock_source([{"id": i, "tail": f"tail-{i}"} for i in range(1, 31)])

    def define_transformations(self, records: List[Any], runtime_params: R32fParams) -> Any:
        return [cli_r32f_drop_tail]

    def define_destination(self, records: List[Any], runtime_params: R32fParams) -> Any:
        return _gaps(runtime_params.get("run", "x"), "long")


@transformation("cli_r32f_skip_odd", per_record=True)
def cli_r32f_skip_odd(record: Dict[str, Any], runtime_params: R32fParams) -> Dict[str, Any]:
    if record["data"]["id"] % 2:
        raise SkipRecord("odd id")
    return record["data"]  # mock_source wraps each record in "data"


@transformation("cli_r32f_keep_all")
def cli_r32f_keep_all(records: List[Dict[str, Any]], runtime_params: R32fParams) -> List[Any]:
    return records


@destination(name="cli_r32f_route", per_record=True)
def cli_r32f_route(record: Dict[str, Any], runtime_params: R32fParams) -> Any:
    if record["id"] == 6:
        raise SkipRecord("no route for six")
    return _request(runtime_params.get("run", "x"), "skips")


class R32fSkips(AbstractPipeline[R32fParams]):
    \"\"\"Ids 1..6: the per-record step skips 1, 3, 5, the batch step skips nothing, the
    route skips 6; 2 and 4 are sent.\"\"\"

    name = "cli_r32f_skips"

    def define_source(self, runtime_params: R32fParams) -> Any:
        return mock_source([{"id": i} for i in range(1, 7)])

    def define_transformations(self, records: List[Any], runtime_params: R32fParams) -> Any:
        return [cli_r32f_skip_odd, cli_r32f_keep_all]

    def define_destination(self, records: List[Any], runtime_params: R32fParams) -> Any:
        return cli_r32f_route
"""

BROKEN = """
raise ImportError("cli_r32f_broken cannot be imported")
"""

CUT = re.compile(r"Source: (.*?)… \(\+(\d+) chars, -vv for full\)")


def flat(text: str) -> str:
    return " ".join(text.split())


def _project(project: Project) -> str:
    project.write_pipeline("cli_r32f", PIPES)
    return f"cli-r32f-{uuid.uuid4().hex[:8]}"


def _test(project: Project, *args: str) -> Result:
    return project.cli("test", *args, env=live_env())


def _gap_requests(run_id: str, name: str) -> List[Dict[str, Any]]:
    with httpx.Client(timeout=10, trust_env=False) as http:
        answer = http.get(f"{WEBHOOK}/gaps/{run_id}/{name}")
    answer.raise_for_status()
    requests: List[Dict[str, Any]] = answer.json()["requests"]
    return requests


def _source_segment(result: Result) -> str:
    """What follows ``Source:`` in the report, up to the sample of the records."""
    return flat(result.out).split("Source:", 1)[1].split("Sample output", 1)[0]


# ---------------------------------------------------------------------------
# a long source is cut below -vv
# ---------------------------------------------------------------------------


def test_a_long_source_is_cut_unless_vv_and_the_run_still_sends_every_record(
    project: Project,
) -> None:
    run_id = _project(project)
    args = ["cli_r32f_long_source", "--no-input", "-p", f"run={run_id}"]

    plain = _test(project, *args)
    verbose = _test(project, *args, "--dry-run", "-v")
    full = _test(project, *args, "--dry-run", "-vv")

    for cut in (plain, verbose):
        assert cut.code == 0, str(cut)
        match = CUT.search(flat(cut.out))
        assert match, str(cut)
        assert "tail-30" not in match.group(1), match.group(1)  # the last records are cut
        assert int(match.group(2)) > 500, match.group(2)  # what was left out is counted
    assert full.code == 0, str(full)
    assert "-vv for full" not in full.text, str(full)
    assert "'tail': 'tail-30'" in _source_segment(full), str(full)
    # Only the printed line is cut: the run sent all 30 records (the dry runs none).
    assert sorted(r["body"]["id"] for r in _gap_requests(run_id, "long")) == list(range(1, 31))


# ---------------------------------------------------------------------------
# discovery progress only with -v
# ---------------------------------------------------------------------------


def test_discovery_is_quiet_without_v_but_still_warns_about_a_file_that_fails(
    project: Project,
) -> None:
    _project(project)
    project.write_pipeline("cli_r32f_broken", BROKEN)

    quiet = _test(project, "cli_r32f_skips", "--no-input", "--dry-run")
    loud = _test(project, "cli_r32f_skips", "--no-input", "--dry-run", "-v")

    for result in (quiet, loud):
        assert result.code == 1, str(result)  # a file that fails to import fails the command
        assert "cli_r32f_broken" in result.text, str(result)
    assert "Discovering components" not in quiet.text, str(quiet)
    assert "component file(s) total" not in quiet.text, str(quiet)
    assert "Discovering components" in loud.text, str(loud)
    assert "component file(s) total" in loud.text, str(loud)


# ---------------------------------------------------------------------------
# the skip summary names only the steps that skipped
# ---------------------------------------------------------------------------


def test_the_skip_summary_names_only_the_steps_that_skipped(project: Project) -> None:
    run_id = _project(project)

    result = _test(project, "cli_r32f_skips", "--no-input", "-p", f"run={run_id}")

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "records sent successfully, 4 skipped (cli_r32f_skip_odd: 3, cli_r32f_route: 1)" in text
    assert "cli_r32f_keep_all:" not in text, text
    assert "by SkipRecord" not in text, text
    assert sorted(r["body"]["id"] for r in _gap_requests(run_id, "skips")) == [2, 4]
